"""ADR-107 상세 상태 Valkey 저장소 — 데이터셋별 세대 교체.

쓰는 쪽은 Dagster writer(:mod:`kortravelweather.detail_builder`), 읽는 쪽은 API
(``/v1/service/weather/*``)다. 설계 정본은 ``docs/design/weather-detail-state-cache.md``.

키(``{p}`` = :data:`~kortravelweather.detail_state.DETAIL_KEY_PREFIX`, ``{ds}`` = 데이터셋)::

    {p}:{ds}:current            지금 세대 id(포인터, TTL 없음)
    {p}:{ds}:g:{gen}:meta       세대 meta JSON. 세대가 있다는 표지는 이것 하나다
    {p}:{ds}:g:{gen}:items      HASH location_id → 값 JSON(0건 세대에는 없다)
    {p}:{ds}:g:{gen}:geo        GEO location_id(locations만, 좌표 있는 위치가 없으면 없다)
    {p}:{ds}:lock               writer 잠금(token, TTL)

- 세대 키는 다 쓴 뒤 바꾸지 않는다. 쓰는 동안은 build TTL이 붙어 writer가 죽으면 저절로 사라진다.
- 포인터 교체는 Lua 하나(:data:`_FLIP`)가 compare-and-set·새 키 존재 확인·새 키 TTL 해제·옛 키
  grace TTL을 한 번에 한다. 읽는 쪽은 포인터를 한 번 읽고 그 세대만 읽어 섞여 보이지 않는다.
- 교체 직후 :meth:`DetailStateStore.sweep`이 지금·직전 세대 밖의 모든 세대 키를 ``UNLINK``한다.
  Map은 grace TTL만 걸어 TTL이 안 붙은 옛 키가 남을 수 있었다 — 여기서는 남지 않는다.
- 값이 직전 세대와 같으면(digest) 새 세대를 만들지 않고 meta의 ``checked_at``만 바꾼다.
- 오류 메시지·로그에 URL·비밀번호를 싣지 않는다.
"""

from __future__ import annotations

import hashlib
import json
import logging
import secrets
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Final, Literal

from redis import Redis
from redis.exceptions import OutOfMemoryError, RedisError

from .detail_state import DETAIL_KEY_NAMESPACE, DETAIL_KEY_PREFIX, DetailDataset

logger = logging.getLogger(__name__)

BUILD_TTL_SECONDS: Final = 3_600
"""쓰는 중인 세대 키와 writer 잠금의 TTL. writer가 죽어도 이 시간 뒤 사라진다."""
RETIRE_GRACE_SECONDS: Final = 120
"""교체로 물러난 세대가 더 살아 있는 시간. 읽기는 포인터→값 두 왕복(밀리초)이라 짧아도 된다."""
WRITE_BATCH: Final = 500
"""pipeline 하나에 싣는 항목 수."""
GEO_LAT_LIMIT: Final = 85.05112878


class DetailStoreError(RuntimeError):
    """상세 상태 저장소 실패. ``failure_kind``는 로그·run metadata용 안정 코드다."""

    failure_kind = "detail_store_error"


class DetailStoreUnavailable(DetailStoreError):
    failure_kind = "detail_store_unavailable"


class DetailStoreOutOfMemory(DetailStoreUnavailable):
    """``noeviction`` 쓰기 거부. 기다려서는 풀리지 않는다(maxmemory를 올리거나 값을 줄인다)."""

    failure_kind = "detail_store_oom"


class DetailSwapConflict(DetailStoreError):
    """교체 직전 포인터가 바뀌었거나 새 세대 키가 빠졌다. 쓰던 키는 지운다."""

    failure_kind = "detail_swap_conflict"


@dataclass(frozen=True, slots=True)
class GenerationMeta:
    generation: str
    dataset: str
    count: int
    digest: str
    bytes: int
    loaded_at: datetime
    checked_at: datetime
    source_collected_at: datetime | None
    source_status: Literal["ok", "stale"]
    snapshot_ids: tuple[str, ...] = ()
    has_geo: bool = False

    def dumps(self) -> str:
        raw = asdict(self)
        for key in ("loaded_at", "checked_at", "source_collected_at"):
            value = raw[key]
            raw[key] = value.isoformat() if value is not None else None
        raw["snapshot_ids"] = list(self.snapshot_ids)
        return json.dumps(raw, separators=(",", ":"), sort_keys=True)

    @classmethod
    def loads(cls, value: bytes | str) -> GenerationMeta:
        raw = json.loads(value)
        source = raw.get("source_collected_at")
        return cls(
            generation=str(raw["generation"]), dataset=str(raw["dataset"]),
            count=int(raw["count"]), digest=str(raw["digest"]), bytes=int(raw["bytes"]),
            loaded_at=datetime.fromisoformat(raw["loaded_at"]),
            checked_at=datetime.fromisoformat(raw["checked_at"]),
            source_collected_at=datetime.fromisoformat(source) if source else None,
            source_status="stale" if raw.get("source_status") == "stale" else "ok",
            snapshot_ids=tuple(raw.get("snapshot_ids") or ()),
            has_geo=bool(raw.get("has_geo")),
        )


ReadStatus = Literal["ok", "not_loaded", "unavailable"]


@dataclass(frozen=True, slots=True)
class DatasetRead:
    """데이터셋 하나의 읽기. ``values``는 요청 id 순서(없으면 ``None``)."""

    dataset: str
    status: ReadStatus
    meta: GenerationMeta | None
    values: list[bytes | None] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class SwapResult:
    dataset: str
    outcome: Literal["swapped", "unchanged", "refused", "locked"]
    generation: str | None
    count: int
    bytes: int
    retired: str | None = None
    swept_keys: int = 0


# KEYS[1]=포인터, KEYS[2..n+1]=새 세대 키, 나머지=옛 세대 키.
# ARGV[1]=기대한 지금 세대(없으면 ''), ARGV[2]=새 세대, ARGV[3]=n, ARGV[4]=grace 초.
_FLIP: Final = """
local cur = redis.call('GET', KEYS[1])
if not cur then cur = '' end
if cur ~= ARGV[1] then return {0, cur} end
local n = tonumber(ARGV[3])
for i = 2, n + 1 do
  if redis.call('EXISTS', KEYS[i]) == 0 then return {-1, KEYS[i]} end
end
for i = 2, n + 1 do redis.call('PERSIST', KEYS[i]) end
redis.call('SET', KEYS[1], ARGV[2])
local grace = tonumber(ARGV[4])
for i = n + 2, #KEYS do
  if redis.call('EXISTS', KEYS[i]) == 1 then redis.call('EXPIRE', KEYS[i], grace) end
end
return {1, cur}
"""
# KEYS[1]=포인터, KEYS[2]=meta. ARGV[1]=세대, ARGV[2]=새 meta.
_TOUCH: Final = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if redis.call('EXISTS', KEYS[2]) == 0 then return -1 end
redis.call('SET', KEYS[2], ARGV[2])
return 1
"""
_RELEASE: Final = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def make_client(settings: Any, *, timeout: float | None = None) -> Redis | None:
    """설정의 Valkey client. URL이 없으면 None이다. 연결은 첫 명령 때 맺는다."""
    if settings.valkey_url is None:
        return None
    url = settings.valkey_url.get_secret_value().strip()
    if not url:
        return None
    seconds = timeout if timeout is not None else settings.valkey_timeout_seconds
    options: dict[str, Any] = {
        "socket_timeout": seconds,
        "socket_connect_timeout": seconds,
        "health_check_interval": 30,
        "retry_on_timeout": False,
        "client_name": "kor-travel-weather-detail",
    }
    if settings.valkey_password is not None:
        options["password"] = settings.valkey_password.get_secret_value()
    try:
        return Redis.from_url(url, **options)
    except (ValueError, RedisError) as exc:
        # URL 원문(비밀번호 포함 가능)을 메시지에 싣지 않는다.
        raise DetailStoreUnavailable(
            "KOR_TRAVEL_WEATHER_VALKEY_URL 형식이 올바르지 않습니다."
        ) from (None if isinstance(exc, ValueError) else exc)


class DetailStateStore:
    """세대 교체 저장소. client는 thread-safe한 ``redis.Redis``(connection pool)다."""

    def __init__(
        self, client: Redis, *, prefix: str = DETAIL_KEY_PREFIX,
        build_ttl: int = BUILD_TTL_SECONDS, retire_grace: int = RETIRE_GRACE_SECONDS,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if not prefix.startswith(DETAIL_KEY_NAMESPACE + ":"):
            raise ValueError("상세 상태 키는 ktw:detail 이름공간 안에 둔다.")
        self.client = client
        self.prefix = prefix
        self.build_ttl = build_ttl
        self.retire_grace = retire_grace
        self.clock = clock
        self._flip = client.register_script(_FLIP)
        self._touch = client.register_script(_TOUCH)
        self._release = client.register_script(_RELEASE)

    # -- 키 --------------------------------------------------------------------

    def pointer_key(self, dataset: str) -> str:
        return f"{self.prefix}:{dataset}:current"

    def lock_key(self, dataset: str) -> str:
        return f"{self.prefix}:{dataset}:lock"

    def gen_key(self, dataset: str, generation: str, part: str) -> str:
        return f"{self.prefix}:{dataset}:g:{generation}:{part}"

    def _call(self, action: Callable[[], Any]) -> Any:
        try:
            return action()
        except OutOfMemoryError as exc:
            raise DetailStoreOutOfMemory("Valkey가 maxmemory에 닿아 쓰기를 거부했습니다.") from exc
        except RedisError as exc:
            raise DetailStoreUnavailable(
                f"Valkey 명령이 실패했습니다({type(exc).__name__})."
            ) from exc

    # -- 읽기 ------------------------------------------------------------------

    def ping(self) -> bool:
        return bool(self._call(self.client.ping))

    def current_meta(self, datasets: Sequence[str]) -> dict[str, GenerationMeta | None]:
        """데이터셋별 지금 세대 meta(없으면 None). 두 왕복."""
        pointers = self._call(lambda: self.client.mget([self.pointer_key(d) for d in datasets]))
        loaded = [(d, _text(p)) for d, p in zip(datasets, pointers, strict=True) if p is not None]
        metas = self._call(
            lambda: self.client.mget([self.gen_key(d, g, "meta") for d, g in loaded])
        ) if loaded else []
        result: dict[str, GenerationMeta | None] = dict.fromkeys(datasets)
        for (dataset, _), raw in zip(loaded, metas, strict=True):
            result[dataset] = GenerationMeta.loads(raw) if raw is not None else None
        return result

    def read_many(self, requests: Sequence[tuple[str, Sequence[str]]]) -> list[DatasetRead]:
        """데이터셋마다 요청 id의 값을 읽는다. 포인터 한 왕복 + meta·값 한 왕복.

        포인터를 읽은 뒤 교체·grace 만료로 세대 meta가 사라졌으면 한 번 다시 읽는다.
        """
        for attempt in range(2):
            pointers = self._call(
                lambda: self.client.mget([self.pointer_key(d) for d, _ in requests])
            ) if requests else []
            pipe = self.client.pipeline(transaction=False)
            plan: list[tuple[str, str | None, list[str]]] = []
            for (dataset, ids), pointer in zip(requests, pointers, strict=True):
                generation = _text(pointer) if pointer is not None else None
                plan.append((dataset, generation, list(ids)))
                if generation is None:
                    continue
                pipe.get(self.gen_key(dataset, generation, "meta"))
                if ids:
                    pipe.hmget(self.gen_key(dataset, generation, "items"), list(ids))
            raw = self._call(pipe.execute) if any(g for _, g, _ in plan) else []
            out: list[DatasetRead] = []
            vanished = False
            position = 0
            for dataset, generation, ids in plan:
                if generation is None:
                    out.append(DatasetRead(dataset, "not_loaded", None, [None] * len(ids)))
                    continue
                meta_raw = raw[position]
                position += 1
                values: list[bytes | None] = [None] * len(ids)
                if ids:
                    values = list(raw[position])
                    position += 1
                if meta_raw is None:
                    vanished = True
                    out.append(DatasetRead(dataset, "unavailable", None, [None] * len(ids)))
                    continue
                try:
                    meta = GenerationMeta.loads(meta_raw)
                except (ValueError, KeyError, TypeError):
                    logger.warning("weather_detail_meta_invalid dataset=%s", dataset)
                    out.append(DatasetRead(dataset, "unavailable", None, [None] * len(ids)))
                    continue
                out.append(DatasetRead(dataset, "ok", meta, values))
            if not vanished or attempt == 1:
                return out
        raise AssertionError("unreachable")

    def exists_many(
        self, requests: Sequence[tuple[str, str, Sequence[str]]],
    ) -> list[list[bool]]:
        """``(dataset, generation, ids)``마다 id가 그 세대에 있는지. 한 왕복."""
        pipe = self.client.pipeline(transaction=False)
        for dataset, generation, ids in requests:
            key = self.gen_key(dataset, generation, "items")
            for item in ids:
                pipe.hexists(key, item)
        flat = self._call(pipe.execute) if any(ids for _, _, ids in requests) else []
        out: list[list[bool]] = []
        position = 0
        for _, _, ids in requests:
            out.append([bool(value) for value in flat[position:position + len(ids)]])
            position += len(ids)
        return out

    def get_values(self, dataset: str, generation: str, ids: Sequence[str]) -> list[bytes | None]:
        if not ids:
            return []
        key = self.gen_key(dataset, generation, "items")
        return list(self._call(lambda: self.client.hmget(key, list(ids))))

    def nearby(
        self, dataset: str, generation: str, *, lon: float, lat: float, radius_m: float,
        count: int,
    ) -> list[tuple[str, float]]:
        """좌표에서 ``radius_m`` 안의 위치(가까운 순, 거리 m)."""
        if abs(lat) > GEO_LAT_LIMIT:
            return []
        key = self.gen_key(dataset, generation, "geo")
        hits = self._call(lambda: self.client.geosearch(
            key, longitude=lon, latitude=lat, radius=radius_m, unit="m", sort="ASC",
            count=count, withdist=True,
        ))
        return [(_text(member), float(distance)) for member, distance in hits]

    # -- 쓰기 ------------------------------------------------------------------

    @staticmethod
    def digest(items: Mapping[str, bytes], extra: Iterable[str] = ()) -> str:
        hasher = hashlib.sha256()
        for key in sorted(items):
            hasher.update(key.encode())
            hasher.update(b"\x00")
            hasher.update(items[key])
            hasher.update(b"\x01")
        for value in extra:
            hasher.update(value.encode())
            hasher.update(b"\x02")
        return "sha256:" + hasher.hexdigest()

    def write_generation(
        self, dataset: DetailDataset, items: Mapping[str, bytes], *,
        source_collected_at: datetime | None, source_status: Literal["ok", "stale"],
        snapshot_ids: Sequence[str] = (), geo: Mapping[str, tuple[float, float]] | None = None,
        allow_empty: bool = False,
    ) -> SwapResult:
        """새 세대를 쓰고 포인터를 교체한 뒤 옛 세대를 지운다. 값이 같으면 meta만 갱신한다."""
        name = dataset.name
        token = secrets.token_hex(16)
        locked = self._call(
            lambda: self.client.set(self.lock_key(name), token, nx=True, ex=self.build_ttl)
        )
        if not locked:
            return SwapResult(name, "locked", None, len(items), 0)
        try:
            return self._write_locked(
                dataset, items, source_collected_at=source_collected_at,
                source_status=source_status, snapshot_ids=tuple(snapshot_ids), geo=geo,
                allow_empty=allow_empty,
            )
        finally:
            try:
                self._release(keys=[self.lock_key(name)], args=[token])
            except RedisError:
                # 잠금은 TTL로 풀린다. 다음 writer가 한 번 건너뛸 뿐이다.
                logger.warning("weather_detail_lock_release_failed dataset=%s", name)

    def _write_locked(
        self, dataset: DetailDataset, items: Mapping[str, bytes], *,
        source_collected_at: datetime | None, source_status: Literal["ok", "stale"],
        snapshot_ids: tuple[str, ...], geo: Mapping[str, tuple[float, float]] | None,
        allow_empty: bool,
    ) -> SwapResult:
        name = dataset.name
        now = self.clock()
        size = sum(len(value) for value in items.values())
        digest = self.digest(items)
        current = self.current_meta([name])[name]
        pointer = self._call(lambda: self.client.get(self.pointer_key(name)))
        old = _text(pointer) if pointer is not None else ""
        if current is not None and current.generation == old and current.digest == digest:
            touched = replace(
                current, checked_at=now, source_collected_at=source_collected_at,
                source_status=source_status, snapshot_ids=snapshot_ids,
            )
            result = self._call(lambda: self._touch(
                keys=[self.pointer_key(name), self.gen_key(name, old, "meta")],
                args=[old, touched.dumps()],
            ))
            if int(result) == 1:
                swept = self.sweep(name, keep={old})
                return SwapResult(name, "unchanged", old, current.count, current.bytes,
                                  swept_keys=swept)
        if not items and not allow_empty and current is not None and current.count > 0:
            # 원천이 빈 집합을 줬다고 채워진 세대를 비우지 않는다. 직전 세대를 그대로 둔다.
            return SwapResult(name, "refused", old or None, 0, 0)
        generation = f"{now:%Y%m%dT%H%M%S}-{secrets.token_hex(4)}"
        written = self._write_keys(dataset, generation, items, geo)
        meta = GenerationMeta(
            generation=generation, dataset=name, count=len(items), digest=digest, bytes=size,
            loaded_at=now, checked_at=now, source_collected_at=source_collected_at,
            source_status=source_status, snapshot_ids=snapshot_ids,
            has_geo=self.gen_key(name, generation, "geo") in written,
        )
        meta_key = self.gen_key(name, generation, "meta")
        self._call(lambda: self.client.set(meta_key, meta.dumps(), ex=self.build_ttl))
        written.append(meta_key)
        old_keys = (
            [self.gen_key(name, old, part) for part in ("meta", "items", "geo")] if old else []
        )
        try:
            status, detail = self._call(lambda: self._flip(
                keys=[self.pointer_key(name), *written, *old_keys],
                args=[old, generation, len(written), self.retire_grace],
            ))
        except DetailStoreError:
            self._discard(written)
            raise
        if int(status) != 1:
            self._discard(written)
            raise DetailSwapConflict(
                f"{name} 교체 직전 검사가 어긋났습니다(status={int(status)}, "
                f"detail={_text(detail)[:80]})."
            )
        swept = self.sweep(name, keep={generation, old} - {""})
        return SwapResult(name, "swapped", generation, len(items), size,
                          retired=old or None, swept_keys=swept)

    def _write_keys(
        self, dataset: DetailDataset, generation: str, items: Mapping[str, bytes],
        geo: Mapping[str, tuple[float, float]] | None,
    ) -> list[str]:
        name = dataset.name
        written: list[str] = []
        items_key = self.gen_key(name, generation, "items")
        geo_key = self.gen_key(name, generation, "geo")
        try:
            keys = list(items)
            for start in range(0, len(keys), WRITE_BATCH):
                batch = {key: items[key] for key in keys[start:start + WRITE_BATCH]}
                pipe = self.client.pipeline(transaction=False)
                pipe.hset(items_key, mapping=batch)
                pipe.expire(items_key, self.build_ttl)
                self._call(pipe.execute)
            if keys:
                written.append(items_key)
            points = [
                (lon, lat, key) for key, (lon, lat) in (geo or {}).items()
                if abs(lat) <= GEO_LAT_LIMIT and -180 <= lon <= 180
            ]
            for start in range(0, len(points), WRITE_BATCH):
                flat: list[Any] = []
                for lon, lat, key in points[start:start + WRITE_BATCH]:
                    flat.extend((lon, lat, key))
                pipe = self.client.pipeline(transaction=False)
                pipe.geoadd(geo_key, flat)
                pipe.expire(geo_key, self.build_ttl)
                self._call(pipe.execute)
            if points:
                written.append(geo_key)
        except DetailStoreError:
            self._discard([items_key, geo_key])
            raise
        return written

    def _discard(self, keys: Sequence[str]) -> None:
        try:
            if keys:
                self.client.unlink(*keys)
        except RedisError:
            # build TTL이 지운다.
            logger.warning("weather_detail_discard_failed keys=%d", len(keys))

    def sweep(self, dataset: str, *, keep: set[str]) -> int:
        """``keep`` 밖 세대의 키를 모두 지운다(포인터가 가리키지 않는 세대만)."""
        pattern = f"{self.prefix}:{dataset}:g:*"
        marker = f"{self.prefix}:{dataset}:g:"
        doomed: list[str] = []
        for key in self._call(lambda: list(self.client.scan_iter(match=pattern, count=500))):
            text = _text(key)
            generation = text[len(marker):].rsplit(":", 1)[0]
            if generation not in keep:
                doomed.append(text)
        for start in range(0, len(doomed), WRITE_BATCH):
            chunk = doomed[start:start + WRITE_BATCH]
            self._call(lambda chunk=chunk: self.client.unlink(*chunk))
        return len(doomed)

    def retire_other_versions(self) -> int:
        """다른 스키마 버전(``ktw:detail:v*``)의 키를 모두 지운다."""
        keep = self.prefix + ":"
        doomed = [
            _text(key)
            for key in self._call(lambda: list(
                self.client.scan_iter(match=f"{DETAIL_KEY_NAMESPACE}:*", count=500)
            ))
            if not _text(key).startswith(keep)
        ]
        for start in range(0, len(doomed), WRITE_BATCH):
            chunk = doomed[start:start + WRITE_BATCH]
            self._call(lambda chunk=chunk: self.client.unlink(*chunk))
        return len(doomed)

    def memory_used(self) -> int | None:
        try:
            info = self.client.info("memory")
        except RedisError:
            return None
        value = info.get("used_memory") if isinstance(info, dict) else None
        return int(value) if value is not None else None
