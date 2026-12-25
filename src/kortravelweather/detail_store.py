"""ADR-107 상세 상태 Valkey 저장소 — 데이터셋별 세대 교체.

쓰는 쪽은 Dagster writer(:mod:`kortravelweather.detail_builder`), 읽는 쪽은 API
(``/v1/service/weather/*``)다. 설계 정본은 ``docs/design/weather-detail-state-cache.md``.

키(``{p}`` = :data:`~kortravelweather.detail_state.DETAIL_KEY_PREFIX`, ``{ds}`` = 데이터셋)::

    {p}:{ds}:current            지금 세대 id(포인터, TTL 없음)
    {p}:{ds}:g:{gen}:meta       세대 meta JSON. 세대가 있다는 표지는 이것 하나다
    {p}:{ds}:g:{gen}:items      HASH location_id → 값 JSON(0건 세대에는 없다)
    {p}:{ds}:g:{gen}:geo        GEO location_id(locations만, 좌표 있는 위치가 없으면 없다)
    {p}:{ds}:g:{gen}:geo_station GEO 측정소 location_id(locations만)
    {p}:{ds}:lock               writer 잠금(token, TTL = run 상한 + 여유)

- 세대 키는 다 쓴 뒤 바꾸지 않는다. 쓰는 동안은 build TTL이 붙어 writer가 죽으면 저절로 사라진다.
- 포인터 교체는 Lua 하나(:data:`_FLIP`)가 compare-and-set·새 키 존재 확인·새 키 TTL 해제·옛 키
  grace TTL을 한 번에 한다. 읽는 쪽은 포인터를 한 번 읽고 그 세대만 읽어 섞여 보이지 않는다.
  교체 호출이 응답 없이 실패하면 포인터를 다시 읽어 새 세대가 이미 지금 세대인지 보고 지운다.
- 교체·확인 뒤 :meth:`DetailStateStore.sweep`이 지금·직전 세대 밖에서 TTL 없이 남은 세대 키를
  ``UNLINK``한다. TTL이 있는 키(grace 중·쓰는 중)는 저절로 사라진다. Map은 TTL이 안 붙은 옛
  키가 남을 수 있었다 — 여기서는 남지 않는다.
- 값이 직전 세대와 같으면(digest) 새 세대를 만들지 않고 meta의 ``checked_at``만 바꾼다.
- 오류 메시지·로그에 URL·비밀번호를 싣지 않는다.
"""

from __future__ import annotations

import builtins
import hashlib
import json
import logging
import secrets
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any, Final, Literal

from redis import ConnectionPool, Redis
from redis.exceptions import OutOfMemoryError, RedisError

from .detail_state import DETAIL_KEY_NAMESPACE, DETAIL_KEY_PREFIX, DetailDataset

logger = logging.getLogger(__name__)

BUILD_TTL_SECONDS: Final = 3_600
"""쓰는 중인 세대 키의 TTL. writer가 죽어도 이 시간 뒤 사라진다."""
LOCK_MAX_HOLD_SECONDS: Final = 1_200
"""writer가 잠금을 정상으로 쥘 수 있는 상한 = writer run 상한(``dagster/max_runtime``)."""
LOCK_TTL_SECONDS: Final = LOCK_MAX_HOLD_SECONDS + 300
"""writer 잠금 TTL = run 상한 + 여유. 죽은 writer의 잠금이 다음 정규 run을 막지 않게 한다."""
GEO_PARTS: Final = ("geo", "geo_station")
"""GEO 키. ``geo``는 좌표 있는 모든 위치, ``geo_station``은 측정소만(공개 /resolve 기준점 규칙)."""
SOURCES_PART: Final = "sources"
"""위치별 원천 수집 시각 키. 값과 digest에 넣지 않아, 이 키가 없어도 값은 그대로 읽는다."""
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
    #: ``source_collected_at``의 나이가 넘으면 지연인 초. 모르면 None(데이터셋의 고정 상한).
    max_age_seconds: int | None = None

    def dumps(self) -> str:
        raw = asdict(self)
        for key in ("loaded_at", "checked_at", "source_collected_at"):
            value = raw[key]
            raw[key] = value.isoformat() if value is not None else None
        raw["snapshot_ids"] = list(self.snapshot_ids)
        return json.dumps(raw, separators=(",", ":"), sort_keys=True)

    @classmethod
    def loads(cls, value: builtins.bytes | str) -> GenerationMeta:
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
            max_age_seconds=raw.get("max_age_seconds"),
        )


ReadStatus = Literal["ok", "not_loaded", "unavailable"]


@dataclass(frozen=True, slots=True)
class DatasetRead:
    """데이터셋 하나의 읽기. ``values``는 요청 id 순서(없으면 ``None``)."""

    dataset: str
    status: ReadStatus
    meta: GenerationMeta | None
    values: list[bytes | None] = field(default_factory=list)
    #: 요청 id 순서의 원천별 수집 시각(:func:`.detail_state.dump_location_sources`). 모르면 None.
    sources: list[bytes | None] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class SwapResult:
    dataset: str
    outcome: Literal["swapped", "unchanged", "refused", "locked", "locked_stale"]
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
# KEYS[1]=포인터, KEYS[2]=meta, KEYS[3..]=이 세대에 필요한 값과 인덱스.
# ARGV[1]=세대, ARGV[2]=새 meta.
_TOUCH: Final = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
for i = 2, #KEYS do
  if redis.call('EXISTS', KEYS[i]) == 0 then return -1 end
end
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
    try:
        pool = ConnectionPool.from_url(url, **options)
        if settings.valkey_password is not None:
            pool.connection_kwargs["password"] = settings.valkey_password.get_secret_value()
        return Redis.from_pool(pool)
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
        lock_ttl: int = LOCK_TTL_SECONDS, lock_max_hold: int = LOCK_MAX_HOLD_SECONDS,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if not prefix.startswith(DETAIL_KEY_NAMESPACE + ":"):
            raise ValueError("상세 상태 키는 ktw:detail 이름공간 안에 둔다.")
        if not 0 < lock_max_hold < lock_ttl:
            raise ValueError("잠금 TTL은 run 상한(lock_max_hold)보다 길어야 한다.")
        self.client = client
        self.prefix = prefix
        self.build_ttl = build_ttl
        self.retire_grace = retire_grace
        self.lock_ttl = lock_ttl
        self.lock_max_hold = lock_max_hold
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

    @staticmethod
    def _meta(dataset: str, raw: Any) -> GenerationMeta | None:
        """meta 한 값. 깨졌으면 None(그 데이터셋은 없는 것처럼 — 요청이 500이 되지 않고 writer가
        다음 run에 새 세대로 덮는다)."""
        if raw is None:
            return None
        try:
            return GenerationMeta.loads(raw)
        except (ValueError, KeyError, TypeError):
            logger.warning("weather_detail_meta_invalid dataset=%s", dataset)
            return None

    # -- 읽기 ------------------------------------------------------------------

    def ping(self) -> bool:
        return bool(self._call(self.client.ping))

    def current_meta(self, datasets: Sequence[str]) -> dict[str, GenerationMeta | None]:
        """데이터셋별 지금 세대 meta(없거나 깨졌으면 None). 두 왕복."""
        pointers = self._call(lambda: self.client.mget([self.pointer_key(d) for d in datasets]))
        loaded = [(d, _text(p)) for d, p in zip(datasets, pointers, strict=True) if p is not None]
        metas = self._call(
            lambda: self.client.mget([self.gen_key(d, g, "meta") for d, g in loaded])
        ) if loaded else []
        result: dict[str, GenerationMeta | None] = dict.fromkeys(datasets)
        for (dataset, _), raw in zip(loaded, metas, strict=True):
            result[dataset] = self._meta(dataset, raw)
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
                    pipe.hmget(self.gen_key(dataset, generation, SOURCES_PART), list(ids))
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
                sources: list[bytes | None] = [None] * len(ids)
                if ids:
                    values, sources = list(raw[position]), list(raw[position + 1])
                    position += 2
                if meta_raw is None:
                    vanished = True
                    out.append(DatasetRead(dataset, "unavailable", None, [None] * len(ids)))
                    continue
                meta = self._meta(dataset, meta_raw)
                if meta is None:
                    out.append(DatasetRead(dataset, "unavailable", None, [None] * len(ids)))
                    continue
                out.append(DatasetRead(dataset, "ok", meta, values, sources))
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

    def get_values_many(
        self, requests: Sequence[tuple[str, str, Sequence[str]]],
    ) -> list[list[bytes | None]]:
        """여러 데이터셋의 HMGET을 한 pipeline(한 왕복)으로."""
        pipe = self.client.pipeline(transaction=False)
        for dataset, generation, ids in requests:
            if ids:
                pipe.hmget(self.gen_key(dataset, generation, "items"), list(ids))
        raw = self._call(pipe.execute) if any(ids for _, _, ids in requests) else []
        out: list[list[bytes | None]] = []
        position = 0
        for _, _, ids in requests:
            if ids:
                out.append(list(raw[position]))
                position += 1
            else:
                out.append([])
        return out

    def nearby_many(
        self, dataset: str, generation: str,
        searches: Sequence[tuple[float, float, float, int, str]], *, require_geo: bool = False,
    ) -> list[list[tuple[str, float]]]:
        """(위도, 경도, 반경 m, 개수, GEO 키) 검색을 입력 순서대로 한 왕복에 읽는다."""
        if not searches:
            return []
        pipe = self.client.pipeline(transaction=False)
        for lat, lon, radius, count, part in searches:
            pipe.geosearch(
                self.gen_key(dataset, generation, part), longitude=lon, latitude=lat,
                radius=radius, unit="m", sort="ASC", count=count, withdist=True,
            )
        # GEOSEARCH는 키 유실도 반경 내 0건으로 돌려준다. 같은 세대를 검색 후 확인한다.
        if require_geo:
            pipe.exists(self.gen_key(dataset, generation, "geo"))
        groups = self._call(pipe.execute)
        if require_geo and not groups.pop():
            raise DetailStoreUnavailable("위치 세대의 GEO 인덱스가 없습니다.")
        return [[(_text(key), float(distance)) for key, distance in hits] for hits in groups]

    def nearby(
        self, dataset: str, generation: str, *, lon: float, lat: float, radius_m: float,
        count: int, part: str = "geo",
    ) -> list[tuple[str, float]]:
        """좌표에서 ``radius_m`` 안의 위치(가까운 순, 거리 m). ``part``는 GEO 키 이름."""
        if abs(lat) > GEO_LAT_LIMIT:
            return []
        key = self.gen_key(dataset, generation, part)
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
        snapshot_ids: Sequence[str] = (),
        geo: Mapping[str, Mapping[str, tuple[float, float]]] | None = None,
        sources: Mapping[str, bytes] | None = None, max_age: timedelta | None = None,
        allow_empty: bool = False,
    ) -> SwapResult:
        """새 세대를 쓰고 포인터를 교체한 뒤 옛 세대를 지운다. 값이 같으면 meta만 갱신한다.

        ``sources``는 위치별 원천 수집 시각이다. 값이 그대로여도 매번 바꾸고, 없으면 지운다(모름).
        ``max_age``는 이 세대의 ``source_collected_at``에 적용할 상한이다. 모르면 고정 상한을 쓴다.

        ``geo``는 GEO 키 이름(:data:`GEO_PARTS`) → ``location_id → (lon, lat)``이다.
        """
        name = dataset.name
        if geo and set(geo) - set(GEO_PARTS):
            raise ValueError(f"알 수 없는 GEO 키: {sorted(set(geo) - set(GEO_PARTS))}")
        token = secrets.token_hex(16)
        locked = self._call(
            lambda: self.client.set(self.lock_key(name), token, nx=True, ex=self.lock_ttl)
        )
        if not locked:
            return SwapResult(name, self._lock_outcome(name), None, len(items), 0)
        try:
            return self._write_locked(
                dataset, items, source_collected_at=source_collected_at,
                source_status=source_status, snapshot_ids=tuple(snapshot_ids), geo=geo or {},
                sources=sources or {}, allow_empty=allow_empty,
                max_age_seconds=None if max_age is None else int(max_age.total_seconds()),
            )
        finally:
            try:
                self._release(keys=[self.lock_key(name)], args=[token])
            except RedisError:
                # 잠금은 TTL로 풀린다. 다음 writer가 한 번 건너뛸 뿐이다.
                logger.warning("weather_detail_lock_release_failed dataset=%s", name)

    def _lock_outcome(self, name: str) -> Literal["locked", "locked_stale"]:
        """잠금을 쥔 writer가 run 상한보다 오래 쥐었으면 ``locked_stale``(정상 건너뜀이 아니다)."""
        remaining = self._call(lambda: self.client.ttl(self.lock_key(name)))
        held = self.lock_ttl - int(remaining) if int(remaining) >= 0 else self.lock_ttl
        return "locked_stale" if held > self.lock_max_hold else "locked"

    def _write_locked(
        self, dataset: DetailDataset, items: Mapping[str, bytes], *,
        source_collected_at: datetime | None, source_status: Literal["ok", "stale"],
        snapshot_ids: tuple[str, ...], geo: Mapping[str, Mapping[str, tuple[float, float]]],
        sources: Mapping[str, bytes], allow_empty: bool, max_age_seconds: int | None,
    ) -> SwapResult:
        name = dataset.name
        now = self.clock()
        size = sum(len(value) for value in items.values())
        digest = self.digest(items, extra=self._geo_digest(geo))
        current = self.current_meta([name])[name]
        pointer = self._call(lambda: self.client.get(self.pointer_key(name)))
        old = _text(pointer) if pointer is not None else ""
        if current is not None and current.generation == old and current.digest == digest:
            touched = replace(
                current, checked_at=now, source_collected_at=source_collected_at,
                source_status=source_status, snapshot_ids=snapshot_ids,
                max_age_seconds=max_age_seconds,
            )
            # 누락된 세대는 확인 시각만 연장하지 않고 아래의 정상 게시 경로로 복구한다.
            parts = ["meta"]
            if items:
                parts.append("items")
            if current.has_geo:
                parts.append("geo")
            result = self._call(lambda: self._touch(
                keys=[self.pointer_key(name), *(self.gen_key(name, old, p) for p in parts)],
                args=[old, touched.dumps()],
            ))
            if int(result) == 1:
                self._replace_sources(self.gen_key(name, old, SOURCES_PART), sources)
                swept = self.sweep(name, keep={old})
                return SwapResult(name, "unchanged", old, current.count, current.bytes,
                                  swept_keys=swept)
        if not items and not allow_empty and current is not None and current.count > 0:
            # 원천이 빈 집합을 줬다고 채워진 세대를 비우지 않는다. 직전 세대를 그대로 둔다.
            return SwapResult(name, "refused", old or None, 0, 0)
        generation = f"{now:%Y%m%dT%H%M%S}-{secrets.token_hex(4)}"
        written = self._write_keys(dataset, generation, items, geo, sources)
        meta = GenerationMeta(
            generation=generation, dataset=name, count=len(items), digest=digest, bytes=size,
            loaded_at=now, checked_at=now, source_collected_at=source_collected_at,
            source_status=source_status, snapshot_ids=snapshot_ids,
            has_geo=self.gen_key(name, generation, "geo") in written,
            max_age_seconds=max_age_seconds,
        )
        meta_key = self.gen_key(name, generation, "meta")
        try:
            self._call(lambda: self.client.set(meta_key, meta.dumps(), ex=self.build_ttl))
        except DetailStoreError:
            self._discard(written)
            raise
        written.append(meta_key)
        old_keys = (
            [self.gen_key(name, old, part) for part in ("meta", "items", SOURCES_PART, *GEO_PARTS)]
            if old else []
        )
        try:
            status, detail = self._call(lambda: self._flip(
                keys=[self.pointer_key(name), *written, *old_keys],
                args=[old, generation, len(written), self.retire_grace],
            ))
        except DetailStoreError as failed:
            # 응답만 잃었을 수 있다 — 스크립트가 이미 돌았으면 새 세대가 지금 세대다. 그 키를
            # 지우면 살아 있는 세대를 지운다. 포인터를 다시 읽어 판정하고, 그것도 못 읽으면 키를
            # 그대로 둔다(교체 전이면 build TTL로 사라지고, 교체됐으면 그대로가 맞다).
            try:
                landed = self.client.get(self.pointer_key(name))
            except RedisError:
                logger.warning("weather_detail_swap_unknown dataset=%s", name)
                raise failed from None
            if landed is None or _text(landed) != generation:
                self._discard(written)
                raise
            logger.warning("weather_detail_swap_reply_lost dataset=%s", name)
            status, detail = 1, old
        if int(status) != 1:
            self._discard(written)
            raise DetailSwapConflict(
                f"{name} 교체 직전 검사가 어긋났습니다(status={int(status)}, "
                f"detail={_text(detail)[:80]})."
            )
        swept = self.sweep(name, keep={generation, old} - {""})
        return SwapResult(name, "swapped", generation, len(items), size,
                          retired=old or None, swept_keys=swept)

    @staticmethod
    def _geo_digest(geo: Mapping[str, Mapping[str, tuple[float, float]]]) -> list[str]:
        return [
            f"{part}:{key}" for part in sorted(geo) for key in sorted(geo[part])
        ]

    def _write_keys(
        self, dataset: DetailDataset, generation: str, items: Mapping[str, bytes],
        geo: Mapping[str, Mapping[str, tuple[float, float]]], sources: Mapping[str, bytes],
    ) -> list[str]:
        name = dataset.name
        written: list[str] = []
        items_key = self.gen_key(name, generation, "items")
        sources_key = self.gen_key(name, generation, SOURCES_PART)
        geo_keys = [self.gen_key(name, generation, part) for part in GEO_PARTS]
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
            if sources:
                self._replace_sources(sources_key, sources, ttl=self.build_ttl)
                written.append(sources_key)
            for part in GEO_PARTS:
                geo_key = self.gen_key(name, generation, part)
                points = [
                    (lon, lat, key) for key, (lon, lat) in (geo.get(part) or {}).items()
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
            self._discard([items_key, sources_key, *geo_keys])
            raise
        return written

    def _replace_sources(
        self, key: str, sources: Mapping[str, bytes], *, ttl: int | None = None,
    ) -> None:
        """한 번에 바꾼다. 읽는 쪽이 빈 자리(모름)와 옛 시각을 섞어 보지 않는다."""
        pipe = self.client.pipeline(transaction=True)
        pipe.unlink(key)
        if sources:
            pipe.hset(key, mapping=dict(sources))
            if ttl is not None:
                pipe.expire(key, ttl)
        self._call(pipe.execute)

    def _discard(self, keys: Sequence[str]) -> None:
        try:
            if keys:
                self.client.unlink(*keys)
        except RedisError:
            # build TTL이 지운다.
            logger.warning("weather_detail_discard_failed keys=%d", len(keys))

    def sweep(self, dataset: str, *, keep: set[str]) -> int:
        """``keep`` 밖 세대 중 **TTL이 없는** 키를 지운다.

        TTL이 있는 키는 grace 중인 물러난 세대이거나 쓰는 중인 세대라 저절로 사라진다(지금 읽는
        요청·다른 writer를 끊지 않는다). TTL 없이 포인터 밖에 남은 키만 누수다.
        """
        pattern = f"{self.prefix}:{dataset}:g:*"
        marker = f"{self.prefix}:{dataset}:g:"
        candidates: list[str] = []
        for key in self._call(lambda: list(self.client.scan_iter(match=pattern, count=500))):
            text = _text(key)
            generation = text[len(marker):].rsplit(":", 1)[0]
            if generation not in keep:
                candidates.append(text)
        doomed: list[str] = []
        for start in range(0, len(candidates), WRITE_BATCH):
            chunk = candidates[start:start + WRITE_BATCH]
            pipe = self.client.pipeline(transaction=False)
            for key in chunk:
                pipe.ttl(key)
            ttls = self._call(pipe.execute)
            doomed.extend(key for key, ttl in zip(chunk, ttls, strict=True) if int(ttl) == -1)
        for start in range(0, len(doomed), WRITE_BATCH):
            chunk = doomed[start:start + WRITE_BATCH]
            self._call(partial(self.client.unlink, *chunk))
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
            self._call(partial(self.client.unlink, *chunk))
        return len(doomed)

    def memory_used(self) -> int | None:
        try:
            info = self.client.info("memory")
        except RedisError:
            return None
        value = info.get("used_memory") if isinstance(info, dict) else None
        return int(value) if value is not None else None
