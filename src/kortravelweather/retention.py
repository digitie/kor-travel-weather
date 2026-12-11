"""KMA 단기예보의 대상시각 기준 보존정책과 유한 정리 예산."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from time import monotonic
from typing import Any, NamedTuple, Protocol, TypeGuard
from uuid import uuid4

from .models import WeatherValue

SHORT_FORECAST_HOURS = 6
SHORT_FORECAST_PREDICATE = (
    "provider = 'python-kma-api' AND dataset_key = 'kma_short_forecast' "
    "AND weather_domain = 'kma_short_forecast' AND forecast_style = 'short' "
    "AND valid_at IS NOT NULL"
)
#: 뒤의 세 열(location_id·metric_key·target_at)은 그 fact를 가리킬 수 있는 포인터의 기본키
#: 나머지다(제공처·dataset·domain·형식은 ``SHORT_FORECAST_PREDICATE``가 고정한다). 포인터 표에는
#: ``value_id`` 색인이 없어(ADR-109) 포인터를 논리 지점으로 찾는다.
_EXPIRED_ROWS = (
    "SELECT value_id, known_at, valid_at, tableoid, ctid::text, location_id, metric_key, "
    "target_at FROM weather_values WHERE "
    + SHORT_FORECAST_PREDICATE
    + " AND valid_at < :cutoff"
)
#: 정리 순서는 부분 인덱스 ``(valid_at, known_at, value_id)`` 순서와 같다. 지운 행은
#: VACUUM 전까지 인덱스 머리에 죽은 항목으로 남으므로, 다음 batch와 다음 실행은
#: 머리부터 다시 읽지 않고 이미 지운 마지막 키 뒤에서 index scan을 시작한다.
SHORT_FORECAST_AFTER = (
    " AND (valid_at, known_at, value_id) > (:after_valid_at, :after_known_at, :after_value_id)"
)
_CANDIDATE_ORDER = " ORDER BY valid_at, known_at, value_id LIMIT :batch_size"
SHORT_FORECAST_CANDIDATES_SQL = _EXPIRED_ROWS + _CANDIDATE_ORDER
SHORT_FORECAST_CANDIDATES_AFTER_SQL = _EXPIRED_ROWS + SHORT_FORECAST_AFTER + _CANDIDATE_ORDER
# 운영 사전 count는 별도 읽기 계획/5초 예산 검토 후 root만 실행한다.
SHORT_FORECAST_COUNT_SQL = (
    "SELECT COUNT(*) FROM weather_values WHERE "
    + SHORT_FORECAST_PREDICATE + " AND valid_at < :cutoff"
)
SHORT_FORECAST_EXISTS_SQL = (
    "SELECT EXISTS (SELECT 1 FROM weather_values WHERE "
    + SHORT_FORECAST_PREDICATE
    + " AND valid_at < :cutoff)"
)
SHORT_FORECAST_EXISTS_AFTER_SQL = (
    "SELECT EXISTS (SELECT 1 FROM weather_values WHERE "
    + SHORT_FORECAST_PREDICATE
    + " AND valid_at < :cutoff"
    + SHORT_FORECAST_AFTER
    + ")"
)
#: 같은 transaction에서 FOR UPDATE로 잠근 행을 그 물리 위치(ctid)로 지운다.
#: 잠긴 행은 갱신(불변 trigger)·이동(VACUUM FULL 등)이 막혀 위치가 바뀌지 않는다.
#: known_at 범위가 그 partition 하나로 pruning하고 tableoid가 다른 partition의 같은
#: 위치를 배제한다. pair 조인 삭제가 행마다 PK를 찾던 무작위 읽기(운영 1000행에
#: 1525 page·2.5초)를 없애며, RETURNING으로 고른 키와 정확히 같은지 확인한다.
SHORT_FORECAST_DELETE_SQL = (
    "DELETE FROM weather_values WHERE tableoid = CAST(:relation AS oid) "
    "AND ctid = ANY(CAST(:tids AS tid[])) AND known_at >= :low AND known_at <= :high "
    "RETURNING value_id, known_at"
)
#: 고른 fact를 가리키는 포인터를 지운다. 배열의 같은 위치가 fact 하나다. 기본키(논리 지점)로
#: 찾고, 포인터가 바로 그 판(``value_id``·``known_at``)을 가리킬 때만 지운다 — 더 새 판을
#: 가리키는 포인터는 남는다.
SHORT_FORECAST_POINTER_DELETE_SQL = (
    "DELETE FROM weather_current_values cv USING unnest("
    "CAST(:location_ids AS varchar[]), CAST(:metric_keys AS varchar[]), "
    "CAST(:target_ats AS timestamptz[]), CAST(:value_ids AS varchar[]), "
    "CAST(:known_ats AS timestamptz[])) "
    "AS k(location_id, metric_key, target_at, value_id, known_at) "
    "WHERE cv.location_id = k.location_id AND cv.provider = 'python-kma-api' "
    "AND cv.dataset_key = 'kma_short_forecast' AND cv.weather_domain = 'kma_short_forecast' "
    "AND cv.forecast_style = 'short' AND cv.metric_key = k.metric_key "
    "AND cv.target_at = k.target_at AND cv.value_id = k.value_id AND cv.known_at = k.known_at"
)
#: 정상 문장의 예산. 이어 읽기·삭제·남은행 확인은 모두 이 안에 끝난다.
STATEMENT_TIMEOUT_MS = 5000
#: 이어 읽을 위치가 없을 때 첫 선택이 인덱스 머리의 죽은 항목을 지나는 상한.
#: 비용은 마지막 VACUUM 이후 지운 행 수에 비례하며 위치를 잃었을 때만 한 번 낸다.
HEAD_STATEMENT_TIMEOUT_MS = 45000
#: 한 batch 상한. 삭제 두 문장이 각각 정상 문장 예산 안에 끝나는 크기다.
MAX_BATCH_SIZE = 1000
RESUME_METADATA_KEYS = ("resume_valid_at", "resume_known_at", "resume_value_id")
#: 저장한 위치가 뜻을 갖는 정책. 경계 시간이나 대상 predicate가 바뀌면 옛 위치를 버린다.
RETENTION_POLICY = (
    f"{SHORT_FORECAST_HOURS}h:"
    + hashlib.sha256(SHORT_FORECAST_PREDICATE.encode()).hexdigest()[:12]
)
#: 위치를 따라가더라도 이 간격마다 한 번은 인덱스 머리부터 다시 훑는다.
#: 위치 앞에 늦게 들어온 행(복원·늦은 재수집·시계 역행 등)을 영구히 놓치지 않게 한다.
HEAD_SWEEP_INTERVAL = timedelta(hours=24)
#: 남은 backlog의 지연 상한이 이보다 크면 "뒤처짐"이다.
BACKLOG_LAG_ALERT = timedelta(hours=24)
#: 뒤처진 채 지연 상한이 앞 실행보다 줄지 않은 실행이 이만큼 연속되면 실패로 알린다(약70분).
#: 단기예보 valid_at은 정시 단위라 지연 상한은 한 대상시각(약10만 행, 약1시간 유입) 안에서는
#: 실행마다 600초씩 오르다가 위치가 다음 정시로 넘어갈 때 한꺼번에 준다. 처리량이 유입 이상이면
#: 6실행(1시간) 안에 정시를 넘어 횟수가 0으로 돌아가므로, 7회 연속은 1시간 넘게 정시 하나도
#: 넘지 못한 상태(처리량이 유입의 약0.85배 미만)다. 뒤처졌어도 줄고 있으면 성공이다.
LAG_STALL_RUNS = 7
#: 실행당 작업 예산의 상한(초). 마지막 batch(문장당5초×4)·머리 탐색·run 기동을 더해도
#: job의 ``dagster/max_runtime`` 300초 안에 끝나는 값이다.
MAX_BUDGET_SECONDS = 180


class ShortForecastPartitionRetained(RuntimeError):
    """지난 known_at partition에도 보존할 단기예보가 있어 DDL을 보류한다."""


class ShortForecastKey(NamedTuple):
    """부분 인덱스 순서의 정리 위치. 이 실행이 이 키까지 순서대로 지웠다는 기록이다.

    정상 수집은 batch 시작 경계보다 오래된 단기예보를 저장하지 않지만, 위치 앞에 만료 행이
    다시 생길 수는 있다(DB 복원·이동, 늦게 commit한 수집, 시계 역행, 정책 변경 등).
    그래서 위치는 ``resume_position``이 정책·DB·경계·주기 머리 훑기로 검사한 뒤에만 쓴다.
    """

    valid_at: datetime
    known_at: datetime
    value_id: str

    def params(self) -> dict[str, Any]:
        return {
            "after_valid_at": self.valid_at,
            "after_known_at": self.known_at,
            "after_value_id": self.value_id,
        }

    def as_metadata(self) -> dict[str, str]:
        return dict(zip(
            RESUME_METADATA_KEYS,
            (self.valid_at.isoformat(), self.known_at.isoformat(), self.value_id),
            strict=True,
        ))

    @classmethod
    def from_metadata(cls, values: Mapping[str, object]) -> ShortForecastKey | None:
        """앞 실행 metadata의 위치. 없거나 모양이 다르면 머리부터 시작하도록 None."""
        raw = [values.get(key) for key in RESUME_METADATA_KEYS]
        if not all(isinstance(item, str) and item for item in raw):
            return None
        valid_raw, known_raw, value_id = (str(item) for item in raw)
        try:
            valid_at = datetime.fromisoformat(valid_raw)
            known_at = datetime.fromisoformat(known_raw)
        except ValueError:
            return None
        if valid_at.tzinfo is None or known_at.tzinfo is None or len(value_id) > 64:
            return None
        return cls(valid_at.astimezone(UTC), known_at.astimezone(UTC), value_id)


def short_forecast_cutoff(now: datetime) -> datetime:
    """현재시각은 한 batch에 한 번만 받고 UTC의 엄격한6시간 경계를 계산한다."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("보존 기준시각은 timezone-aware여야 합니다.")
    return now.astimezone(UTC) - timedelta(hours=SHORT_FORECAST_HOURS)


def _short_forecast(value: WeatherValue) -> bool:
    return (
        value.provider == "python-kma-api"
        and value.dataset_key == "kma_short_forecast"
        and value.weather_domain == "kma_short_forecast"
        and value.forecast_style.value == "short"
    )


def expired_short_forecast(value: WeatherValue, cutoff: datetime) -> bool:
    """정확한 KMA 단기예보만 검사하며 미래/NULL·다른 원천은 보존한다."""
    return _short_forecast(value) and value.valid_at is not None and value.valid_at < cutoff


def retained_short_forecast(value: WeatherValue, cutoff: datetime) -> bool:
    """최근6시간과 미래 대상시각은 잊힌 수신 clock 때문에 제외하지 않는다."""
    return _short_forecast(value) and value.valid_at is not None and value.valid_at >= cutoff


class _ShortForecastRepository(Protocol):
    def purge_expired_short_forecast(
        self, *, cutoff: datetime, batch_size: int, dry_run: bool,
        after: ShortForecastKey | None, statement_timeout_ms: int,
    ) -> dict[str, Any]: ...


def _select_timeout_ms(position: ShortForecastKey | None, remaining_seconds: float) -> int:
    """이어 읽을 위치가 있으면 정상 예산, 없으면 남은 작업 예산 안의 머리 탐색 상한."""
    if position is not None:
        return STATEMENT_TIMEOUT_MS
    budget_ms = int(remaining_seconds * 1000)
    return max(STATEMENT_TIMEOUT_MS, min(HEAD_STATEMENT_TIMEOUT_MS, budget_ms))


def _position_metadata(position: ShortForecastKey | None) -> dict[str, str | None]:
    if position is None:
        return dict.fromkeys(RESUME_METADATA_KEYS)
    return dict(position.as_metadata())


def _aware(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo is not None else None


class ResumeDecision(NamedTuple):
    """이번 실행의 시작 위치. ``after``가 None이면 인덱스 머리부터 시작한다.

    ``fallback``은 주기 머리 훑기 때만 채운다. 저장 위치 자체는 믿을 만하므로 머리 탐색이
    문장 예산 안에 끝나지 않으면 같은 실행이 그 위치에서 이어 정리한다.
    """

    after: ShortForecastKey | None
    head_scan_at: datetime | None
    discarded: str | None
    fallback: ShortForecastKey | None = None


def resume_position(
    previous: Mapping[str, object], *, cutoff: datetime, database: str | None, now: datetime,
) -> ResumeDecision:
    """앞 실행 metadata에서 이어 읽을 위치·마지막 머리 훑기 시각·버린 이유를 고른다.

    위치는 같은 정책·같은 DB에서 남긴 것이고, 경계보다 앞서 있지 않으며, 마지막 머리 훑기가
    ``HEAD_SWEEP_INTERVAL`` 안일 때만 쓴다. 정책·DB·경계가 어긋나면 위치를 버리고 머리부터
    시작한다. 주기 훑기만 해당하면 머리부터 시작하되 위치를 ``fallback``으로 남긴다.
    """
    key = ShortForecastKey.from_metadata(previous)
    if key is None:
        return ResumeDecision(None, None, None)
    if previous.get("resume_policy") != RETENTION_POLICY:
        return ResumeDecision(None, None, "policy_changed")
    if database is None or previous.get("resume_database") != database:
        return ResumeDecision(None, None, "database_changed")
    if key.valid_at >= cutoff:
        return ResumeDecision(None, None, "ahead_of_cutoff")
    swept = _aware(previous.get("head_scan_at"))
    if swept is None or now.astimezone(UTC) - swept >= HEAD_SWEEP_INTERVAL:
        return ResumeDecision(None, None, "periodic_head_sweep", key)
    return ResumeDecision(key, swept, None)


def run_short_forecast_retention(
    repository: _ShortForecastRepository, *, cutoff: datetime,
    dry_run: bool = True, batch_size: int = 1000,
    max_batches: int = 100, budget_seconds: float = 60,
    on_progress: Callable[[dict[str, Any]], None] | None = None,
    after: ShortForecastKey | None = None,
    database: str | None = None,
    head_scan_at: datetime | None = None,
    now: datetime | None = None,
    fallback: ShortForecastKey | None = None,
) -> dict[str, Any]:
    """각 transaction은 독립 commit하며 실패·예산 소진을 완료로 숨기지 않는다.

    ``after``는 앞 실행이 지운 마지막 키다(``resume_position``으로 검사한 것). 각 batch는 직전
    batch의 마지막 키 뒤에서 이어 고르므로 같은 실행 안에서 지운 행의 죽은 인덱스 항목을
    다시 지나지 않는다. 경계보다 앞선 위치는 버리고 머리부터 시작한다.
    ``fallback``은 주기 머리 훑기의 첫 선택이 문장 timeout으로 진척 없이 끝났을 때 같은
    실행이 이어 읽을 위치다(훑기는 다음 주기에 다시 시도한다).
    결과의 ``resume_*``·``resume_policy``·``resume_database``·``head_scan_at``은 다음 실행이
    위치를 검사·승계할 metadata다. ``backlog_lag_seconds``는 경계 − 마지막으로 지운 키의
    대상시각이며, 남은 가장 오래된 행은 그 뒤에 있으므로 실제 지연의 **상한**이다.
    """
    if not 1 <= max_batches <= 100 or not 0 < budget_seconds <= MAX_BUDGET_SECONDS:
        raise ValueError(f"정리 예산은 최대100 batch/{MAX_BUDGET_SECONDS}초입니다.")
    started = monotonic()
    discarded = None
    if after is not None and after.valid_at >= cutoff:
        after, discarded = None, "ahead_of_cutoff"
    if fallback is not None and (after is not None or fallback.valid_at >= cutoff):
        fallback = None
    position = after
    scanned = head_scan_at if after is not None else (now or datetime.now(UTC))
    result: dict[str, Any] = {
        "operation_id": str(uuid4()), "cutoff": cutoff.isoformat(),
        "dry_run": dry_run, "batches": 0, "matched_in_batches": 0,
        "pointers_deleted": 0, "facts_deleted": 0, "remaining": None,
        "status": "budget_exhausted", "resumed": after is not None,
        "resume_discarded": discarded, "head_sweep_timed_out": False,
        "error_class": None, "backlog_lag_seconds": None, "deferred_reason": None,
        "budget_seconds": budget_seconds,
        "resume_policy": RETENTION_POLICY, "resume_database": database,
        "head_scan_at": scanned.astimezone(UTC).isoformat() if scanned is not None else None,
        **_position_metadata(position),
    }
    for _ in range(1 if dry_run else max_batches):
        elapsed = monotonic() - started
        if elapsed >= budget_seconds:
            break
        result["elapsed_seconds"] = elapsed
        result["remaining_budget_seconds"] = max(0, budget_seconds - elapsed)
        if on_progress is not None:
            on_progress({**result, "phase": "BATCH_INTENT"})
        report = repository.purge_expired_short_forecast(
            cutoff=cutoff, batch_size=batch_size, dry_run=dry_run, after=position,
            statement_timeout_ms=_select_timeout_ms(position, budget_seconds - elapsed),
        )
        result["batches"] += 1
        for key in ("pointers_deleted", "facts_deleted"):
            result[key] += report[key]
        result["matched_in_batches"] += report["matched_in_batch"]
        if report["remaining"] is not None or result["remaining"] is None:
            # 연기된 batch의 알 수 없음(None)이 앞 batch가 확인한 남은행을 지우지 않는다.
            result["remaining"] = report["remaining"]
        result["last_batch_elapsed_seconds"] = report.get("elapsed_seconds")
        if report.get("error_class"):
            result["error_class"] = report["error_class"]
        if not dry_run and report.get("last_key") is not None:
            # dry-run은 지우지 않으므로 다음 실행의 위치를 앞당기지 않는다.
            position = report["last_key"]
            result.update(_position_metadata(position))
        result["elapsed_seconds"] = monotonic() - started
        result["remaining_budget_seconds"] = max(0, budget_seconds - result["elapsed_seconds"])
        if on_progress is not None:
            on_progress({
                **result, "phase": "DRY_RUN_SNAPSHOT" if dry_run else "BATCH_COMMITTED",
            })
        if (
            report["deferred"] and fallback is not None and position is None
            and not result["facts_deleted"] and report.get("error_class") == "QueryCanceled"
        ):
            # 주기 머리 훑기가 VACUUM 전 죽은 항목 때문에 문장 예산을 넘었다. 저장 위치에서
            # 이어 정리하고, 훑기는 다음 주기에 다시 시도한다(시도 시각은 head_scan_at).
            position, fallback = fallback, None
            result.update(_position_metadata(position))
            result["head_sweep_timed_out"] = True
            result["resumed"] = True
            continue
        if report["deferred"]:
            result["status"] = "deferred"
            result["deferred_reason"] = report.get("deferred_reason") or report.get("error_class")
            break
        if dry_run:
            result["status"] = "dry_run"
            break
        if not report["remaining"]:
            result["status"] = "complete_snapshot"
            break
        if not report["matched_in_batch"]:
            # 남은 행이 있는데 고른 행이 없으면 같은 행을100회 즉시 재조회하지 않는다.
            # 남은 행은 다음 실행으로 연기하며 완료로 표시하지 않는다.
            result["status"] = "deferred"
            result["deferred_reason"] = "empty_selection"
            break
    if result["remaining"] is False:
        result["backlog_lag_seconds"] = 0.0
    elif result["remaining"] and position is not None:
        # 위치 뒤의 가장 오래된 행은 위치보다 늦으므로 이 값은 실제 지연의 상한이다.
        result["backlog_lag_seconds"] = max(0.0, (cutoff - position.valid_at).total_seconds())
    result["elapsed_seconds"] = monotonic() - started
    return result


#: 진척 없는 실행이 이만큼 연속돼야 실패로 알린다(10분 주기 → 30분).
#: 2026-11-10~23 odroid 31건의 "진척 없음"은 전부 다음 실행에서 회복된 일시 연기였다:
#: 일별 이력 정리와의 advisory lock 경합(01:50~02:20 KST, 0.3~0.9초) 18건, CPU 포화 시
#: 첫 선택의 문장 timeout(QueryCanceled, 5~13초) 13건. 한 번의 연기를 빨간 run으로 두면
#: 운영자는 진짜 정체(연속 실패, backlog 정체)를 그 사이에서 구분하지 못한다.
NO_PROGRESS_ALERT_RUNS = 3
#: 이 사유의 연기는 정체로 세지 않는다. 일별 정리가 같은 일을 하고 있고, 그 job은 자기 실패를
#: 따로 알린다.
EXPECTED_DEFERRALS = frozenset({"history_purge_running"})


def no_progress_runs(previous_runs: int, result: Mapping[str, Any]) -> int:
    """이번 실행을 포함한 연속 무진척 횟수. 진척이 있으면 0, 예정된 연기는 앞 값을 유지한다."""
    if made_progress(result):
        return 0
    if result.get("deferred_reason") in EXPECTED_DEFERRALS:
        return previous_runs
    return previous_runs + 1


def made_progress(result: Mapping[str, Any]) -> bool:
    """정리 완료이거나 이번 실행에서 실제로 지운 행이 있으면 진척이다. dry-run은 진척이 아니다."""
    if result.get("dry_run"):
        return False
    return result.get("status") == "complete_snapshot" or bool(result.get("facts_deleted"))


def _number(value: object) -> TypeGuard[int | float]:
    return isinstance(value, int | float) and not isinstance(value, bool)


def lag_stall_runs(previous: Mapping[str, object], result: Mapping[str, Any]) -> int:
    """뒤처진(지연 상한 > 24시간) 채 앞 실행보다 지연 상한이 줄지 않은 연속 실행 수.

    뒤처지지 않았거나 앞 실행의 ``backlog_lag_seconds``보다 줄었으면(따라잡는 중) 0이다.
    앞 기록이 없으면 줄었다고 볼 근거가 없어 앞 횟수에 1을 더한다.
    """
    lag = result.get("backlog_lag_seconds")
    if (
        not result.get("remaining") or not _number(lag)
        or lag <= BACKLOG_LAG_ALERT.total_seconds()
    ):
        return 0
    before = previous.get("backlog_lag_seconds")
    if _number(before) and lag < before:
        return 0
    runs = previous.get("lag_stall_runs")
    prior = runs if isinstance(runs, int) and not isinstance(runs, bool) and runs > 0 else 0
    return prior + 1


def backlog_stalled(result: Mapping[str, Any]) -> bool:
    """뒤처진 채 ``LAG_STALL_RUNS``회 연속 줄지 않았으면 진척이 있어도 실패로 알린다."""
    runs = result.get("lag_stall_runs")
    return isinstance(runs, int) and not isinstance(runs, bool) and runs >= LAG_STALL_RUNS
