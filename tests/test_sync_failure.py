"""실패 원인 라벨(common ``failure_cause`` + :mod:`kortravelweather.sync_catalog`)과 상태 gauge.

common 1.8.1로 옮기기 전 Weather ``sync_failure.py``(``[예외클래스:종류]`` 서명)를 oracle로 두고
새 라벨과 비교한다. 같아야 하는 것과 의도적으로 바뀌는 것:

- 같다: 상태 gauge의 값(0/1)과 상태 라벨(``none``·``partial``·``unclassified``), metric·label
  이름, 메시지와 무관한 안정성(값이 달라도 같은 series), 형식 변경 경보의 대상(옛
  ``cause=~".*SchemaDriftError.*"``가 맞던 실패는 새 ``cause="schema_drift"``도 맞는다).
- 바뀐다: ``cause`` 값이 클래스:종류 서명에서 닫힌 어휘로(``ForestParseError:envelope`` →
  ``parse``). 배포 전 행은 ``weather_legacy_cause``로 같은 라벨이 되어 배포 때 한 번만 바뀐다.

실제 provider lib 클래스(설치된 고정 버전)로 시험한다 — 클래스 계층·속성이 lib에서 바뀌면 여기서
드러난다.
"""

from __future__ import annotations

import importlib
import inspect
import pkgutil
import random
import re
from collections.abc import Iterator
from types import ModuleType

import pytest
from kortravelcommon.failure_cause import CAUSE_NONE, DEFAULT_LABELER
from krex.exceptions import KrexError, KrexSchemaDriftError
from krforest.exceptions import ForestApiError, ForestParseError, ForestSchemaDriftError

from kortravelweather.metrics import sync_failing_exposition
from kortravelweather.providers import is_schema_drift
from kortravelweather.providers.base import ProviderSchemaDriftError
from kortravelweather.providers.krex import UpstreamBlocked
from kortravelweather.providers.krforest_dust import DustPageEmpty
from kortravelweather.sync_catalog import (
    CAUSE_UPSTREAM_BLOCKED,
    WEATHER_CAUSES,
    WEATHER_CAUSES_BASE,
    weather_legacy_cause,
)

# --- oracle: common 1.8.1 이전 Weather ``sync_failure.py``·``sync_failing_exposition`` 그대로 ---

_UNSAFE = re.compile(r"[^A-Za-z0-9_.:-]")
_OLD_PREFIX = re.compile(r"^\[(?P<signature>[A-Za-z0-9_.:-]{1,80})\] ")


def old_failure_signature(exc: BaseException) -> str:
    name = type(exc).__name__
    for attribute in ("failure_kind", "code", "result_code"):
        kind = getattr(exc, attribute, None)
        if isinstance(kind, str) and kind.strip():
            return _UNSAFE.sub("_", f"{name}:{kind.strip()}")[:80]
    return _UNSAFE.sub("_", name)[:80]


def old_signature_of(error: str | None) -> str | None:
    if not error:
        return None
    match = _OLD_PREFIX.match(error)
    return match.group("signature") if match else None


def old_failing(status: str, error: str | None) -> tuple[str, int]:
    if status in {"failed", "partial"}:
        if status == "partial":
            return "partial", 1
        return old_signature_of(error) or "unclassified", 1
    return "none", 0


def new_failing(status: str, error: str | None) -> tuple[str, int]:
    """``metrics.sync_failing_exposition``의 (cause, value) 선택."""
    if status in {"failed", "partial"}:
        return WEATHER_CAUSES.failing_cause(error, partial=status == "partial"), 1
    return CAUSE_NONE, 0


# --- 실제 lib 예외 ---------------------------------------------------------------------------


def _modules(package: str) -> Iterator[ModuleType]:
    root = importlib.import_module(package)
    yield root
    for info in pkgutil.walk_packages(root.__path__, prefix=f"{package}."):
        try:
            yield importlib.import_module(info.name)
        except Exception:  # noqa: BLE001 - 선택 의존성이 없는 하위 모듈은 건너뛴다
            continue


def _classes(package: str, base: type[BaseException]) -> list[type[BaseException]]:
    found: dict[str, type[BaseException]] = {}
    for module in _modules(package):
        for _, value in inspect.getmembers(module, inspect.isclass):
            if issubclass(value, base) and value.__module__.startswith(package):
                found[f"{value.__module__}.{value.__qualname__}"] = value
    return sorted(found.values(), key=lambda cls: cls.__name__)


def _make(cls: type[BaseException], **attrs: object) -> BaseException:
    """생성자 서명과 무관하게 인스턴스를 만들고 속성을 싣는다."""
    exc = cls.__new__(cls)
    BaseException.__init__(exc, "m")
    for name in ("failure_kind", "code", "result_code", "status_code", "http_status"):
        setattr(exc, name, None)
    for name, value in attrs.items():
        setattr(exc, name, value)
    return exc


KREX_CLASSES = _classes("krex", KrexError)
FOREST_CLASSES = _classes("krforest", ForestApiError)
KHOA_CLASSES = _classes("khoa", importlib.import_module("khoa.exceptions").KhoaError)

#: lib가 실제로 싣는 ``failure_kind``·``code`` 값의 표본(krforest·khoa는 모든 예외에 종류가 있다).
KINDS = (
    None, "envelope", "parse", "csv", "schema_drift", "rate_limit", "quota", "server", "no_data",
    "not_found", "auth", "agreement", "request", "network", "timeout", "transport", "config",
)


def test_every_krex_class_keeps_a_meaningful_label() -> None:
    """krex는 ``failure_kind``가 없다 — 선언(MRO)으로 모든 클래스가 ``unknown`` 아닌 라벨이다."""
    assert len(KREX_CLASSES) >= 10
    for cls in KREX_CLASSES:
        for code in (None, "SOME_CODE"):
            exc = _make(cls, code=code)
            label = WEATHER_CAUSES.label(exc)
            assert label != "unknown", cls
            # 배포 전 옛 행도 같은 라벨로 읽힌다(옛 서명 → 새 라벨이 배포 뒤 첫 run과 같다).
            assert weather_legacy_cause(old_failure_signature(exc)) == label, cls


@pytest.mark.parametrize("kind", KINDS)
def test_forest_and_khoa_labels_follow_the_failure_kind(kind: str | None) -> None:
    """krforest·khoa는 ``failure_kind`` 표로 판정한다 — 옛 행 해석과 새 판정이 같다."""
    for cls in (*FOREST_CLASSES, *KHOA_CLASSES):
        exc = _make(cls, failure_kind=kind)
        label = WEATHER_CAUSES.label(exc)
        legacy = weather_legacy_cause(old_failure_signature(exc))
        if cls.__name__.endswith("SchemaDriftError") or kind == "schema_drift":
            # 한도 소진은 형식 변경보다 먼저다(common 판정 순서 2) — 형식 변경 예외에 한도 종류가
            # 실린 조합은 lib가 만들지 않지만, 만들어지면 새 판정은 quota다(옛 경보는 drift).
            expected = "quota" if kind in {"rate_limit", "quota"} else "schema_drift"
            assert label == expected, (cls, kind)
            assert legacy == "schema_drift", (cls, kind)
        elif kind is None:
            # 종류 없는 예외는 옛 서명에도 원인이 없다(옛 행 unclassified, 새 run unknown).
            assert legacy is None, cls
        else:
            assert label == legacy, (cls, kind)
            assert label != "unknown", (cls, kind)


@pytest.mark.parametrize(
    ("kind", "status"),
    [("rate_limit", 429), ("request", 400), ("redirect", 302), ("server", 500), ("server", 503),
     ("auth", 401), ("auth", 403), ("no_data", 200), ("parse", 200)],
)
def test_forest_and_khoa_http_errors_keep_the_old_row_label(kind: str, status: int) -> None:
    """lib가 HTTP 상태와 종류를 함께 싣는 실제 오류(``_raise_for_status``)도 배포 전 행과 같은
    라벨이다.

    common 기본 순서는 HTTP 상태가 먼저라(429 → ``rate_limited``, 5xx → ``http_5xx``) 옛 서명
    (``…:rate_limit`` → ``quota``)과 어긋나 경보가 한 번 더 울렸다 — 종류 우선 규칙이 맞춘다.
    """
    for cls in (*FOREST_CLASSES, *KHOA_CLASSES):
        if cls.__name__.endswith("SchemaDriftError"):
            continue
        for attribute in ("status_code", "http_status"):
            exc = _make(cls, failure_kind=kind, **{attribute: status})
            label = WEATHER_CAUSES.label(exc)
            assert label == weather_legacy_cause(old_failure_signature(exc)), (cls, kind, status)
            assert label not in {"unknown", "http_4xx", "http_5xx", "rate_limited"}, (cls, kind)


def test_nothing_published_is_upstream_empty() -> None:
    from kortravelweather_dagster.regional_sources import NothingPublished

    exc = NothingPublished("게시 0건")
    assert old_failure_signature(exc) == "NothingPublished:nothing_published"
    assert WEATHER_CAUSES.label(exc) == "upstream_empty"
    assert weather_legacy_cause("NothingPublished:nothing_published") == "upstream_empty"


def test_every_installed_schema_drift_class_is_schema_drift() -> None:
    """설치된 provider lib의 모든 ``*SchemaDriftError``(Weather 자체 포함)가 ``schema_drift``다."""
    drift: list[type[BaseException]] = [ProviderSchemaDriftError]
    for package in ("krex", "krforest", "khoa", "kma", "airkorea"):
        try:
            drift += [cls for cls in _classes(package, Exception)
                      if cls.__name__.endswith("SchemaDriftError")]
        except ModuleNotFoundError:
            continue
    assert KrexSchemaDriftError in drift and ForestSchemaDriftError in drift
    for cls in drift:
        for code in (None, "ENVELOPE_DRIFT", "SCHEMA_DRIFT"):
            exc = _make(cls, code=code)
            assert is_schema_drift(exc), cls
            assert WEATHER_CAUSES.label(exc) == "schema_drift", (cls, code)
            assert "SchemaDriftError" in old_failure_signature(exc)
            assert weather_legacy_cause(old_failure_signature(exc)) == "schema_drift"


def test_weather_own_exceptions() -> None:
    blocked = UpstreamBlocked(
        "python-krex-api", "krex_restarea_weather",
        {"failure_kind": "upstream_blocked", "http_status": 403},
    )
    # 403이어도 edge 차단이지 자격 증명 거부(auth)가 아니다.
    assert WEATHER_CAUSES.label(blocked) == CAUSE_UPSTREAM_BLOCKED
    blocked.__cause__ = _make(KrexError)
    assert WEATHER_CAUSES.label(blocked) == CAUSE_UPSTREAM_BLOCKED
    assert weather_legacy_cause(old_failure_signature(blocked)) == CAUSE_UPSTREAM_BLOCKED
    empty = DustPageEmpty("빈 page")
    assert old_failure_signature(empty) == "DustPageEmpty:empty_page"
    assert WEATHER_CAUSES.label(empty) == "upstream_empty"
    assert weather_legacy_cause("DustPageEmpty:empty_page") == "upstream_empty"
    # 확장 라벨은 기본 판정기가 모른다 — 반드시 WEATHER_CAUSES를 쓴다.
    assert DEFAULT_LABELER.label(blocked) != CAUSE_UPSTREAM_BLOCKED


def test_krex_raised_from_none_keeps_its_class_label() -> None:
    """krex는 ``raise … from None``으로 원인을 지운다 — 형식 선언이 그 빈칸을 메운다."""
    parse_error = next(cls for cls in KREX_CLASSES if cls.__name__ == "KrexParseError")
    try:
        try:
            raise ValueError("bad json")
        except ValueError:
            raise parse_error("parse") from None
    except Exception as caught:  # noqa: BLE001
        assert WEATHER_CAUSES.label(caught) == "parse"


# --- 저장 태그 --------------------------------------------------------------------------------


def _krex_envelope(count: int) -> KrexSchemaDriftError:
    return KrexSchemaDriftError(
        f"count={count} but page 1 has no rows", endpoint="/x",
        missing_fields={"items": ("list",)}, code="ENVELOPE_DRIFT",
    )


def test_the_label_ignores_the_message() -> None:
    first = ForestParseError("totalCount=40 page 1", failure_kind="envelope")
    second = ForestParseError("totalCount=41 page 2", failure_kind="envelope")
    assert WEATHER_CAUSES.label(first) == WEATHER_CAUSES.label(second) == "parse"
    assert WEATHER_CAUSES.label(_krex_envelope(1)) == "schema_drift"
    assert WEATHER_CAUSES.label(_krex_envelope(2)) == "schema_drift"
    # 클래스 이름·메시지는 라벨에 들어가지 않는다(label 기수가 닫혀 있다).
    assert WEATHER_CAUSES.label(ValueError("x")) in WEATHER_CAUSES.causes
    assert WEATHER_CAUSES.label(ValueError("x")) == "unknown"


def test_the_label_round_trips_through_the_error_text() -> None:
    exc = ForestSchemaDriftError("drift", missing_fields={"t": ("tm2m",)})
    error = WEATHER_CAUSES.with_prefix(exc, "drift")
    assert error == "[schema_drift] drift"
    assert WEATHER_CAUSES.prefix_of(error) == "schema_drift"
    assert WEATHER_CAUSES.prefix_of("plain message") is None
    assert WEATHER_CAUSES.prefix_of(None) is None
    # 배포 전 옛 서명 행.
    assert WEATHER_CAUSES.prefix_of("[ForestSchemaDriftError:schema_drift] drift") == (
        "schema_drift"
    )
    assert WEATHER_CAUSES.prefix_of("[ForestParseError:envelope] x") == "parse"
    # 원인 정보 없는 옛 서명·어휘 밖 태그는 라벨이 되지 않는다(→ unclassified).
    assert WEATHER_CAUSES.prefix_of("[ValueError] x") is None
    assert WEATHER_CAUSES.prefix_of("[none] x") is None


def test_the_stored_error_keeps_the_1000_character_cap() -> None:
    """``regional_sources._failed_run_error``: 태그 + 가린 메시지를 1000자로 자르고 태그는
    남는다."""
    from kortravelweather_dagster.regional_sources import _failed_run_error

    error = _failed_run_error(ForestParseError("x" * 5000, failure_kind="envelope"))
    assert len(error) == 1000
    assert error.startswith("[parse] ")
    assert WEATHER_CAUSES.prefix_of(error) == "parse"


def test_envelope_classification_follows_the_airkorea_rule() -> None:
    """krex envelope는 ``KrexSchemaDriftError``라 형식 변경, krforest envelope는 해석 실패다."""
    assert is_schema_drift(_krex_envelope(1))
    assert not is_schema_drift(ForestParseError("x", failure_kind="envelope"))
    assert is_schema_drift(ForestSchemaDriftError("x", missing_fields={}))


# --- 상태 gauge ------------------------------------------------------------------------------

_STATUSES = ("success", "failed", "partial", "running", "canceled", "abandoned", "skipped")
_ERRORS = (
    None, "", "legacy text", "[timeout] x", "[parse] x", "[schema_drift] x", "[none] x",
    "[partial] x", "[unclassified] x", "[ForestParseError:envelope] x",
    "[ForestSchemaDriftError:schema_drift] x", "[KrexSchemaDriftError:ENVELOPE_DRIFT] x",
    "[ValueError] x", "[TimeoutError] x", "[CredentialError:credential_missing] x",
    "[Weird.Name:odd-kind] x", "[" + "A" * 81 + "] x",
)


def test_state_values_and_state_labels_match_the_old_gauge() -> None:
    """값(0/1)과 상태 라벨은 그대로다. 원인 라벨만 어휘가 바뀐다(옛 서명은 새 라벨로 읽힌다)."""
    rng = random.Random(391)
    cases = [(status, error) for status in _STATUSES for error in _ERRORS]
    cases += [(rng.choice(_STATUSES), rng.choice(_ERRORS)) for _ in range(500)]
    for status, error in cases:
        old_cause, old_value = old_failing(status, error)
        new_cause, new_value = new_failing(status, error)
        assert new_value == old_value, (status, error)
        if status not in {"failed", "partial"}:
            assert new_cause == old_cause == "none", (status, error)
        elif status == "partial":
            assert new_cause == old_cause == "partial", (status, error)
        elif old_signature_of(error) is None:
            assert new_cause == old_cause == "unclassified", (status, error)
        else:
            # 옛 서명이 있던 failed 행: 새 원인 라벨이거나, 원인 정보가 없는 옛 서명이면
            # unclassified(``[ValueError]``·``[CredentialError:credential_missing]`` 등, 그리고 옛
            # 코드가 상태 라벨과 헷갈리게 내던 ``[none]``·``[partial]`` 태그).
            assert new_cause in WEATHER_CAUSES.causes | {"unclassified"}, (status, error)
        # 형식 변경 경보의 둘째 갈래는 배포 전 옛 행에서도 같은 실패에서 울린다(새 형식
        # ``[schema_drift]`` 태그는 옛 코드가 만들지 않으므로 비교 대상이 아니다).
        if WEATHER_CAUSES_BASE.prefix_of(error) is None:
            assert ("SchemaDriftError" in old_cause) == (new_cause == "schema_drift"), (
                status, error,
            )
        assert new_cause in WEATHER_CAUSES.vocabulary


def test_the_state_gauge_holds_one_series_per_dataset_and_cause() -> None:
    exposition = sync_failing_exposition([
        ("python-krforest-api", "krforest_mountain_weather", "failed", "[parse] totalCount=40"),
        # 배포 전 옛 서명 행은 같은 series로 합쳐진다.
        ("python-krforest-api", "krforest_mountain_weather", "failed",
         "[ForestParseError:envelope] totalCount=41"),
        ("python-krex-api", "krex_restarea_weather", "success", None),
        ("python-kma-api", "kma_ultra_short_nowcast", "partial", "x"),
        ("python-airkorea-api", "airkorea_realtime_measurement", "failed", "legacy text"),
    ]).decode()
    assert exposition.count('dataset="krforest_mountain_weather"') == 1
    assert (
        'ktw_sync_failing{cause="parse",dataset="krforest_mountain_weather",'
        'provider="python-krforest-api"} 1.0' in exposition
    )
    assert (
        'ktw_sync_failing{cause="none",dataset="krex_restarea_weather",'
        'provider="python-krex-api"} 0.0' in exposition
    )
    assert 'cause="partial"' in exposition
    assert 'cause="unclassified"' in exposition
    assert "ktw_sync_state_pairs 5.0" in exposition
    assert "failure cause label" in exposition
