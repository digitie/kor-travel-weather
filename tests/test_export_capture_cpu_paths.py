"""단기예보 게시 CPU를 줄인 경로가 이전 계산과 같은 값을 내는지(W8).

- capture export point: 검증을 다시 돌리지 않는 ``_export_point_model``이
  ``_value_model``과 같은 dump를 낸다.
"""
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from kortravelweather.models import WeatherValue
from kortravelweather.providers.kma import short_forecast_to_weather_values
from kortravelweather.repository import WeatherRepository, _export_point_model, _NewFactRow

KST = timezone(timedelta(hours=9))
AT = datetime(2026, 12, 12, 2, 0, tzinfo=KST)


def _short_values(location_id="cpu-loc"):
    rows = [
        {"baseDate": "20261212", "baseTime": "0200", "category": category,
         "fcstDate": "20261212", "fcstTime": "0300", "fcstValue": value, "nx": 60, "ny": 127}
        for category, value in (("TMP", "3"), ("PCP", "강수없음"), ("REH", "65"),
                                ("WSD", "2.1"), ("SKY", "3"), ("SNO", "1.2cm"))
    ]
    return short_forecast_to_weather_values(
        rows, location_id=location_id, source_record_key="sr_cpu", known_at=AT,
    )


def _new_row(value: WeatherValue) -> _NewFactRow:
    """``_insert_value_session``이 새 fact에 만드는 행과 같은 모양(UTC로 맞춘 시각)."""
    def utc(at):
        return at.astimezone(UTC) if at is not None else None

    return _NewFactRow(
        value_id="wv_test", location_id=value.location_id, provider=value.provider,
        dataset_key=value.dataset_key, weather_domain=value.weather_domain,
        forecast_style=value.forecast_style.value,
        timeline_bucket=value.timeline_bucket.value if value.timeline_bucket else None,
        metric_key=value.metric_key, metric_name=value.metric_name,
        source_metric_key=value.source_metric_key, source_metric_name=value.source_metric_name,
        value_number=value.value_number, value_text=value.value_text, unit=value.unit,
        severity=value.severity, issued_at=utc(value.issued_at), valid_at=utc(value.valid_at),
        valid_from=utc(value.valid_from), valid_until=utc(value.valid_until),
        observed_at=utc(value.observed_at), target_at=utc(value.target_at),
        known_at=utc(value.known_at), normalization_version=value.normalization_version,
        payload=value.payload, collected_at=utc(value.collected_at),
        source_record_key=value.source_record_key,
    )


def _legacy_point(row):
    return WeatherRepository._value_model(None, row).model_dump(mode="json", exclude={"payload"})


@pytest.mark.parametrize("index", range(6))
def test_export_point_of_new_row_matches_validated_model_dump(index):
    row = _new_row(_short_values()[index])
    assert _export_point_model(row).model_dump(mode="json", exclude={"payload"}) == (
        _legacy_point(row)
    )


@pytest.mark.parametrize("number", [
    Decimal("3.0000"), Decimal("0E-4"), Decimal("-12.3400"), Decimal("1.23445"), None,
])
@pytest.mark.parametrize("bucket", [None, "short", "mid"])
def test_export_point_of_stored_row_matches_validated_model_dump(number, bucket):
    """DB가 돌려준 행: NUMERIC(14,4) Decimal, 세션 시간대(KST) 시각, 문자열 enum."""
    stored = SimpleNamespace(
        location_id="cpu-loc", provider="python-kma-api", dataset_key="kma_short_forecast",
        weather_domain="kma_short_forecast", forecast_style="short", timeline_bucket=bucket,
        metric_key="TMP", metric_name="기온", source_metric_key="TMP", source_metric_name=None,
        value_number=number, value_text="눈" if number is None else None, unit="C",
        severity=None, issued_at=AT, valid_at=AT + timedelta(hours=1), valid_from=None,
        valid_until=None, observed_at=None, target_at=AT + timedelta(hours=1),
        known_at=datetime(2026, 12, 12, 2, 10, 5, 123456, tzinfo=KST),
        normalization_version="kma-v1", payload={"category": "TMP"},
        collected_at=datetime(2026, 12, 12, 2, 10, 5, 123456, tzinfo=KST),
        source_record_key="sr_cpu",
    )
    assert _export_point_model(stored).model_dump(mode="json", exclude={"payload"}) == (
        _legacy_point(stored)
    )



TRICKY = [
    "", "plain", "기온 ℃", 'quote " back \\ slash', "ctrl \n\t\x00\x1f", "emoji 🌧",
    "\u2028\u2029",
]


@pytest.mark.parametrize("value", [
    {f"k{i}": text for i, text in enumerate(TRICKY)} | {"none": None, "가": "나"},
    {"b": "2", "a": "1", "A": None},
    list(TRICKY) + [None],
    tuple(TRICKY),
    [],
    {},
])
def test_flat_digest_text_is_the_json_encoder_output(value):
    import json

    from kortravelweather import export_heads

    assert export_heads._flat_json_text(value) == json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
        default=str,
    )


@pytest.mark.parametrize("value", [
    {"n": 1}, {"f": 1.5}, {"b": True}, {"nested": {"a": "b"}}, {1: "x"}, ["x", 2], "text", 3,
])
def test_flat_digest_text_declines_other_shapes(value):
    from kortravelweather import export_heads

    assert export_heads._flat_json_text(value) is None


@pytest.mark.parametrize("location_id", ["cpu-loc", 'q"uote\\loc', "위치\n탭\t", "emoji🌧"])
@pytest.mark.parametrize("revision", [None, "sr_cpu", "키\u2028"])
def test_identity_key_bytes_match_the_json_encoder(location_id, revision):
    import hashlib
    import json

    value = _short_values(location_id)[0]
    target = value.target_at.astimezone(UTC).isoformat()
    legacy = json.dumps(
        [value.location_id, value.provider, value.dataset_key, value.weather_domain,
         value.forecast_style.value, value.metric_key, target, revision],
        ensure_ascii=False, separators=(",", ":"),
    )
    expected = "wv_" + hashlib.sha256(legacy.encode("utf-8")).hexdigest()[:32]
    if revision is None:
        value = value.model_copy(update={"source_record_key": None})
    assert value.identity_key(revision) == expected


_LEGACY_SECRET = (
    r"(?i)(api[_-]?key|access[_-]?key|service[_-]?key|auth[_-]?key|access[_-]?token|token|password"
    r"|secret|key)(=|:)([^&\s,;]+)"
)


@pytest.mark.parametrize("text", [
    "", "2026-12-12 03:00:00", "clear sky", "https://x.test/a?appid=1&apiKey=SEKRET&q=1",
    "token:abc def", "PASSWORD=hunter2;x", "ſecret=long-s", "Key=kelvin", "apı_key=dotless",
    "Bearer abc", "key", "monkey=banana", "nokey here", "access-token: t1, other",
])
def test_redact_prefilter_keeps_the_regex_result(text):
    import re

    from kortravelweather.providers.base import redact_secrets

    assert redact_secrets(text) == re.sub(_LEGACY_SECRET, r"\1\2[REDACTED]", text)
    assert redact_secrets({"nested": [text], "appid": text}) == {
        "nested": [re.sub(_LEGACY_SECRET, r"\1\2[REDACTED]", text)], "appid": "[REDACTED]",
    }


def test_semantic_utc_text_keeps_dst_fold_apart():
    """같은 tzinfo의 fold=0/1은 ``==``·hash가 같지만 다른 순간이다(기억 key에 offset을 둔다)."""
    from zoneinfo import ZoneInfo

    from kortravelweather import export_heads

    zone = ZoneInfo("America/New_York")
    first = datetime(2026, 11, 1, 1, 30, tzinfo=zone)  # fold=0: EDT(-4)
    second = first.replace(fold=1)  # EST(-5)
    assert first == second and hash(first) == hash(second)
    texts = [export_heads._utc_isoformat_instant(at) for at in (first, second, first, second)]
    assert texts == [
        "2026-11-01T05:30:00+00:00", "2026-11-01T06:30:00+00:00",
        "2026-11-01T05:30:00+00:00", "2026-11-01T06:30:00+00:00",
    ]
    value = _short_values()[0]
    early = value.model_copy(update={"target_at": first, "valid_at": first})
    late = value.model_copy(update={"target_at": second, "valid_at": second})
    for item in (early, late):
        legacy = export_heads.semantic_point_digest(item.model_dump(mode="json"))
        assert export_heads._semantic_model_point_digest(item) == legacy
    assert export_heads._semantic_model_point_digest(early) != (
        export_heads._semantic_model_point_digest(late)
    )


def test_fact_copy_row_keeps_none_payload_as_json_null():
    from kortravelweather.repository import _FACT_COPY_COLUMNS, _fact_copy_row

    row = dict.fromkeys(_FACT_COPY_COLUMNS)
    row.update(known_at=AT, collected_at=AT)
    copied = dict(zip(_FACT_COPY_COLUMNS, _fact_copy_row(row, _FACT_COPY_COLUMNS), strict=True))
    assert copied["payload"] is not None and copied["payload"].obj is None
    assert _fact_copy_row({**row, "known_at": datetime(2026, 12, 12)}, _FACT_COPY_COLUMNS) is None
