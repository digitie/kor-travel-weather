"""Provider-independent weather adapter contract.

외부 API client는 이 모듈의 얇은 동기 transport 경계만 사용한다. 응답을
``WeatherValue``로 바꾸는 일과 source lineage 생성은 모든 provider에서 같은
규칙을 사용하므로, KMA와 유료/무키 provider를 같은 Dagster 경계에 넣을 수 있다.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
from collections.abc import Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass

# ``time`` the module is already imported above; alias the class so the two
# never collide.
from datetime import UTC, date, datetime, tzinfo
from datetime import time as time_of_day
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from typing import Any, Protocol

from kortravelcommon.backoff import exponential_delay
from kortravelcommon.backoff import retry_after_seconds as parse_retry_after

from kortravelweather.models import ForecastStyle, TimelineBucket, WeatherValue, kst_now

logger = logging.getLogger(__name__)


class ProviderError(RuntimeError):
    """분류 가능한 provider 호출 오류."""

    def __init__(
        self,
        message: str,
        *,
        code: str,
        retryable: bool = False,
        status_code: int | None = None,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable
        self.status_code = status_code
        #: 429 응답의 ``Retry-After``(초). 없거나 읽지 못하면 None.
        self.retry_after_seconds = retry_after_seconds


#: 429의 ``Retry-After``가 이 값(초) 이하일 때만 같은 호출 안에서 한 번 기다렸다 다시 묻는다.
#: 더 길거나 값이 없으면 기다리지 않는다 — sweep을 끝내고 다음 주기(3시간 뒤)에 맡긴다.
#: 예전에는 ``Retry-After``를 무시하고 0.5·1·2초 뒤 같은 요청을 세 번 더 보냈다(감사 §2.5 P1 #12).
RATE_LIMIT_RETRY_AFTER_MAX_SECONDS = 30.0


def retry_after_seconds(
    response: ProviderResponseLike, *, now: datetime | None = None
) -> float | None:
    """``Retry-After``(delta-seconds 또는 HTTP-date)를 초로 읽는다. 읽을 수 없으면 None."""
    headers = getattr(response, "headers", None) or {}
    raw = None
    with suppress(AttributeError):
        raw = headers.get("retry-after") or headers.get("Retry-After")
    if raw is None:
        return None
    text = str(raw).strip()
    if text.isdigit() and (not text.isascii() or len(text) > 9):
        return float(int(text))
    return parse_retry_after(text, now=now or datetime.now(UTC), assume_utc=True)


class CredentialError(ProviderError):
    def __init__(self, provider: str) -> None:
        super().__init__(f"{provider} credential이 설정되지 않았습니다.", code="credential_missing")


#: 형식 변경 예외 메시지에 싣는 "처음 보는 키"의 최대 개수.
SCHEMA_DRIFT_UNKNOWN_KEYS_MAX = 12
SCHEMA_DRIFT_MODE_ENV = "KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE"
SCHEMA_DRIFT_MODES = ("raise", "warn")


class ProviderSchemaDriftError(ProviderError):
    """응답 형식이 바뀌었다 — 선언한 필드가 응답의 모든 행에서 키째 사라졌다.

    값이 비어 있는 것(``""``·null)은 정상이다. 키 자체가 한 행에도 없을 때만 낸다.
    메시지와 속성에는 필드·키 이름만 싣고 값은 싣지 않는다(개인정보·credential 노출 방지).
    한 위치의 문제가 아니라 provider 전체의 문제라 ``code="schema_drift"``는
    위치 격리 대상이 아니다 — 그 dataset의 sweep을 멈추고 run을 failed로 닫는다.
    """

    def __init__(
        self,
        *,
        provider: str,
        dataset_key: str,
        endpoint: str,
        missing_fields: Mapping[str, tuple[str, ...]],
        unknown_keys: tuple[str, ...] = (),
        rows: int = 0,
    ) -> None:
        self.provider = provider
        self.dataset_key = dataset_key
        self.endpoint = endpoint
        self.missing_fields = dict(missing_fields)
        self.unknown_keys = unknown_keys
        self.rows = rows
        missing = ", ".join(
            f"{name}({'|'.join(aliases)})" for name, aliases in self.missing_fields.items()
        )
        unknown = ", ".join(unknown_keys) if unknown_keys else "없음"
        super().__init__(
            f"{provider}/{dataset_key} 응답 형식이 바뀌었습니다(schema drift): "
            f"{rows}행 모두에 없는 필드 {missing}; 처음 보는 키 {unknown}; endpoint={endpoint}",
            code="schema_drift",
        )


def is_schema_drift(exc: BaseException) -> bool:
    """이 저장소 또는 provider 라이브러리(``*SchemaDriftError``)의 형식 변경 예외인가.

    라이브러리마다 이름이 다르고(``KrexSchemaDriftError`` 등) 서로 의존하지 않으므로 클래스
    이름 접미사로 판정한다. 형식 변경은 한 위치·격자의 일시 오류가 아니라 provider 전체의
    결정적 실패라, 호출부는 격리·재시도 대신 그 run을 failed로 닫는다.
    """
    if isinstance(exc, ProviderSchemaDriftError):
        return True
    return any(cls.__name__.endswith("SchemaDriftError") for cls in type(exc).__mro__)


def has_path(mapping: Any, path: str) -> bool:
    """``path``(점 구분, 숫자는 list index) 끝의 키가 있는가. 값이 None이어도 있음이다."""
    if isinstance(mapping, Mapping) and path in mapping:
        return True
    current: Any = mapping
    for part in path.split("."):
        if isinstance(current, Mapping):
            if part not in current:
                return False
            current = current[part]
        elif isinstance(current, list) and part.isdigit():
            index = int(part)
            if index >= len(current):
                return False
            current = current[index]
        else:
            return False
    return True


def _endpoint_without_query(endpoint: str) -> str:
    return redact_secrets(endpoint.split("?", 1)[0])


def check_schema_drift(
    rows: Sequence[Any],
    fields: Mapping[str, Sequence[str]],
    *,
    provider: str,
    dataset_key: str,
    endpoint: str,
    optional: Iterable[str] = (),
    mode: str | None = None,
) -> None:
    """응답 한 개(페이지)의 행들에서 선언 필드가 모두 키째 사라졌으면 형식 변경으로 낸다.

    ``fields``는 "필드 이름 → 원천 키 alias 목록"이다. alias는 점으로 중첩 경로를 쓴다.
    행이 없으면 검사하지 않는다(빈 응답은 각 경로의 기존 규칙이 다룬다). 일부 행에만 없는
    필드는 희소 필드라 정상이다. ``optional``은 원천 문서상 통째로 없을 수 있는 필드다.
    알려진 alias 밖의 새 키는 실패 사유가 아니고, 실패할 때 메시지에만 싣는다.
    """
    mappings = [row for row in rows if isinstance(row, Mapping)]
    if not mappings:
        return
    skip = set(optional)
    missing = {
        name: tuple(aliases)
        for name, aliases in fields.items()
        if name not in skip
        and not any(has_path(row, alias) for row in mappings for alias in aliases)
    }
    if not missing:
        return
    known = {alias.split(".", 1)[0] for aliases in fields.values() for alias in aliases}
    known.update(alias for aliases in fields.values() for alias in aliases)
    seen = sorted({str(key) for row in mappings for key in row} - known)
    report_schema_drift(
        ProviderSchemaDriftError(
            provider=provider,
            dataset_key=dataset_key,
            endpoint=_endpoint_without_query(endpoint),
            missing_fields=missing,
            unknown_keys=tuple(seen[:SCHEMA_DRIFT_UNKNOWN_KEYS_MAX]),
            rows=len(mappings),
        ),
        provider=provider,
        dataset_key=dataset_key,
        mode=mode,
    )


def schema_drift_mode() -> str:
    """``KOR_TRAVEL_WEATHER_SCHEMA_DRIFT_MODE``(``raise``|``warn``, 기본 ``raise``).

    비상 끄개다: ``warn``이면 형식 변경을 실패시키지 않고 경고 로그와
    ``ktw_provider_schema_drift_total``만 남긴 채 게시한다(값이 None으로 빠진 채일 수 있다).
    ``WeatherSettings.schema_drift_mode``가 같은 변수를 검증하고 라이브러리 client에도 넘긴다.
    """
    value = os.environ.get(SCHEMA_DRIFT_MODE_ENV, "raise").strip().lower()
    return value if value in SCHEMA_DRIFT_MODES else "raise"


def report_schema_drift(
    exc: ProviderError,
    *,
    provider: str,
    dataset_key: str,
    mode: str | None = None,
) -> None:
    """형식 변경 하나를 세고, 모드에 따라 raise하거나 경고만 남긴다."""
    from kortravelweather.metrics import observe_schema_drift

    observe_schema_drift(provider, dataset_key)
    if (mode or schema_drift_mode()) == "warn":
        logger.warning(
            "provider_schema_drift_ignored provider=%s dataset=%s detail=%s",
            provider, dataset_key, exc,
        )
        return
    raise exc


class ProviderResponseLike(Protocol):
    status_code: int
    headers: Mapping[str, str]
    text: str

    def json(self) -> Any: ...


class HttpTransport(Protocol):
    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        max_bytes: int | None = None,
    ) -> ProviderResponseLike: ...


class WeatherProvider(Protocol):
    provider_key: str

    def fetch(
        self,
        location: ProviderLocation,
        *,
        dataset_key: str | None = None,
        at: datetime | None = None,
    ) -> ProviderResponse: ...


@dataclass(frozen=True, slots=True)
class ProviderLocation:
    location_id: str
    latitude: float
    longitude: float
    metadata: Mapping[str, Any] | None = None

    @property
    def provider_metadata(self) -> Mapping[str, Any]:
        return self.metadata or {}


@dataclass(frozen=True, slots=True)
class ProviderResponse:
    provider: str
    dataset_key: str
    source_record: dict[str, Any]
    values: list[WeatherValue]
    requests_fetched: int = 1
    response_rows: int = 1


_SECRET_KEYS = {
    "key",
    "apikey",
    "api_key",
    "access_key",
    "accesskey",
    "service_key",
    "servicekey",
    "auth_key",
    "authkey",
    "token",
    "access_token",
    "authorization",
    "password",
    "secret",
    "client_secret",
    "appkey",
    "app_key",
    "api_token",
    "appid",
}


def _normalized_key(key: Any) -> str:
    text = str(key)
    # 흔한 JSON 소문자 키는 이미 같은 결과다. 캐시나 payload 공유는 추가하지 않는다.
    if type(text) is str and text.isascii() and text.islower() and "-" not in text:
        return text
    return re.sub(r"(?<!^)(?=[A-Z])", "_", text).lower().replace("-", "_")


_SECRET_TEXT = re.compile(
    r"(?i)(api[_-]?key|access[_-]?key|service[_-]?key|auth[_-]?key|access[_-]?token|token|password|secret|key)(=|:)([^&\s,;]+)"
)
_SECRET_HINT = re.compile(r"key|token|password|secret")


def redact_secrets(value: Any) -> Any:
    """중첩 payload/request에서 credential과 URL query secret을 제거한다."""
    if isinstance(value, Mapping):
        return {
            key: "[REDACTED]" if _normalized_key(key) in _SECRET_KEYS else redact_secrets(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_secrets(item) for item in value]
    if isinstance(value, str):
        # 정규식이 고칠 수 있는 문자열만 정규식에 넘긴다(외부 예보 값마다 payload 문자열을
        # 전부 훑었다). 모든 대안이 key·token·password·secret 중 하나를 품고 ``=``/``:``가
        # 뒤따른다. ``casefold``는 ``(?i)``의 대소문자 동치(ſ→s, K→k 등)를 포함하는 상위
        # 집합이라 걸러도 결과가 같다.
        if ("=" not in value and ":" not in value) or not _SECRET_HINT.search(value.casefold()):
            return value
        return _SECRET_TEXT.sub(r"\1\2[REDACTED]", value)
    return value


#: ISO 날짜 뒤의 24시. Python 3.14의 ``fromisoformat``은 다음 날 0시로 읽지만 여기서는
#: 잘못된 값으로 본다.
_ISO_HOUR_24 = re.compile(r"^.{8,10}\D24")


def parse_datetime(value: Any, *, tz: tzinfo = UTC) -> datetime:
    """ISO-8601, epoch seconds, RFC 2822, provider local date를 aware UTC로 변환."""
    if isinstance(value, datetime):
        current = value if value.tzinfo else value.replace(tzinfo=tz)
        return current.astimezone(UTC)
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, tz=UTC)
    text = str(value).strip()
    if not text:
        raise ValueError("provider datetime이 비어 있습니다.")
    if text.isdigit() and len(text) >= 9:
        return datetime.fromtimestamp(float(text), tz=UTC)
    if _ISO_HOUR_24.match(text):
        raise ValueError(f"provider datetime 형식 오류: {text!r}")
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        try:
            parsed = parsedate_to_datetime(text)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"provider datetime 형식 오류: {text!r}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=tz)
    return parsed.astimezone(UTC)


def decimal_value(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        result = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    return result if result.is_finite() else None


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":"))


#: ``WeatherLocation.location_id`` accepts this and nothing else.
_LOCATION_ID_BODY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$")


def safe_location_suffix(code: str | None, *, discriminator: str) -> str:
    """Turn a provider's station id into something a location_id may contain.

    A station "code" is only a code until it is not.  KHOA's beach index returns
    the Korean beach name in the id field even though its published catalog uses
    ``BCH###``, and that reached production as a validation error on the first
    live run.  So a code is used when it is actually usable and otherwise
    replaced by a slug plus a digest of the fields that distinguish the station
    -- names alone collide, and a bare digest is unreadable.
    """
    candidate = (code or "").strip()
    if candidate and _LOCATION_ID_BODY.match(candidate):
        return candidate
    slug = re.sub(r"[^0-9A-Za-z]+", "-", candidate.lower()).strip("-")
    digest = hashlib.sha256(discriminator.encode("utf-8")).hexdigest()[:12]
    return f"{slug}-{digest}" if slug else digest


def jsonable(value: Any) -> Any:
    """Coerce a provider row into values a JSON column can actually hold.

    Library models hand back ``datetime`` and ``Decimal`` inside ``raw``.  The
    lineage digest tolerates them -- ``_canonical_json`` falls back to ``str``
    -- but the payload column does not, and finding that out at publish time is
    one statement into a run that has already fetched everything.
    """
    if isinstance(value, Mapping):
        return {str(key): jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(item) for item in value]
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date, time_of_day)):
        return value.isoformat()
    return str(value)


def source_record_key(
    provider: str, dataset_key: str, location_id: str, payload: Mapping[str, Any]
) -> str:
    return _source_record_key_from_redacted_payload(
        provider, dataset_key, location_id, redact_secrets(payload)
    )


def _source_record_key_from_redacted_payload(
    provider: str, dataset_key: str, location_id: str, payload: Mapping[str, Any]
) -> str:
    """내부에서 이미 정제한 payload만 기존 canonical identity로 계산한다."""
    canonical = _canonical_json([provider, dataset_key, location_id, payload])
    return "sr_" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:48]


def make_source_record(
    *,
    provider: str,
    dataset_key: str,
    location_id: str,
    payload: Mapping[str, Any],
    endpoint: str,
    request_params: Mapping[str, Any] | None = None,
    status_code: int | None = None,
    fetched_at: datetime | None = None,
) -> dict[str, Any]:
    safe_payload = redact_secrets(dict(payload))
    # Endpoint URLs are part of the persisted lineage.  Apply the same
    # recursive/query-string redaction used for request params so a custom
    # endpoint such as ``...?api_key=...`` can never leak a credential.
    safe_metadata: dict[str, Any] = {"endpoint": redact_secrets(endpoint)}
    if request_params:
        safe_metadata["request_params"] = redact_secrets(dict(request_params))
    if status_code is not None:
        safe_metadata["status"] = status_code
    full_payload = {"rows": [safe_payload], "response_metadata": safe_metadata}
    # payload/endpoint/request_params는 위에서 이미 정제했다. 공개 raw 경계는 유지한다.
    # status_code의 비정수 기존 입력은 종전의 추가 redaction/hash 동작을 보존한다.
    key_function = (
        _source_record_key_from_redacted_payload
        if status_code is None or isinstance(status_code, int)
        else source_record_key
    )
    return {
        "source_record_key": key_function(provider, dataset_key, location_id, full_payload),
        "provider": provider,
        "dataset_key": dataset_key,
        "source_entity_type": "weather_response",
        "source_entity_id": location_id,
        "payload": full_payload,
        "fetched_at": fetched_at or kst_now(),
    }


def make_value(
    *,
    provider: str,
    dataset_key: str,
    location_id: str,
    metric_key: str,
    value: Any,
    unit: str | None,
    target_at: datetime,
    source_metric_key: str | None = None,
    source_metric_name: str | None = None,
    metric_name: str | None = None,
    forecast_style: ForecastStyle = ForecastStyle.OBSERVED,
    timeline_bucket: TimelineBucket | None = None,
    source_record_key: str | None = None,
    raw: Mapping[str, Any] | None = None,
    issued_at: datetime | None = None,
    valid_until: datetime | None = None,
) -> WeatherValue:
    number = decimal_value(value)
    canonical_unit = unit
    if number is not None and unit == "km/h":
        number = number / Decimal("3.6")
        canonical_unit = "m/s"
    text = None if number is not None else (None if value is None else str(value))
    return WeatherValue(
        location_id=location_id,
        provider=provider,
        dataset_key=dataset_key,
        weather_domain="weather",
        forecast_style=forecast_style,
        timeline_bucket=timeline_bucket,
        metric_key=metric_key,
        metric_name=metric_name or metric_key,
        source_metric_key=source_metric_key or metric_key,
        source_metric_name=source_metric_name,
        value_number=number,
        value_text=text,
        unit=canonical_unit,
        issued_at=issued_at,
        valid_at=target_at,
        target_at=target_at,
        known_at=kst_now(),
        normalization_version=f"{provider}-v1",
        payload=redact_secrets(dict(raw or {})),
        source_record_key=source_record_key,
    )


def request_json(
    transport: HttpTransport,
    method: str,
    url: str,
    *,
    params: Mapping[str, Any] | None = None,
    headers: Mapping[str, str] | None = None,
    timeout: float = 15.0,
    retries: int = 1,
    max_bytes: int | None = None,
) -> tuple[Any, ProviderResponseLike, dict[str, Any]]:
    """HTTP 호출을 provider 공통 retry/error 분류로 감싼다."""
    if max_bytes is not None and max_bytes <= 0:
        raise ValueError("provider max_bytes는 양수여야 합니다.")
    clean_params = redact_secrets(dict(params or {}))
    attempts = retries + 1
    last_error: Exception | None = None
    response: ProviderResponseLike | None = None
    rate_limit_waited = False
    for attempt in range(attempts):
        try:
            response = transport.request(
                method,
                url,
                params=params,
                headers=headers,
                timeout=timeout,
                max_bytes=max_bytes,
            )
            status_code = response.status_code
            if status_code == 401 or status_code == 403:
                raise ProviderError(
                    "provider credential이 거부되었습니다.", code="auth", status_code=status_code
                )
            if status_code == 429:
                # 한도에 걸린 요청을 곧바로 다시 보내면 한도만 더 쓴다. provider가 짧은
                # Retry-After를 주면 그만큼 한 번만 기다리고, 아니면 다음 주기로 넘긴다.
                wait = retry_after_seconds(response)
                if (
                    not rate_limit_waited
                    and attempt + 1 < attempts
                    and wait is not None
                    and wait <= RATE_LIMIT_RETRY_AFTER_MAX_SECONDS
                ):
                    rate_limit_waited = True
                    time.sleep(wait)
                    continue
                raise ProviderError(
                    "provider rate limit입니다.",
                    code="rate_limit",
                    retryable=True,
                    status_code=status_code,
                    retry_after_seconds=wait,
                )
            if status_code >= 500:
                if attempt + 1 < attempts:
                    time.sleep(exponential_delay(0.5, attempt, cap=5.0))
                    continue
                raise ProviderError(
                    "provider server 오류입니다.",
                    code="server",
                    retryable=True,
                    status_code=status_code,
                )
            if status_code >= 400:
                raise ProviderError(
                    "provider client 오류입니다.", code="client", status_code=status_code
                )
            if max_bytes is not None:
                _enforce_response_size(response, max_bytes)
            try:
                payload = response.json()
            except Exception as exc:
                raise ProviderError(
                    "provider JSON 응답을 읽을 수 없습니다.", code="schema", status_code=status_code
                ) from exc
            if not isinstance(payload, (dict, list)):
                raise ProviderError(
                    "provider 응답 형식이 object/array가 아닙니다.",
                    code="schema",
                    status_code=status_code,
                )
            return (
                payload,
                response,
                {"endpoint": url, "request_params": clean_params, "status": status_code},
            )
        except ProviderError:
            raise
        except (TimeoutError, OSError) as exc:
            last_error = exc
            if attempt + 1 < attempts:
                time.sleep(exponential_delay(0.5, attempt, cap=5.0))
                continue
            raise ProviderError(
                "provider 네트워크/timeout 오류입니다.", code="network", retryable=True
            ) from exc
        except Exception as exc:
            # httpx.RequestError(ConnectError/ReadError/RemoteProtocolError 포함)는
            # transient transport failure다. import를 이 경계 안에서 수행해
            # fixture transport와 optional dependency도 계속 지원한다.
            last_error = exc
            name = type(exc).__name__.lower()
            retryable_transport = (
                "timeout" in name
                or "network" in name
                or "request" in name
                or "connect" in name
                or "readerror" in name
                or "writeerror" in name
                or "protocol" in name
            )
            try:
                import httpx

                retryable_transport = retryable_transport or isinstance(exc, httpx.RequestError)
            except ImportError:
                pass
            if retryable_transport and attempt + 1 < attempts:
                time.sleep(exponential_delay(0.5, attempt, cap=5.0))
                continue
            if retryable_transport:
                raise ProviderError(
                    "provider 네트워크/timeout 오류입니다.", code="network", retryable=True
                ) from exc
            raise ProviderError("provider transport 오류입니다.", code="transport") from exc
    raise ProviderError(
        "provider 호출이 실패했습니다.", code="network", retryable=True
    ) from last_error


def _enforce_response_size(response: ProviderResponseLike, max_bytes: int) -> None:
    """JSON 파싱 전에 response body 크기를 제한한다."""
    headers = getattr(response, "headers", {})
    content_length = None
    with suppress(AttributeError):
        content_length = headers.get("content-length") or headers.get("Content-Length")
    if content_length is not None:
        try:
            if int(content_length) > max_bytes:
                raise ProviderError(
                    f"provider response가 크기 상한을 초과했습니다: {content_length} bytes",
                    code="payload_too_large",
                )
        except ValueError:
            # Malformed Content-Length is not a size proof; inspect the
            # buffered body below and let the response continue.
            pass
    try:
        content = getattr(response, "content", None)
    except Exception:
        # Streaming responses intentionally have no buffered ``content`` yet;
        # the bounded httpx transport checks each chunk below.
        content = None
    if isinstance(content, (bytes, bytearray)) and len(content) > max_bytes:
        raise ProviderError(
            f"provider response가 크기 상한을 초과했습니다: {len(content)} bytes",
            code="payload_too_large",
        )
    try:
        text = getattr(response, "text", None)
    except Exception:
        text = None
    if isinstance(text, str) and len(text.encode("utf-8")) > max_bytes:
        raise ProviderError(
            f"provider response가 크기 상한을 초과했습니다: {len(text.encode('utf-8'))} bytes",
            code="payload_too_large",
        )


class _HttpxTransport:
    """httpx transport with a streaming body limit."""

    def __init__(self, target: str) -> None:
        from kortravelweather.ops_calllog import provider_http_client

        self._client = provider_http_client(target, follow_redirects=True)

    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        max_bytes: int | None = None,
    ) -> ProviderResponseLike:
        if max_bytes is None:
            return self._client.request(
                method, url, params=params, headers=headers, timeout=timeout
            )
        import httpx

        with self._client.stream(
            method, url, params=params, headers=headers, timeout=timeout
        ) as response:
            _enforce_response_size(response, max_bytes)
            chunks: list[bytes] = []
            total = 0
            for chunk in response.iter_bytes():
                total += len(chunk)
                if total > max_bytes:
                    raise ProviderError(
                        f"provider response가 크기 상한을 초과했습니다: {total} bytes",
                        code="payload_too_large",
                    )
                chunks.append(chunk)
            response_headers = dict(response.headers)
            for header in ("content-encoding", "transfer-encoding", "content-length"):
                response_headers.pop(header, None)
            response_headers["content-length"] = str(total)
            return httpx.Response(
                response.status_code,
                headers=response_headers,
                content=b"".join(chunks),
                request=response.request,
            )

    def close(self) -> None:
        self._client.close()


def httpx_transport(target: str = "weather-provider") -> HttpTransport:
    return _HttpxTransport(target)
