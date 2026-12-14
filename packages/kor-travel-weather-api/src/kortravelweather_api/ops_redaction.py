"""운영 기록에 공용 가림을 적용하기 전에 Weather 자격 증명과 DB 진단을 제거한다."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import quote, quote_plus, unquote, urlsplit

from kortravelcommon.ops.redaction import is_observation_id, redact_observation, redact_text
from pydantic import SecretStr
from sqlalchemy.engine import make_url

from kortravelweather.settings import WeatherSettings

SQL_DIAGNOSTIC = re.compile(
    r"sqlalchemy\.|psycopg\.errors|\[(?:SQL|parameters):|^\s*(?:DETAIL|HINT|CONTEXT|STATEMENT|QUERY):",
    re.IGNORECASE | re.MULTILINE,
)
_HTTP_URL = re.compile(r"""https?://[^\s"'<>]+""", re.IGNORECASE)


def _strip_url_credentials(match: re.Match[str]) -> str:
    scheme, _, rest = match[0].partition("://")
    authority, slash, path = rest.partition("?")[0].partition("#")[0].partition("/")
    return f"{scheme}://{authority.rsplit('@', 1)[-1]}{slash}{path}"


def _secret_forms(settings: WeatherSettings) -> set[str]:
    # 별칭과 무관하게 실제 인증·공급자 설정 전체를 포함한다.
    values = {
        field.get_secret_value() for field in vars(settings).values()
        if isinstance(field, SecretStr)
    }
    database = make_url(settings.database_url)
    if database.password:
        values.add(database.password)
    values.update(database.normalized_query.get("password", ()))
    if settings.valkey_url:
        try:
            password = urlsplit(settings.valkey_url.get_secret_value()).password
        except ValueError:
            password = None
        if password:
            values.add(unquote(password))
    return {
        form
        for raw in values
        for secret in (raw, raw.strip()) if secret
        for form in (secret, quote(secret, safe=""), quote_plus(secret))
    }


class WeatherRedaction:
    def __init__(self, settings: WeatherSettings | None = None) -> None:
        forms = _secret_forms(settings) if settings else set()
        self._long = tuple(value for value in forms if len(value) >= 8)
        short = "|".join(
            re.escape(value) for value in sorted(forms, key=len, reverse=True) if len(value) < 8
        )
        self._short = (
            re.compile(rf"(?<![A-Za-z0-9])(?:{short})(?![A-Za-z0-9])") if short else None
        )

    def protect(self, value: str, *, field: str = "") -> str:
        if SQL_DIAGNOSTIC.search(value):
            return "Database statement failed"
        if any(secret in value for secret in self._long):
            return "[REDACTED]"
        if is_observation_id(field, value):
            return value
        value = _HTTP_URL.sub(_strip_url_credentials, value)
        # Bearer 등 인증 구문을 먼저 보호해야 치환으로 원래의 자격 증명이 남지 않는다.
        if self._short and self._short.search(value):
            return self._short.sub("[REDACTED]", redact_text(value))
        return value

    def detail(self, value: Any, *, field: str = "") -> Any:
        if isinstance(value, str):
            return self.protect(value, field=field)
        if isinstance(value, Mapping):
            return {
                key: self.detail(item) for key, item in value.items()
                if isinstance(key, str) and self.protect(key) == key
            }
        if isinstance(value, (list, tuple)):
            return [self.detail(item) for item in value]
        return value

    def message(self, value: str, limit: int) -> str:
        return first_line(redact_text(self.protect(value)), limit)

    def observation(self, row: Mapping[str, Any]) -> dict[str, Any]:
        # 예외는 신뢰한 최상위 열에만 적용한다. 잘라낸 문자열이 ID로 인정되면 안 된다.
        guarded = {
            key: value if key in {"source", "level", "app", "at"} else self.detail(value, field=key)
            for key, value in row.items()
        }
        safe = redact_observation(guarded)
        return {
            key: first_line(value, 4096) if isinstance(value, str) else value
            for key, value in safe.items()
        }


def first_line(value: str, limit: int) -> str:
    lines = value.splitlines()
    return lines[0][:limit] if lines else ""
