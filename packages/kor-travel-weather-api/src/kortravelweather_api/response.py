"""Small response/error helpers shared by API routers."""

from __future__ import annotations

from collections.abc import Mapping
from time import perf_counter
from typing import Any
from uuid import uuid4

from fastapi import Request
from pydantic import BaseModel, ConfigDict, Field

from kortravelweather.alert_projection import AlertContext
from kortravelweather.models import kst_now


class PageMeta(BaseModel):
    model_config = ConfigDict(extra="forbid")

    limit: int
    offset: int = 0
    returned: int
    total: int | None = None


class BundleMeta(BaseModel):
    """Per-location row caps a multi-location bundle actually applied.

    A whole-response row budget is shared across the returned locations, so a
    wide request returns fewer rows per location than a narrow one.  Publish
    the effective caps instead of truncating silently: a client that needs the
    full depth for one location can follow up on the per-location endpoints.
    """

    model_config = ConfigDict(extra="forbid")

    latest_per_location: int
    forecast_per_location: int


class Meta(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str
    generated_at: str
    duration_ms: int
    page: PageMeta | None = None
    bundle: BundleMeta | None = None
    alert_scope_unverified: bool = False
    alert_context: AlertContext | None = Field(default=None, exclude_if=lambda v: v is None)


class Envelope[ResponseData](BaseModel):
    """Typed public envelope shared by generated API clients."""

    model_config = ConfigDict(extra="forbid")

    data: ResponseData
    meta: Meta


def request_id(request: Request) -> str:
    value = getattr(request.state, "request_id", None)
    if isinstance(value, str) and value:
        return value
    value = str(uuid4())
    request.state.request_id = value
    return value


def make_meta(
    request: Request,
    started_at: float,
    *,
    limit: int | None = None,
    offset: int = 0,
    returned: int | None = None,
    total: int | None = None,
    bundle: BundleMeta | None = None,
) -> Meta:
    return Meta(
        request_id=request_id(request),
        generated_at=kst_now().isoformat(),
        duration_ms=max(0, int((perf_counter() - started_at) * 1000)),
        page=(
            PageMeta(limit=limit, offset=offset, returned=returned or 0, total=total)
            if limit is not None
            else None
        ),
        bundle=bundle,
    )


def envelope(
    request: Request,
    started_at: float,
    data: Any,
    *,
    bundle: BundleMeta | None = None,
    **page: int,
) -> dict[str, Any]:
    return {
        "data": data,
        "meta": make_meta(request, started_at, bundle=bundle, **page).model_dump(mode="json"),
    }


class ProblemError(BaseModel):
    """검증 오류 하나. ``field``와 ``message``를 쓴다. 나머지 셋은 옛 호출자를 위해 남긴다."""

    model_config = ConfigDict(extra="forbid")

    field: str = Field(description="틀린 값의 자리. 예: ``body.lat``")
    message: str
    loc: list[str]
    msg: str
    type: str

    @classmethod
    def from_validation(cls, error: Mapping[str, Any]) -> ProblemError:
        """공용 ``safe_validation_errors``의 항목을 옮긴다."""
        loc = [str(part) for part in error["loc"]]
        return cls(
            field=".".join(loc), message=error["msg"], loc=loc,
            msg=error["msg"], type=error["type"],
        )


class Problem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: str = "about:blank"
    title: str
    status: int
    detail: str
    code: str
    request_id: str
    errors: list[ProblemError] = Field(default_factory=list)
