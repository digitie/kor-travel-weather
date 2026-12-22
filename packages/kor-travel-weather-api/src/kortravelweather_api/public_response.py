"""공개 조회(``/v1/weather/*``) 응답을 worker thread에서 bytes로 만든다(호출 검토 B3).

예전에는 handler가 event loop에서 DTO를 dict로 바꾸고(``model_dump``), FastAPI가 그 dict를
``response_model``로 다시 검증·직렬화했다(async handler라 둘 다 event loop). 마커 60곳
(최대 4,800행) 같은 큰 응답이면 그동안 event loop가 멈춰 다른 요청·관리 proxy·``/health``가
함께 기다렸다.

지금은 handler가 DB 읽기부터 DTO 생성·JSON 직렬화·gzip까지를 한 worker 함수로 넘기고
``Response(bytes)``를 돌려준다. typed DTO를 ``TypeAdapter.dump_json``으로 바로 bytes로 만들므로
같은 값을 다시 검증하지 않는다. OpenAPI 문서는 route의 ``response_model``이 그대로 만든다.

gzip은 ``Accept-Encoding``이 허용하고 본문이 :data:`GZIP_MINIMUM_BYTES` 이상일 때만 worker
thread에서 한다(event loop에서 압축하는 ``GZipMiddleware``는 쓰지 않는다). 압축 여부와 관계없이
``Vary: Accept-Encoding``을 붙인다.

내용 ETag(:func:`data_etag`)를 쓰는 handler는 ``If-None-Match``가 맞으면
``kortravelcommon.web.conditional.NotModified``를 **올리고**, :func:`respond`가 본문 없는 304로
바꾼다(위치 카탈로그, 호출 검토 B12).

직렬화·gzip·304의 정본은 common ``kortravelcommon.web.offload``·``web.conditional``이다(2026-12
이관). 이 모듈은 앱 봉투(``Envelope``·``Meta``)와 ``read_stage("render")`` 관측만 더한다. 이관으로
``accepts_gzip``이 ``*``도 허용하고, :func:`data_etag` digest가 common 정규 JSON digest로 바뀌었다.
"""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass
from functools import cache
from time import perf_counter
from typing import Any

from fastapi import Request
from kortravelcommon.web.conditional import NotModified, weak_etag
from kortravelcommon.web.offload import GZIP_MINIMUM_BYTES, Rendered, accepts_gzip, render_json
from kortravelcommon.web.offload import respond as respond
from kortravelcommon.web.timing_context import count
from pydantic import BaseModel, TypeAdapter

from kortravelweather.models import kst_now
from kortravelweather.read_performance import read_stage

from .response import BundleMeta, Meta, PageMeta, request_id

__all__ = [
    "GZIP_MINIMUM_BYTES",
    "NotModified",
    "PublicRequest",
    "Rendered",
    "accepts_gzip",
    "data_etag",
    "read_scope",
    "record_queue_wait",
    "render",
    "respond",
]


def record_queue_wait(seconds: float) -> None:
    """동시 처리 자리와 worker thread를 기다린 시간. 느린 요청 기록의 ``queue_ms``가 된다."""
    count("queue_ms", max(0, round(seconds * 1000)))


@dataclass(frozen=True, slots=True)
class PublicRequest:
    """worker thread에 넘길 요청 값. ``Request`` 객체는 thread로 넘기지 않는다."""

    request_id: str
    started: float
    accept_encoding: str

    @classmethod
    def of(cls, request: Request) -> PublicRequest:
        return cls(
            request_id=request_id(request),
            started=perf_counter(),
            accept_encoding=request.headers.get("accept-encoding", ""),
        )

    def meta(
        self,
        *,
        limit: int | None = None,
        offset: int = 0,
        returned: int | None = None,
        total: int | None = None,
        bundle: BundleMeta | None = None,
        alert_scope_unverified: bool = False,
    ) -> Meta:
        """``response.make_meta``와 같은 값. 처리 시간은 직렬화 직전까지다(예전과 같다)."""
        return Meta(
            request_id=self.request_id,
            generated_at=kst_now().isoformat(),
            duration_ms=max(0, int((perf_counter() - self.started) * 1000)),
            page=(
                PageMeta(limit=limit, offset=offset, returned=returned or 0, total=total)
                if limit is not None
                else None
            ),
            bundle=bundle,
            alert_scope_unverified=alert_scope_unverified,
        )


@cache
def _adapter(model: Any) -> TypeAdapter[Any]:
    return TypeAdapter(model)


def data_etag(data_type: Any, data: Any, *parts: Any) -> str:
    """``data``와 페이지 식별 ``parts``만으로 만든 약한 ETag(common :func:`weak_etag`).

    요청마다 바뀌는 meta(``request_id``·``generated_at``·``duration_ms``)는 넣지 않는다. gzip
    여부와 무관한 의미 validator라 약한(``W/``) ETag다. 같은 URL의 본문 내용이 같으면 같다.
    """
    return weak_etag(_adapter(data_type).dump_python(data, mode="json"), *parts)


def render(
    public: PublicRequest,
    model: type[BaseModel],
    data: Any,
    meta: Meta,
    *,
    etag: str | None = None,
) -> Rendered:
    """``model``(``Envelope[...]``) 본문을 JSON bytes로 만들고 필요하면 gzip한다."""
    with read_stage("render"):
        return render_json(
            model, model(data=data, meta=meta),
            accept_encoding=public.accept_encoding, etag=etag,
        )


def read_scope(repo: Any) -> AbstractContextManager[Any]:
    """repository의 공유 읽기 묶음. 그 기능이 없는 repository double은 그대로 둔다."""
    scope = getattr(repo, "read_scope", None)
    return scope() if callable(scope) else nullcontext()
