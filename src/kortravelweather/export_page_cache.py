"""검증 완료 페이지 재사용. 첫 예보 본문 보관과 매 hit의 fresh 승인 proof를 구분한다."""

from __future__ import annotations

import json
import threading
from collections import Counter, OrderedDict
from collections.abc import Callable, Hashable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from .export_artifacts import ExportGuardTimeout
from .export_cancellation import (
    ExportCancellation,
    ExportRequestCancelled,
    current_cancellation,
    leading,
    wait_event,
)
from .export_conditional import ExportNotModified

#: 같은 키 페이지를 만드는 다른 요청을 기다리는 상한(초).
_INFLIGHT_WAIT_SECONDS = 60


class PageReuseExpired(ExportGuardTimeout):
    """hit는 다시 구성하고, 최초 생성 중 경계 변화도 500 대신 503으로 닫는다."""


PageResult = tuple[dict[str, Any], str]
PageRead = Callable[[], PageResult]


class PageReader(Protocol):
    """완료 페이지를 검산하고 재사용할 때 필요한 reader 경계."""

    selection_deadline: float | None
    selection_checked_after: float
    reuse_wall_started: datetime
    page_reuse_status: str
    page_waiters: Callable[[], bool] | None
    _current_page_seed: tuple[PageReader, float] | None

    def validate_cached_first_page(self, cached: PageReader) -> PageReader: ...
    def validate_reusable_page(self) -> None: ...
    def reusable_page_size(self) -> int: ...


@dataclass(frozen=True)
class _Entry:
    result: PageResult
    reader: PageReader
    deadline: float
    size: int


class ExportPageCache:
    """큰 계산·DB·파일 검산은 LRU 잠금 밖에서 수행한다. 만료/실패는 연장하지 않는다.

    페이지와 무결성 proof의 직렬화 크기 기준 64MiB/16항목, 개별 8MiB다. RSS 보장은 아니다.
    동일 키의 동시 첫 요청은 한 작업을 기다리며, 다른 API의 worker/인증 슬롯은 쓰지 않는다.
    요청자 연결이 끊긴 대기자는 바로 빠지고, 리더는 같은 키 대기자나 export 슬롯을 기다리는
    같은 키 요청(:meth:`arriving`)이 있는 동안 멈추지 않는다(``export_cancellation``).
    리더가 멈추거나 실패하면 대기자 하나가 새 리더가 된다.
    """

    def __init__(
        self, *, clock: Callable[[], float], max_bytes: int = 64 * 1024 * 1024,
        max_entry_bytes: int = 8 * 1024 * 1024,
    ) -> None:
        self.clock = clock
        self.max_bytes, self.max_entry_bytes = max_bytes, max_entry_bytes
        self.entries: OrderedDict[Hashable, _Entry] = OrderedDict()
        self.bytes = 0
        self.inflight: dict[Hashable, threading.Event] = {}
        self.waiting: Counter[Hashable] = Counter()
        #: 아직 ``read``에 들어오지 않은(export 슬롯 대기 중인) 같은 키 요청의 끊김 표시.
        self.arrivals: dict[Hashable, set[ExportCancellation]] = {}
        self.lock = threading.Lock()

    def has_waiters(self, key: Hashable) -> bool:
        with self.lock:
            if self.waiting[key] > 0:
                return True
            # 슬롯을 기다리는 같은 키 재시도도 센다. 요청자가 이미 떠난 요청은 세지 않는다.
            return any(not getattr(request, "disconnected", False)
                       for request in self.arrivals.get(key, ()))

    @contextmanager
    def arriving(self, key: Hashable, request: ExportCancellation) -> Iterator[None]:
        """``read`` 전(export 슬롯 대기)의 같은 키 요청을 끊긴 리더의 계속 판정에 넣는다.

        export 슬롯이 다른 export로 차 있으면 Map 재시도는 limiter에서 기다려 대기자로 세지
        않았고, 그 사이 리더가 유예 끝에 멈추면 재시도가 처음부터 다시 만들었다. ``request``는
        그 요청의 ``ExportCancellation``이다. ``read``에 들어오면(리더·대기자·hit) 여기서 빠진다.
        """
        with self.lock:
            self.arrivals.setdefault(key, set()).add(request)
        try:
            yield
        finally:
            with self.lock:
                self._arrived(key, request)

    def _arrived(self, key: Hashable, request: ExportCancellation) -> None:
        # self.lock 안에서 부른다. 여러 번 불러도 같다(재귀 read·route 종료).
        requests = self.arrivals.get(key)
        if requests is not None:
            requests.discard(request)
            if not requests:
                del self.arrivals[key]

    def _drop_expired(self, now: float) -> int:
        # self.lock 안에서 부른다.
        expired = [key for key, entry in self.entries.items() if now >= entry.deadline]
        for key in expired:
            self.bytes -= self.entries.pop(key).size
        return len(expired)

    def drop_expired(self) -> int:
        """요청이 없어도 만료 항목을 놓아준다(``runtime_memory``가 주기로 부른다)."""
        now = self.clock()
        with self.lock:
            return self._drop_expired(now)

    def _evict(self, key: Hashable, entry: _Entry) -> None:
        with self.lock:
            if self.entries.get(key) is entry:
                self.bytes -= self.entries.pop(key).size

    def _prepare(
        self, reader: PageReader, load: PageRead,
    ) -> tuple[PageResult, _Entry | None]:
        result = load()
        seed_check = getattr(reader, "_check_current_seed_deadline", None)
        if seed_check is not None:
            seed_check()
        deadline = reader.selection_deadline
        if deadline is None:
            return result, None
        # 본문 생성 시간이 승인 proof 수명을 다 쓴 첫 예보는 payload 대신 새 metadata로 검산한다.
        fresh_first = getattr(reader, "revalidate_first_page", False)
        if fresh_first and self.clock() >= min(deadline, reader.selection_checked_after + 60):
            proof = reader.validate_cached_first_page(reader)
            reader.selection_deadline = proof.selection_deadline
            reader.selection_checked_after = proof.selection_checked_after
            reader.reuse_wall_started = proof.reuse_wall_started
        else:
            reader.validate_reusable_page()
        size = len(json.dumps(result, ensure_ascii=False, default=str).encode())
        size += reader.reusable_page_size()
        # 첫 예보는 hit마다 새 source/health proof를 얻으므로 본문만 완성 뒤 60초 보관한다.
        # current/daily/cursor의 승인 수명은 기존 기준 그대로다. hit로 보관 기한은 늘리지 않는다.
        deadline = (self.clock() + 60 if fresh_first else
                    min(deadline, reader.selection_checked_after + 60))
        deadline = min(deadline, getattr(reader, "page_valid_until", float("inf")))
        if seed_check is not None:
            seed_check()
        if self.clock() >= deadline:
            raise ExportGuardTimeout("페이지 생성 중 재사용 또는 business 경계가 지났습니다.")
        entry = None
        if size <= self.max_entry_bytes:
            entry = _Entry(result, reader, deadline, size)
        return result, entry

    def _put(self, key: Hashable, entry: _Entry) -> None:
        with self.lock:
            previous = self.entries.pop(key, None)
            if previous is not None:
                self.bytes -= previous.size
            self.entries[key] = entry
            self.bytes += entry.size
            while len(self.entries) > 16 or self.bytes > self.max_bytes:
                old_key, old = self.entries.popitem(last=False)
                self.bytes -= old.size

    def read(self, key: Hashable, reader: PageReader, load: PageRead) -> PageResult:
        """완성 페이지를 재사용하거나 이 요청이 만든다.

        예보 첫 페이지(``revalidate_first_page``)도 조건부 여부와 관계없이 같은 길을 쓴다.
        hit마다 새 freeze로 최신 승인·head vector를 확인하고, 같은 snapshot handle·manifest
        digest·건강도이며 삭제 epoch가 같을 때만 본문을 재사용한다(호출 검토 A5).
        """
        now = self.clock()
        seed = None
        waiter = False
        arrived = current_cancellation()
        with self.lock:
            if arrived is not None:
                # 도착 등록에서 대기자 수로 옮기는 틈을 리더가 보지 않게 한 잠금 안에서 한다.
                self._arrived(key, arrived)
            self._drop_expired(now)
            entry = self.entries.get(key)
            if entry is not None:
                self.entries.move_to_end(key)
            event = self.inflight.get(key)
            owner = entry is None and event is None
            if entry is None and event is not None:
                # 리더는 이 수가 0이 아닌 동안 요청자 연결이 끊겨도 멈추지 않는다.
                self.waiting[key] += 1
                waiter = True
            if owner:
                event = threading.Event()
                self.inflight[key] = event
                # limit만 다른 CURRENT 첫 페이지의 완료 proof만 빌린다.
                # 본문/key는 재사용하지 않는다.
                if (isinstance(key, tuple) and len(key) == 12
                        and key[1] == "current" and key[3] is None):
                    for old_key, old in reversed(self.entries.items()):
                        if (isinstance(old_key, tuple) and len(old_key) == len(key)
                                and old_key[:2] == key[:2] and old_key[3:] == key[3:]
                                and old_key[2] != key[2]
                                and getattr(old.reader, "_current_seed_eligible", False)):
                            seed = (old_key, old)
                            break
        if entry is not None:
            try:
                # 파일·DB 유실을 60초 캐시로 감추지 않는다. 이 검산은 snapshot 재구성이 아니다.
                if getattr(reader, "revalidate_first_page", False):
                    proof = reader.validate_cached_first_page(entry.reader)
                    assert proof.selection_deadline is not None
                    deadline = min(entry.deadline, proof.selection_deadline)
                else:
                    entry.reader.validate_reusable_page()
                    deadline = entry.deadline
                if self.clock() >= deadline:
                    raise PageReuseExpired()
                reader.selection_deadline = deadline
                reader.page_reuse_status = "reused"
                return entry.result
            except PageReuseExpired:
                self._evict(key, entry)
                return self.read(key, reader, load)
            except ExportRequestCancelled:
                # 요청자가 떠나 검산을 멈췄을 뿐이다. 다른 요청이 쓸 유효 항목은 지우지 않는다.
                raise
            except BaseException:
                self._evict(key, entry)
                raise
        if not owner:
            assert event is not None
            try:
                if not wait_event(event, _INFLIGHT_WAIT_SECONDS, stage="page_wait"):
                    raise ExportGuardTimeout("동일 export 페이지 생성 대기 상한을 넘었습니다.")
            finally:
                if waiter:
                    with self.lock:
                        self.waiting[key] -= 1
                        if self.waiting[key] <= 0:
                            del self.waiting[key]
            # 소유자가 실패(410/422/503)·취소했거나 캐시하지 않은 결과면 이 요청이 직접 읽는다.
            # 소유자의 오류를 일시 경합 503으로 바꿔 숨기지 않는다.
            return self.read(key, reader, load)

        def waiters() -> bool:
            return self.has_waiters(key)

        try:
            reader.page_reuse_status = "generated"
            if seed is not None:
                reader._current_page_seed = (seed[1].reader, seed[1].deadline)
            # 대기자가 있으면 reader는 본문 읽기 전 304 대신 본문을 만들어 캐시에 남긴다(A2).
            reader.page_waiters = waiters
            with leading(waiters):
                try:
                    result, entry = self._prepare(reader, load)
                except PageReuseExpired:
                    restart = getattr(reader, "_restart_expired_current_seed", None)
                    if restart is None or not restart():
                        raise
                    # 원래 seed lease가 끝난 경우만 한 번 정상 cold freeze를 한다.
                    # 두 번째 생성의 실패나 hash/삭제/SQL 오류는 재시도하지 않는다.
                    result, entry = self._prepare(reader, load)
            if entry is not None:
                self._put(key, entry)
            return result
        except (ExportRequestCancelled, ExportNotModified):
            # seed는 다른 limit의 유효한 완료 proof다. 요청자가 떠났거나 본문 없는 304로
            # 끝났다고 버리지 않는다. 304는 본문을 만들지 않아 캐시에도 넣지 않는다. 비교
            # 시점에 같은 키 대기자가 있었다면 reader가 304 대신 본문을 만들었으므로, 여기
            # 오는 것은 그 뒤에 도착한 요청뿐이다(그 요청은 직접 읽는다).
            raise
        except BaseException:
            if seed is not None:
                self._evict(*seed)
            raise
        finally:
            reader.page_waiters = None
            with self.lock:
                self.inflight.pop(key).set()
