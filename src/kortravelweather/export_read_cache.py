"""고정 60초 수명·bytes 상한의 immutable snapshot manifest 캐시."""

import json
import threading
from collections import OrderedDict
from collections.abc import Callable, Hashable
from time import monotonic
from typing import Any

_Manifest = dict[str, Any]


class SnapshotMetadataCache:
    def __init__(
        self, *, clock: Callable[[], float] = monotonic, max_bytes: int = 16 * 1024 * 1024,
    ) -> None:
        self.clock = clock
        self.max_bytes = max_bytes
        self.entries: OrderedDict[Hashable, tuple[_Manifest, float, int]] = OrderedDict()
        self.bytes = 0
        self.lock = threading.Lock()

    def _drop_expired(self, now: float) -> int:
        # self.lock 안에서 부른다.
        expired = [key for key, entry in self.entries.items() if now >= entry[1]]
        for key in expired:
            self.bytes -= self.entries.pop(key)[2]
        return len(expired)

    def drop_expired(self) -> int:
        """요청이 없어도 만료 항목을 놓아준다(``runtime_memory``가 주기로 부른다)."""
        now = self.clock()
        with self.lock:
            return self._drop_expired(now)

    def read(self, key: Hashable, load: Callable[[], _Manifest | None]) -> _Manifest | None:
        started = self.clock()
        with self.lock:
            self._drop_expired(started)
            entry = self.entries.get(key)
            if entry is not None:
                self.entries.move_to_end(key)
                return dict(entry[0])
        value = load()
        if value is None:
            return None
        size = len(json.dumps(value, ensure_ascii=False, default=str).encode())
        # DB load 지연은 캐시 수명에 포함한다. hit마다 deadline을 미루지 않는다.
        if size <= self.max_bytes and self.clock() < started + 60:
            with self.lock:
                old = self.entries.pop(key, None)
                if old is not None:
                    self.bytes -= old[2]
                self.entries[key] = (dict(value), started + 60, size)
                self.bytes += size
                while len(self.entries) > 16 or self.bytes > self.max_bytes:
                    self.bytes -= self.entries.popitem(last=False)[1][2]
        return dict(value)
