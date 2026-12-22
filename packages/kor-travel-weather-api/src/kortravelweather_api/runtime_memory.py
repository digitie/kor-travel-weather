"""기동 때 만든 객체를 전체 가비지 수집에서 뺀다.

CPython의 전체(세대 2) 가비지 수집은 살아 있는 컨테이너 객체와 그 참조 대상을 모두 읽고, 그동안
GIL을 놓지 않아 이벤트 루프와 모든 worker thread가 함께 멈춘다. 메모리에 있으면 수백 ms지만,
오래 안 쓴 heap이 swap으로 밀려 있으면 읽는 만큼 디스크에서 되가져와야 해 수 초로 늘어난다.
odroid의 API는 요청이 거의 없는 시간에도 한 번에 3만 번 안팎의 major fault를 내며 5~10초
멈췄다(2026-12-19~22).

기동 때 만든 객체(module·route·pydantic schema)는 끝까지 살아 있어 다시 검사할 이유가 없다.

CPython은 새로 오래 살아남은 객체가 기존의 25%를 넘을 때 전체 수집을 한다. 기동 객체를 빼면 기준이
작아져 더 자주 돌므로 전체 수집 주기도 함께 늘린다(:data:`GC_THRESHOLD`).
"""

from __future__ import annotations

import gc

#: 세대별 수집 기준. 앞의 둘은 CPython 기본값이고, 전체 수집만 기본(10)의 5배 간격으로 한다.
GC_THRESHOLD = (700, 10, 50)

_startup_frozen = False


def freeze_startup_objects() -> None:
    """지금 살아 있는 객체를 가비지 수집 대상에서 빼고 전체 수집 주기를 늘린다. 한 번만 한다.

    참조가 끊기면 평소처럼 바로 해제된다. 빠지는 것은 순환 참조 검사뿐이다.
    """
    global _startup_frozen
    if _startup_frozen:
        return
    _startup_frozen = True
    gc.collect()
    gc.freeze()
    gc.set_threshold(*GC_THRESHOLD)


__all__ = ["GC_THRESHOLD", "freeze_startup_objects"]
