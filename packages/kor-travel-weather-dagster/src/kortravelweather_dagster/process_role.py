"""이 프로세스가 Dagster code server(gRPC server) 자체인지 — run worker·executor 자식이 아닌지.

code location module은 여러 프로세스에서 import된다.

- code server: ``dagster api grpc ...`` (운영 odroid는 ``dagster code-server start``가 이 명령을
  ``python -m dagster api grpc``로 띄운다. 2026-12-11 확인: metrics listener를 쥔 것은 그
  프로세스다).
- run worker: code server가 multiprocessing spawn으로 띄운 자식
  (``python -c "from multiprocessing.spawn import spawn_main; ..."``).
- multiprocess executor의 forkserver와 그 자식: forkserver가 code location module을 preload한다.

spawn·forkserver 자식은 부모의 ``sys.argv``를 물려받고(multiprocessing ``prepare``), forkserver는
``multiprocessing.parent_process()``가 ``None``일 수 있다. 그래서 둘 다 근거로 쓰지 않고,
바뀌지 않는 interpreter 명령행 ``sys.orig_argv``에서 ``api grpc`` 진입점을 본다.
multiprocessing 자식은 모두 ``-c`` 명령으로 시작하므로 여기에 걸리지 않는다.

weather 식별자가 없어 kortravelcommon으로 옮길 수 있다.
"""

from __future__ import annotations

import sys
from collections.abc import Sequence

_ENTRYPOINT = ("api", "grpc")


def is_code_server_process(orig_argv: Sequence[str] | None = None) -> bool:
    argv = list(sys.orig_argv if orig_argv is None else orig_argv)
    if "-c" in argv[1:]:
        # ``python -c ...``: multiprocessing spawn·forkserver 자식(과 임시 스크립트)이다.
        return False
    return any(tuple(argv[i : i + 2]) == _ENTRYPOINT for i in range(1, len(argv) - 1))


__all__ = ["is_code_server_process"]
