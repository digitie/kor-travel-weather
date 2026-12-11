"""code server 판정을 실제 진입점·spawn·forkserver 자식으로 확인한다."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import kortravelweather_dagster
from kortravelweather_dagster.process_role import is_code_server_process

PROBE = """
import json, multiprocessing as mp, sys
from kortravelweather_dagster.process_role import is_code_server_process


def child(queue):
    queue.put(is_code_server_process())


if __name__ == "__main__":
    result = {"self": is_code_server_process()}
    for method in ("spawn", "forkserver"):
        context = mp.get_context(method)
        if method == "forkserver":
            # Dagster multiprocess executor처럼 code location module을 preload한다.
            context.set_forkserver_preload(["kortravelweather_dagster.process_role"])
        queue = context.Queue()
        process = context.Process(target=child, args=(queue,))
        process.start()
        result[method] = queue.get(timeout=60)
        process.join(timeout=60)
    print(json.dumps(result))
"""


def _run(tmp_path: Path, *args: str) -> dict[str, bool]:
    script = tmp_path / "probe.py"
    script.write_text(PROBE)
    source = str(Path(kortravelweather_dagster.__file__).resolve().parents[1])
    environment = {**os.environ,
                   "PYTHONPATH": os.pathsep.join([source, os.environ.get("PYTHONPATH", "")])}
    completed = subprocess.run(
        [sys.executable, str(script), *args],
        env=environment, check=True, capture_output=True, text=True, timeout=180,
    )
    return json.loads(completed.stdout.strip().splitlines()[-1])


def test_the_grpc_entrypoint_is_the_code_server_and_its_children_are_not(tmp_path) -> None:
    assert _run(tmp_path, "api", "grpc", "--lazy-load-user-code") == {
        "self": True, "spawn": False, "forkserver": False,
    }


def test_other_entrypoints_are_not_the_code_server(tmp_path) -> None:
    assert _run(tmp_path, "job", "execute") == {
        "self": False, "spawn": False, "forkserver": False,
    }


def test_known_command_lines() -> None:
    # 운영 odroid(code-server start가 띄운 gRPC server)·로컬 compose(console script).
    assert is_code_server_process(
        ["/opt/venv/bin/python", "-m", "dagster", "api", "grpc", "-p", "1"]
    )
    assert is_code_server_process(["/opt/venv/bin/python", "/opt/venv/bin/dagster", "api", "grpc"])
    assert not is_code_server_process(
        ["/opt/venv/bin/python", "-B", "-c", "from multiprocessing.spawn import spawn_main",
         "--multiprocessing-fork"]
    )
    assert not is_code_server_process(
        ["/opt/venv/bin/python", "/opt/venv/bin/dagster", "code-server", "start"]
    )
