"""공유 Python 이미지의 cache 준비와 경량 API 점검을 검증한다."""

from __future__ import annotations

import importlib.util
import json
import os
import re
import shlex
import shutil
import socket
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
CURL_BIN = shutil.which("curl")
BUILD = [
    "-I", "-m", "kortravelcommon.build_bytecode", "--stdlib",
    "--source", "/app/src",
    "--source", "/app/packages/kor-travel-weather-api/src",
    "--source", "/app/packages/kor-travel-weather-dagster/src",
]
CURL = [
    "CMD", "curl", "-q", "--silent", "--fail", "--location", "--max-redirs", "0", "--max-time",
]
CURL_TAIL = ["--max-filesize", "1048576", "--noproxy", "*", "--output", "/dev/null"]
# 점검마다 Python을 띄우지 않는다(H1) — 옛 http_health와 같은 strict 2xx·3초 판정을 curl로.
HTTP = [*CURL, "3", *CURL_TAIL, "http://127.0.0.1:14101/health"]


def test_shared_final_interpreter_compiles_once_and_propagates_failure(tmp_path: Path) -> None:
    dockerfile = (ROOT / "deploy/Dockerfile.python").read_text()
    lines = re.sub(r"\\\n", " ", dockerfile).splitlines()
    instructions = [
        (match[1], match[2]) for line in lines
        if (match := re.match(r"^(FROM|RUN|COPY|USER|HEALTHCHECK)\s+(.*)", line))
    ]
    builds = [(i, value) for i, (kind, value) in enumerate(instructions)
              if kind == "RUN" and "kortravelcommon.build_bytecode" in value]
    assert len(builds) == 1
    index, command = builds[0]
    assert shlex.split(command) == ["python", *BUILD]
    final_stage = max(i for i, (kind, _) in enumerate(instructions) if kind == "FROM")
    assert final_stage < index
    assert any(kind == "RUN" and "uv sync --locked --no-dev" in value
               for kind, value in instructions[final_stage:index])
    assert not any(kind == "USER" for kind, _ in instructions[final_stage:index])
    assert not any(kind == "COPY" for kind, _ in instructions[index + 1:])
    # 공용 image에 API 전용 기본 HC를 넣어 코드서버의 계약을 혼합하지 않는다.
    assert not any(kind == "HEALTHCHECK" for kind, _ in instructions)
    probe = tmp_path / "python"
    output = tmp_path / "argv.json"
    probe.write_text(
        "#!" + sys.executable + "\nimport json,os,sys; "
        "open(os.environ['ARGV_OUT'],'w').write(json.dumps(sys.argv[1:])); "
        "sys.exit(int(os.environ['PROBE_EXIT']))\n"
    )
    probe.chmod(0o755)
    for code in (0, 1):
        result = subprocess.run(
            ["/bin/sh", "-c", command],
            env={**os.environ, "PATH": str(tmp_path), "ARGV_OUT": str(output),
                 "PROBE_EXIT": str(code)}, check=False,
        )
        assert result.returncode == code
        assert json.loads(output.read_text()) == BUILD


def test_installed_builder_writes_checked_hash_only_in_tiny_fixture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from kortravelcommon import build_bytecode

    source = tmp_path / "sample.py"
    source.write_text("VALUE = 42\n")
    excluded = tmp_path / "site-packages" / "external.py"
    excluded.parent.mkdir()
    excluded.write_text("raise RuntimeError('must not compile')\n")
    monkeypatch.setattr(build_bytecode.sysconfig, "get_path", lambda _: str(tmp_path))
    assert build_bytecode.main(["--stdlib"]) == 0
    cache = Path(importlib.util.cache_from_source(str(source), optimization=""))
    assert int.from_bytes(cache.read_bytes()[4:8], "little") == 3
    assert cache.read_bytes()[8:16] == importlib.util.source_hash(source.read_bytes())
    assert not Path(importlib.util.cache_from_source(str(excluded))).exists()
    source.write_text("invalid syntax !\n")
    assert build_bytecode.main(["--stdlib"]) == 1


def test_production_health_intervals_tripled_without_probe_budget_changes() -> None:
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]
    expected = {
        "db": ("15s", "5s", 12, None),
        "api": ("30s", "5s", 12, None),
        "dagster-code-server": ("90s", "10s", 5, "30s"),
        "dagster-webserver": ("45s", "5s", 8, "30s"),
        "dagster-daemon": ("90s", "10s", 5, "60s"),
        "prometheus": ("30s", "5s", 12, None),
        "web": ("30s", "5s", 12, "30s"),
    }
    assert {name for name, value in compose.items() if "healthcheck" in value} == set(expected)
    for name, (interval, timeout, retries, start) in expected.items():
        check = compose[name]["healthcheck"]
        assert (check["interval"], check["timeout"], check["retries"],
                check.get("start_period")) == (interval, timeout, retries, start)
    assert compose["api"]["healthcheck"]["test"] == HTTP
    api_command = compose["api"]["command"]
    assert api_command[api_command.index("--port") + 1] == "14101"
    assert compose["dagster-daemon"]["healthcheck"]["test"] == [
        "CMD", "dagster-daemon", "liveness-check",
    ]
    # web은 자격증명 없이 /login만 GET하고 redirect 없이 2xx만 정상(Node 없이, H1).
    assert compose["web"]["healthcheck"]["test"] == [
        *CURL, "4", *CURL_TAIL, "http://127.0.0.1:14105/login",
    ]


@pytest.mark.parametrize(("dockerfile", "install"), [
    ("deploy/Dockerfile.python",
     "apt-get install -y --no-install-recommends git ca-certificates curl"),
    ("deploy/Dockerfile.web",
     "COPY deploy/healthcheck-curl/install.sh /tmp/install-healthcheck-curl.sh\n"
     "RUN sh /tmp/install-healthcheck-curl.sh && rm /tmp/install-healthcheck-curl.sh\n"),
])
def test_runtime_images_ship_curl_for_the_healthcheck(dockerfile: str, install: str) -> None:
    text = (ROOT / dockerfile).read_text()
    if dockerfile.endswith(".web"):
        text = text.split(" AS runner\n", 1)[1]
    assert install in text
    assert not re.search(r"apt-get (purge|remove|autoremove)[^\n]*curl", text)


def test_web_curl_install_script_only_installs_curl() -> None:
    """Common Node guard가 받는 정적 sh 스크립트 — npm 우회 경로로 쓰지 않는다."""
    script = (ROOT / "deploy/healthcheck-curl/install.sh").read_text()
    commands = [line for line in script.splitlines() if line and not line.startswith("#")]
    assert commands == [
        "set -eu", "apt-get update", "apt-get install --no-install-recommends -y curl",
        "rm -rf /var/lib/apt/lists/*", "curl --version >/dev/null",
    ]


@pytest.mark.skipif(not CURL_BIN, reason="호스트 curl이 필요하다(CI ubuntu에는 있다).")
@pytest.mark.parametrize(("reply", "expected"), [
    (b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok", 0),
    (b"HTTP/1.0 204 No Content\r\n\r\n", 0),
    (b"HTTP/1.0 302 Found\r\nLocation: /health\r\n\r\n", 47),
    (b"HTTP/1.0 503 Error\r\n\r\n", 22),
    (b"HTTP/1.0 200 OK\r\nContent-Length: 100\r\n\r\nshort", 18),
    (b"HTTP/1.0 200 OK\r\nContent-Length: 1048577\r\n\r\n", 63),
])
def test_declared_curl_probe_is_quiet_strict_and_ignores_proxy_env(
    reply: bytes, expected: int,
) -> None:
    """선언된 API probe argv 그대로 — strict 2xx, redirect 비추종, 잘린 본문·1MiB 초과 실패."""
    seen: list[bytes] = []
    with socket.socket() as listener, ThreadPoolExecutor(max_workers=1) as pool:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(4)

        def serve() -> None:
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(3)
                request = b""
                while b"\r\n\r\n" not in request:
                    chunk = connection.recv(1024)
                    assert chunk
                    request += chunk
                seen.append(request)
                connection.sendall(reply)

        future = pool.submit(serve)
        argv = [*HTTP[1:-1], f"http://127.0.0.1:{listener.getsockname()[1]}/health"]
        result = subprocess.run(
            argv,
            env={**os.environ, "http_proxy": "http://127.0.0.1:1", "HTTP_PROXY": "http://127.0.0.1:1"},
            capture_output=True, text=True, timeout=6, check=False,
        )
        future.result(timeout=5)
    assert result.returncode == expected
    assert result.stdout == result.stderr == ""
    assert len(seen) == 1 and seen[0].split(b"\r\n", 1)[0] == b"GET /health HTTP/1.1"


@pytest.mark.skipif(not CURL_BIN, reason="호스트 curl이 필요하다.")
def test_declared_curl_probe_closed_port_is_quiet_failure() -> None:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        argv = [*HTTP[1:-1], f"http://127.0.0.1:{listener.getsockname()[1]}/health"]
        result = subprocess.run(argv, capture_output=True, text=True, timeout=6, check=False)
    assert result.returncode != 0 and result.stdout == result.stderr == ""


def test_app_sources_are_compiled_once_in_the_image(tmp_path: Path) -> None:
    """run worker가 실행마다 앱 소스를 다시 컴파일하지 않도록 이미지가 bytecode를 만든다.

    앱 소스는 editable 설치라 ``UV_COMPILE_BYTECODE``가 덮지 않고, 실행 중에는
    ``PYTHONDONTWRITEBYTECODE``가 cache를 쓰지 않는다. 컴파일은 kortravelcommon
    ``build_bytecode --source``(checked-hash)가 stdlib 준비와 같은 RUN에서 한다.
    """
    dockerfile = (ROOT / "deploy/Dockerfile.python").read_text()
    lines = re.sub(r"\\\n", " ", dockerfile).splitlines()
    instructions = [
        (match[1], match[2]) for line in lines
        if (match := re.match(r"^(FROM|RUN|COPY|ENV)\s+(.*)", line))
    ]
    assert not any(kind == "RUN" and "compileall" in value for kind, value in instructions)
    compiles = [(i, value) for i, (kind, value) in enumerate(instructions)
                if kind == "RUN" and "kortravelcommon.build_bytecode" in value]
    assert len(compiles) == 1
    index, command = compiles[0]
    argv = shlex.split(command)
    roots = [argv[i + 1] for i, arg in enumerate(argv) if arg == "--source"]
    pythonpath = next(
        re.search(r"PYTHONPATH=(\S+)", value)[1]
        for kind, value in instructions if kind == "ENV" and "PYTHONPATH=" in value
    )
    assert set(roots) == {"/app/src", *pythonpath.split(":")}
    # 소스 COPY와 마지막 설치가 모두 끝난 뒤다.
    assert max(i for i, (kind, _) in enumerate(instructions) if kind == "COPY") < index
    assert max(i for i, (kind, value) in enumerate(instructions)
               if kind == "RUN" and "uv sync" in value) < index

    package = tmp_path / "src" / "sample"
    package.mkdir(parents=True)
    source = package / "__init__.py"
    source.write_text("VALUE = 42\n")
    fixture = [sys.executable, "-I", "-m", "kortravelcommon.build_bytecode",
               "--source", str(tmp_path / "src")]
    assert subprocess.run(fixture, check=False).returncode == 0
    cache = Path(importlib.util.cache_from_source(str(source)))
    assert int.from_bytes(cache.read_bytes()[4:8], "little") == 3
    source.write_text("invalid syntax !\n")
    assert subprocess.run(fixture, check=False, capture_output=True).returncode != 0


def test_web_build_uses_host_cpu_and_ships_only_the_standalone_server() -> None:
    text = (ROOT / "deploy/Dockerfile.web").read_text()
    node = (
        "node:26.13.1-trixie-slim@sha256:"
        "abe7e5a82b61a8ef67b315b85497c9e65173387ccf2f4a029248184b8e020be5"
    )
    build, runner = text.split(f"FROM {node} AS runner")
    assert f"FROM --platform=$BUILDPLATFORM {node}" in build
    assert "npm run build" in build
    copies = [line.split()[-2] for line in runner.splitlines() if line.startswith("COPY --from=")]
    assert copies == ["/app/.next/standalone", "/app/public", "/app/.next/static"]
    assert "HOSTNAME=0.0.0.0" in runner and "PORT=14105" in runner
    assert 'CMD ["node", "server.js"]' in runner
    assert "USER node" in runner


def test_python_uv_cache_and_gateway_share_release_pins() -> None:
    python = (ROOT / "deploy/Dockerfile.python").read_text()
    gateway = (ROOT / "deploy/Dockerfile.dagster-gateway").read_text()
    assert (
        "FROM ghcr.io/astral-sh/uv:0.11.21@sha256:"
        "ff07b86af50d4d9391d9daf4ff89ce427bc544f9aae87057e69a1cc0aa369946 AS uv"
    ) in python
    assert (
        "FROM python:3.12-slim-trixie@sha256:"
        "d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14"
    ) in python
    assert python.count("weather-uv-py312-d348349087e7-uv01121-${TARGETARCH}") == 2
    assert (
        "FROM nginx:1.30-alpine@sha256:"
        "83cc137be6094da4a311e2882a048eb15d463ff06250f4c05dd611d27468bdce"
    ) in gateway
