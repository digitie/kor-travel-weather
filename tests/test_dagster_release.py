"""교체 중 원래 위치·정지 목록과 도구의 종료 코드를 보존한다."""

import json
import shutil
import subprocess
from pathlib import Path

ENTRY = Path(__file__).resolve().parents[1] / "scripts" / "dagster-release.sh"


def test_release_scope_and_failure_codes(tmp_path):
    # 실제 도구는 운영 연결을 할 수 있으므로 복사한 진입점에만 대역을 둔다.
    entry = tmp_path / ENTRY.name
    shutil.copyfile(ENTRY, entry)
    fake = tmp_path / "_common" / "dagster_quiesce.py"
    fake.parent.mkdir()
    fake.write_text("import json, sys\nprint(json.dumps(sys.argv[1:]))\nsys.exit(4)\n")
    scope = [
        "--location",
        "kortravelweather_dagster.definitions",
        "--code-server",
        "kor-travel-weather-dagster-code-server-latest",
    ]
    state = ["--state", str(tmp_path / "release state.json")]
    for action, options, defaults in [
        ("status", [], []),
        ("pause", [*state, "--expect-stopped", "off"], ["--long-first", "--timeout", "600"]),
        ("check", state, []),
        ("restore", [*state, "--expect-added", "new"], []),
    ]:
        result = subprocess.run(
            ["bash", str(entry), action, *options], capture_output=True, text=True, check=False
        )
        assert result.returncode == 4
        assert json.loads(result.stdout) == [*scope, action, *defaults, *options]
    # 대역을 부르기 전에 거절해야 한다. 인자값은 오류 출력에도 넣지 않는다.
    for option in ("--location", "--loc", "--code-server", "--code-s", "--graphql-url", "--graph"):
        for override in ([option, "foreign"], [f"{option}=foreign"]):
            for argv in (
                [*override, "status"],
                ["pause", *state, *override],
                ["restore", *override, *state],
            ):
                bad = subprocess.run(["bash", str(entry), *argv], capture_output=True, check=False)
                assert bad.returncode == 2 and not bad.stdout and b"foreign" not in bad.stderr


def test_real_quiesce_parser_accepts_each_state_command():
    # --help는 argparse에서 끝나므로 서버에 요청하지 않는다.
    for action in ("pause", "check", "restore"):
        help_text = subprocess.check_output(["bash", str(ENTRY), action, "--help"], text=True)
        assert "--state" in help_text
