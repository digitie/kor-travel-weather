"""PR 범위 판정: 모르면 돌리고, 화면과 관계없는 PR만 화면 job을 건너뛴다."""

from __future__ import annotations

import importlib.util
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("ci_scope", ROOT / "scripts/ci_scope.py")
assert SPEC and SPEC.loader
ci_scope = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ci_scope)
CI = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    "path",
    [
        "packages/kor-travel-weather-admin/frontend/app/layout.tsx",
        "packages/kor-travel-weather-api/openapi.json",
        ".github/workflows/ci.yml",
        "deploy/Dockerfile.web",
        "scripts/build-images.py",
        "scripts/weather-build-contract.py",
        "scripts/_common/build_inputs.py",
        "scripts/ci_scope.py",
        ".nvmrc",
        ".dockerignore",
        ".gitattributes",
        "kor-travel-common.policy.toml",
    ],
)
def test_frontend_inputs_run_the_frontend_job(path: str) -> None:
    assert ci_scope.needs_frontend(["docs/tasks.md", path])


def test_only_unrelated_files_skip_the_frontend_job() -> None:
    assert not ci_scope.needs_frontend(["docs/tasks.md", "src/kortravelweather/settings.py"])


def test_unknown_or_empty_change_runs_everything() -> None:
    assert ci_scope.needs_frontend(None)
    assert ci_scope.needs_frontend([])


def test_rename_out_of_the_frontend_still_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def git(*args: str) -> None:
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@example.test", *args],
            cwd=tmp_path,
            check=True,
            capture_output=True,
        )

    old = tmp_path / "deploy/화면.md"
    old.parent.mkdir()
    old.write_text("같은 내용\n" * 20, encoding="utf-8")
    git("init", "-q")
    git("add", ".")
    git("commit", "-qm", "a")
    old.rename(tmp_path / "moved.md")
    git("add", "-A")
    git("commit", "-qm", "b")
    monkeypatch.chdir(tmp_path)
    assert ci_scope.changed_files("HEAD^1") == ["deploy/화면.md", "moved.md"]
    assert ci_scope.needs_frontend(ci_scope.changed_files("HEAD^1"))
    assert ci_scope.changed_files("no-such-ref") is None


def test_push_runs_only_on_main() -> None:
    # push 실행의 gate도 같은 커밋의 PR에서 필수 검사로 쓰인다. PyYAML은 on을 True로 읽는다.
    assert CI[True]["push"] == {"branches": ["main"]}


def test_scope_narrows_only_against_the_default_branch() -> None:
    scope = next(step for step in CI["jobs"]["changes"]["steps"] if step.get("id") == "scope")
    assert scope["env"]["BASE"] == (
        "${{ github.base_ref == github.event.repository.default_branch && 'HEAD^1' || '' }}"
    )
    assert scope["run"] == 'python3 -B scripts/ci_scope.py --base "$BASE"'


def test_gate_waits_for_every_job_and_only_frontend_may_skip() -> None:
    jobs = CI["jobs"]
    gate = jobs["gate"]
    assert set(gate["needs"]) == set(jobs) - {"gate"}
    assert gate["steps"][0]["with"]["skippable"].split() == ["frontend:", "frontend"]
    assert [name for name, job in jobs.items() if "if" in job] == ["frontend", "gate"]
    assert jobs["frontend"]["if"] == "needs.changes.outputs.frontend == 'true'"


def test_matrix_and_collection_use_the_same_shards(tmp_path: Path) -> None:
    jobs = CI["jobs"]
    static = next(
        step["run"]
        for step in jobs["python-static"]["steps"]
        if "ci_test_shards.py check" in step.get("run", "")
    )
    count = int(static.split("--shards ")[1].split()[0])
    job = jobs["python-test"]
    assert job["strategy"]["matrix"]["shard"] == list(range(1, count + 1))
    step = next(step for step in job["steps"] if step.get("name") == "Test")
    assert step["env"]["SHARD"] == "${{ matrix.shard }}"
    command = step["run"]
    assert f'ci_test_shards.py files --shards {count} --index "$SHARD"' in command

    # 목록 작성 중 오류가 나거나 빈 목록을 주면 pytest를 부르지 않는다.
    marker = tmp_path / "called"
    stub = r"""
    uv() {
      if [[ "$*" == *"ci_test_shards.py files"* ]]; then
        printf '%s' "$PLAN"
        return "$RC"
      fi
      printf '%s\n' "$@" > "$MARKER"
    }
    """
    for rc, files in [(1, "tests/partial.py"), (0, ""), (0, "tests/a.py\ntests/b.py")]:
        result = subprocess.run(
            ["bash", "-e", "-c", stub + command],
            env={
                "PATH": "/usr/bin:/bin",
                "SHARD": "1",
                "RC": str(rc),
                "PLAN": files,
                "MARKER": str(marker),
            },
            check=False,
        )
        if rc or not files:
            assert result.returncode != 0
            assert not marker.exists()
        else:
            assert result.returncode == 0
            assert marker.read_text().splitlines()[-2:] == files.splitlines()
