"""Python 3.14에서 뜻이 바뀐 표준 함수. 이 저장소의 판정은 3.12 때와 같아야 한다."""

from __future__ import annotations

import time
import tomllib
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine

from kortravelweather.export_artifact_migration import migrate_legacy_export_artifacts
from kortravelweather.export_artifacts import artifact_root_present
from kortravelweather.export_gc import collect_legacy_export_artifacts
from kortravelweather.providers.base import parse_datetime


@pytest.mark.parametrize("value", [
    "2026-12-24T24:00:00", "2026-12-24 24:00", "2026-12-24T24:00:00+09:00", "2026-12-24T24:00Z",
    "20261224T240000", "20261224T24", "2026-W52-4T24:00", "2026W524T2400",
])
def test_hour_24_is_still_an_invalid_provider_time(value: str) -> None:
    with pytest.raises(ValueError, match="provider datetime 형식 오류"):
        parse_datetime(value)


@pytest.mark.parametrize(("value", "expected"), [
    ("2026-12-24", datetime(2026, 12, 24, tzinfo=UTC)),
    ("20261224", datetime(2026, 12, 24, tzinfo=UTC)),
    ("2026-12-24T23:24:24", datetime(2026, 12, 24, 23, 24, 24, tzinfo=UTC)),
    ("20261224T1024", datetime(2026, 12, 24, 10, 24, tzinfo=UTC)),
    ("2026-12-24T10:24:00.242424Z", datetime(2026, 12, 24, 10, 24, 0, 242424, tzinfo=UTC)),
    ("Thu, 24 Dec 2026 10:24:00 +0900",
     datetime(2026, 12, 24, 10, 24, tzinfo=timezone(timedelta(hours=9)))),
])
def test_other_provider_times_are_unchanged(value: str, expected: datetime) -> None:
    assert parse_datetime(value) == expected


def _deny(monkeypatch: pytest.MonkeyPatch, denied: Path) -> None:
    # root로 도는 시험 컨테이너에서는 mode 0이 막지 못한다.
    real = Path.stat

    def stat(self: Path, **kwargs):
        if self == denied:
            raise PermissionError(13, "Permission denied", str(self))
        return real(self, **kwargs)

    monkeypatch.setattr(Path, "stat", stat)


def test_missing_artifact_root_is_empty_but_an_unreadable_one_is_an_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path.resolve() / "artifacts"
    file = tmp_path / "file"
    file.write_text("")
    assert not artifact_root_present(root)
    assert not artifact_root_present(file)
    assert not artifact_root_present(file / "child")
    report = collect_legacy_export_artifacts(None, root, deadline=time.monotonic() + 5)
    assert report["complete"] is True

    # 폴더 판정은 DB에 닿기 전에 끝난다. 이 주소로는 연결하지 않는다.
    repository = SimpleNamespace(engine=create_engine("postgresql+psycopg://nobody@127.0.0.1:1/none"))
    root.mkdir()
    assert artifact_root_present(root)
    _deny(monkeypatch, root)
    with pytest.raises(PermissionError):
        collect_legacy_export_artifacts(None, root, deadline=time.monotonic() + 5)
    with pytest.raises(PermissionError):
        migrate_legacy_export_artifacts(repository, root, deadline=time.monotonic() + 5)


def test_the_image_check_expects_the_python_this_project_requires() -> None:
    """이미지 점검은 CI에서 돌지 않는다. 버전을 올릴 때 빠뜨리면 배포용 빌드에서야 드러난다."""
    root = Path(__file__).resolve().parents[1]
    required = tomllib.loads((root / "pyproject.toml").read_text("utf-8"))["project"][
        "requires-python"
    ].removeprefix(">=")
    probe = (root / "scripts/weather-build-contract.py").read_text("utf-8")
    assert f"sys.version_info[:2]=={tuple(map(int, required.split('.')))}".replace(" ", "") in probe
    base = (root / "deploy/Dockerfile.python").read_text("utf-8")
    assert f"python:{required}-slim" in base
