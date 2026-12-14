"""공개 OpenAPI의 키 순서와 검사 모드를 검증한다."""

import os
import runpy
from pathlib import Path

import pytest


def test_export_preserves_key_order_and_final_newline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    script = Path(__file__).resolve().parents[1] / "scripts" / "export_openapi.py"
    monkeypatch.setenv("KOR_TRAVEL_WEATHER_ENV", "production")
    module = runpy.run_path(str(script))
    assert os.environ["KOR_TRAVEL_WEATHER_ENV"] == "development"
    monkeypatch.setattr(module["app"], "openapi", lambda: {"paths": {}, "info": {"title": "날씨"}})
    target = tmp_path / "openapi.json"
    args = ["--output", str(target)]
    assert module["main"](args) == 0
    assert capsys.readouterr().out == f"{target}\n"
    expected = '{\n  "paths": {},\n  "info": {\n    "title": "날씨"\n  }\n}\n'.encode()
    assert target.read_bytes() == expected
    assert module["main"]([*args, "--check"]) == 0
    target.write_bytes(expected[:-1])
    assert module["main"]([*args, "--check"]) == 1
    assert target.read_bytes() == expected[:-1]
