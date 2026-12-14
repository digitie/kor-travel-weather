"""Export the checked-in public OpenAPI document."""

from __future__ import annotations

import os
from pathlib import Path

from kortravelcommon.openapi import openapi_cli

# OpenAPI generation is a documentation build, not a production server
# startup.  Force the explicit local profile before importing the module-level
# ASGI app so a clean checkout can export the contract without a live admin
# secret (production deployments still fail closed in ``create_app``).
os.environ["KOR_TRAVEL_WEATHER_ENV"] = "development"

from kortravelweather_api.app import app


def main(argv: list[str] | None = None) -> int:
    return openapi_cli(
        app.openapi,
        Path(__file__).resolve().parents[1] / "openapi.json",
        argv,
        description=__doc__,
        sort_keys=False,
        write_prefix="",
    )


if __name__ == "__main__":
    raise SystemExit(main())
