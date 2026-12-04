"""읽기 전용: 저장된 fact의 ``value_id``가 identity 열 hash와 같은지 파티션마다 표본 점검(ADR-108).

migration 0050(``uq_weather_values_identity`` 제거) 배포 **전에** 돌린다. 어긋난 행이 하나라도
있으면 종료 코드 1이고, 그때는 0050을 배포하지 않는다(그 행과 identity가 같은 다른 행을 기본키가
막지 못한다).

배포된 code-server 안에서 돌린다(배포된 라이브러리와 DSN을 쓴다)::

    docker exec -i kor-travel-weather-dagster-code-server-latest \
        python - < scripts/weather_values_identity_audit.py
    docker exec -i kor-travel-weather-dagster-code-server-latest \
        python - --per-partition 1000 < scripts/weather_values_identity_audit.py

쓰지 않는다(READ ONLY transaction). 파티션마다 ``TABLESAMPLE SYSTEM``으로 블록 일부만 읽는다.
"""

from __future__ import annotations

import argparse
import sys

from kortravelweather.identity_audit import audit_value_ids
from kortravelweather.repository import WeatherRepository
from kortravelweather.settings import WeatherSettings


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="weather_values_identity_audit")
    parser.add_argument("--per-partition", type=int, default=200)
    parser.add_argument("--sample-percent", type=float, default=0.5)
    args = parser.parse_args(argv)
    engine = WeatherRepository(WeatherSettings().database_url).engine
    with engine.connect() as connection, connection.begin():
        results = audit_value_ids(
            connection, per_partition=args.per_partition, sample_percent=args.sample_percent,
        )
    total = sum(item.sampled for item in results)
    bad = sum(item.mismatch_count for item in results)
    for item in results:
        print(f"{item.partition}: sampled={item.sampled} mismatched={item.mismatch_count} "
              f"{item.mismatched or ''}".rstrip())
    print(f"partitions={len(results)} sampled={total} mismatched={bad}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
