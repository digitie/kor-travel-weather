#!/usr/bin/env bash
# 승인한 소스의 scripts 구조를 유지해 교체 대상 밖에 두고 단계별로 호출한다.
# pause 뒤 교체 직전에 check, 교체 결과를 확인한 뒤 restore를 따로 실행한다.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
case "${1:-}" in
  status|check|restore) ;;
  pause) shift; set -- pause --long-first --timeout 600 "$@" ;;
  *) echo "usage: $0 status|pause|check|restore [options]" >&2; exit 2 ;;
esac

# argparse의 긴 옵션 축약과 --이름=값도 검사한다. 위치·컨테이너·접속 대상은 인자로 받지 않는다.
for arg in "$@"; do
  case "${arg%%=*}" in
    --state|--expect-stopped|--long-first|--long-timeout|--short-max-minutes|--keep) ;;
    --settle|--interval|--max-age-hours|--timeout|--help) ;;
    --expect-removed|--expect-added|--expect-lowered|--turn-on|--leave-off) ;;
    --*) echo "지원하지 않는 배포 옵션입니다." >&2; exit 2 ;;
  esac
done

# 앱 범위는 고정한다. 원래 꺼진 이름과 교체할 이름은 매번 확인해 넘긴다.
exec python3 -EsB "$here/_common/dagster_quiesce.py" \
  --location kortravelweather_dagster.definitions --code-server kor-travel-weather-dagster-code-server-latest "$@"
