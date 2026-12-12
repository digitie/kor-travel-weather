#!/bin/bash
# 재수집 확인 측정 순서(WSL). 사용: run.sh collect | run.sh lookup <label> <src 뿌리> | run.sh ingest <label> <src 뿌리>
# lookup은 매번 서버를 다시 띄우고 OS cache를 비운 뒤(차가운 기본키·heap) 잰다.
# 환경: URL(측정 DB), CONTAINER(서버 container), SAMPLES(묶음 JSON 경로).
set -e
URL=${URL:-postgresql+psycopg://weather:weather@127.0.0.1:15443/weather_bench}
CONTAINER=${CONTAINER:-w3-pg-bench}
SAMPLES=${SAMPLES:-samples.json}
HERE=$(cd "$(dirname "$0")" && pwd)
cold() {
  docker restart "$CONTAINER" >/dev/null
  sync; echo 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null
  for _ in $(seq 1 60); do
    docker exec "$CONTAINER" sh -c 'psql -U "$POSTGRES_USER" -p "${PGPORT:-15443}" -d "$POSTGRES_DB" -Atc "select 1"' >/dev/null 2>&1 && break
    sleep 1
  done
  sleep 2
}
case "$1" in
  collect) PYTHONPATH=$HERE/../../src python "$HERE/bench.py" "$URL" collect --samples "$SAMPLES" --iterations "${ITER:-30}" ;;
  lookup) cold; PYTHONPATH=$3/src python "$HERE/bench.py" "$URL" lookup --label "$2" --samples "$SAMPLES" ;;
  ingest) PYTHONPATH=$3/src python "$HERE/bench.py" "$URL" ingest --label "$2" --iterations "${ITER:-20}" --seed "${SEED:-7}" ;;
esac
