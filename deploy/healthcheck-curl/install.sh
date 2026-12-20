#!/bin/sh
# H1: Compose healthcheck이 점검마다 Node를 띄우지 않고 exec로 부르는 curl을 Debian(trixie-slim) runner 이미지에 넣는다.
# Common frontend guard(check_node_toolchain)는 Node Dockerfile의 RUN을 npm/npx와 몇 data 명령으로만 받으므로
# OS 패키지 설치는 이 정적 스크립트로 한다(guard가 정적 sh 스크립트를 받는 경로). npm은 쓰지 않는다.
# probe는 loopback http만 부르므로 ca-certificates(Recommends)는 받지 않는다. apt 목록은 같은 단계에서 지운다.
set -eu
apt-get update
apt-get install --no-install-recommends -y curl
rm -rf /var/lib/apt/lists/*
curl --version >/dev/null
