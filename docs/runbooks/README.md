# Runbooks

- [docker-app](docker-app.md): local/production startup order
- [dagster-recovery](dagster-recovery.md): Dagster 실패·정지 복구
- [detail-state-valkey](detail-state-valkey.md): 상세 상태 Valkey 기동·env·장애 대응(ADR-107)
- [location-alerts](location-alerts.md): 일부 지점의 값이 오지 않을 때(지점 경보 세 개)의 확인 순서
- [current-values-bloat](current-values-bloat.md): 현재값 포인터 색인 비대 정리(`REINDEX CONCURRENTLY`)·남은 색인 결정
- [weather-retention-catch-up](weather-retention-catch-up.md): 보존 정리 연기 뒤 배포 직후 따라잡기 run·확인
- [odroid-deploy-drain](odroid-deploy-drain.md): odroid 배포 때 일정을 멈추고 되살리는 순서(특보 유지)·CPU 비중
- [common-ui-web-release-20261111](common-ui-web-release-20261111.md): 공통 UI 전환 뒤 웹 단독 배포
- [dev-environment](../dev-environment.md): local package commands
- [kma-weather-etl](../etl/kma-weather-etl.md): failed run diagnosis
