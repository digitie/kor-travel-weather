## 2026-12-23 — export 사전 구성 제거와 OpenWeatherMap 예보 시각 조정

- 소유자 결정으로 export 사전 구성을 없앴다: `weather_export_prebuild` 일정과 job(:23·:38), `KOR_TRAVEL_WEATHER_SERVICE_EXPORT_PREBUILD_ENABLED`, reader와 API의 읽기 갈래, 응답 header `x-export-prebuilt*`, 지표 `ktw_export_prebuilt_*`, 배포 때 한 번 돌리던 hook, 우선순위·예약 슬롯 예외. 다른 저장소 여덟 곳의 main에서 이 페이지를 부르는 코드를 찾지 못했다. export API는 그대로다.
- 표 두 개는 남겼다. 같은 배포에서 지우면 이전 이미지로 되돌릴 수 없어, 다음 배포의 `W-EXPORT-PREBUILT-DROP-20261223`으로 나눴다.
- `openweathermap` 예보를 0시부터 3시간마다 :57로 옮겼다(소유자 승인, common #321). 단기예보와의 간격이 18분에서 78분이 된다. 하루 8회는 같다.
- 초단기실황의 제공 지연값(라이브러리 40분, 가이드 10분)은 고치지 않았다. 라이브러리가 `:40` 전에는 늘 한 시간 전 자료를 요청해서 운영 기록으로는 확인할 수 없다. `W-NOWCAST-DELAY-20261223`에 남겼다.
- 다음: 배포한 뒤 하루치 run으로 `W-OWM-FORECAST-SLOT-20261223`을 확인한다.
