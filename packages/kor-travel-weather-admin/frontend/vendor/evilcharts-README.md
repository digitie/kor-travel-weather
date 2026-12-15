# 기온 선 차트의 출처

[공식 EvilCharts](https://github.com/legions-developer/evilcharts)에서 파생된
`@kor-travel/ui/echarts-line-chart`를 `components/weather-temperature-chart.tsx`에서 사용한다.
선 차트와 보조 모듈은 Common에서 관리하고 앱은 Apache ECharts와 Motion을 제공한다.

- [도입 원장](evilcharts-echarts.json)의 `shared_line_chart`에 공용 구현의 출처와 라이선스를 기록했다. `historical_files`에는 이전 설치본 여섯 개의 경로와 원본·설치본 SHA-256을 보존한다.
- [Gurbinder의 MIT 원문](evilcharts-LICENSE)과 공용 패키지의 고지를 유지한다. 현재 패키지의 배포 지문은 [Common 산출물 원장](../common-artifacts.json)을 따른다.
- 앱은 그래프를 표시할 때만 차트를 불러온다. 0℃와 영하를 보존하고 단위 불일치·누락·2시간 초과 공백을 선으로 잇지 않는다. 시간별 수치 표와 로딩·미제공 상태도 유지한다.
