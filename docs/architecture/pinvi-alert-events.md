# 공식 기상특보 발표 관측 계약

기존 활성 카드와 별도로 GET /v1/weather/alert-events를 제공한다. 이것은 공식 발표 관측의 이력이며 현재 활성 특보 전체를 확정하는 API가 아니다. 빈 목록·수집 실패·누락·취소로 해제를 만들지 않는다. Pinvi의 사용자·여행·동의·Telegram 발송은 이 저장소가 소유하지 않는다.

## 원천과 식별자

공개 python-kma-api SDK의 request_with_metadata로 WthrWrnInfoService/getPwnCd를 호출한다. 기존 DataGoKR 서비스 키를 사용하고 stnId108을 명시한다. 공식 첨부 지점표에서108은 전국이지만 각 행의 적용 범위는 areaCode로 판단한다.

[공식 서비스와 260601 첨부](https://www.data.go.kr/data/15000415/openapi.do)에 따라 command1/2/3/6/7/8은 발령/해제/연장/정정/변경발표/변경해제다. cancel1은 취소이며 일반 해제가 아니다. warnVar13 열대야와 warnStress2 중대경보도 보존한다. 알 수 없는 값은 unknown이다.

event_id는 정규화한 공식 발표 식별 필드와 취소·발효시각 관측으로 만든다. 페이지 번호·수집 시각·응답 순서·추가 필드가 같은 관측의 ID를 바꾸지 않는다. announcement_id는 동일한 공식 발표 아래의 취소·발효시각 수정 관측을 묶는다. tmSeq는 월별 번호이므로 발표 시각·관서·구역·종류·단계·command를 함께 사용한다.

원천에는 해제와 원래 발령을 연결하는 회차 ID가 없다. occurrence_id는 null이고 correlation_status는 unresolved다. 근접한 이전 발표로 회차를 추정하거나7/8을 최종 발령/해제로 합치지 않는다. 소비자는 여행·공식 발표·알림 의미별 중복 제어를 할 수 있지만, 원천에 없는 경보 회차 연결을 보장하면 안 된다.

## 지역의 검증 범위

namespace는 kr_bjd다. WeatherLocation.region_code의 예보구역 코드나 발행 관서를 BJD로 간주하지 않는다.

기상청 [기상특보구역정보 CSV](https://www.data.go.kr/data/15043573/fileData.do)(260601, 공공누리 제0유형)와 [기상특보 조회서비스 첨부 지점표](https://www.data.go.kr/data/15000415/openapi.do)(261125, 공공누리 제1유형)의 코드와 유효기간을 대조했다. 출처, 변환에 쓴 파일의 SHA-256과 변경 목록은 `src/kortravelweather/reference/alert_areas.json`에 기록한다. 원본과 안내 페이지의 읍면동 목록은 배포하지 않는다.

261125 지점표에는 상위 코드 REG_UP이 없다. 기존 대응표에서 코드·이름·등록기간과 상위 관계가 유지되는 구역만 검증 결과를 이어받는다. 새 코드의 부모를 접두사 또는 동명 지역에서 추정하지 않는다.

전남광주, 인천, 세종, 대전, 파주, 양평, 울릉군과 추자도의 대응은 [예보업무규정](https://www.law.go.kr/행정규칙/예보업무규정)(기상청훈령 제1201호, 2026년 11월 26일) 별표 9의 대상 지역에서 얻는다. 시군구와 읍면동 코드는 [국토교통부 전국 법정동](https://www.data.go.kr/data/15063424/fileData.do)(20260729)과 202605 도로명주소의 이름을 대조한다.

- 전남광주통합특별시는 새 코드와 옛 코드를 같은 구역에 잇는다.
- 인천은 새 구와 옛 구를 모두 받는다. 두 구역에 나뉜 옛 중구는 읍면동까지 있는 코드만 잇는다. 응답의 `bjd_prefixes`는 시도와 시군구 코드까지만 적는다.
- 세종은 시 전체 구역에 잇고 북부와 남부는 일부로 둔다.
- 강화, 옹진, 여수, 신안처럼 일부 섬이나 면을 뺀 구역은 일부로 둔다. 추자도도 제주시의 일부다. 파주는 별표 원문의 동 목록이 끊겨 있어 시 전체 구역까지 일부로 둔다. 강화군은 우도만 걸친 서해5도 구역에 잇지 않는다.

전남·광주의 옛 코드로 발표한 이력은 통합 전 유효한 기간에만 허용한다. 현재 대응을 모른다는 사실은 그 지역에 특보가 없다는 뜻이 아니다.

코드 등록기간과 매핑 근거의 적용기간은 다르다. 현재 매핑을 확인하기 전 시점의 관측은 검증된 과거 관계로 소급하지 않는다. mapping_valid_from과 개별 코드 유효기간을 모두 확인한다. 부분 매핑의 범위를 응답에 항상 명시한다.

2자리 시도·5자리 시군구 집계를 지원한다. 10자리 개별 코드는 두 법정동 원천의 실제 읍면동·리 suffix와 대조한다. 10자리 zero-padding 집계는 명시적으로 시도/시군구로 해석한다. 보존 원천에 없는 개별 코드는 unknown이지, 실제로 존재하지 않는다는 확정 판정이 아니다.

위치를 이을 때는 저장된 값이 10자리 숫자일 때만 법정동 코드로 읽는다. VWorld 도로명 항목에서 온 7자리 도로명 코드처럼 형식이 다르면 시도와 시군구 이름을 쓴다. 10자리이지만 목록에 없는 코드는 이름으로 대신하지 않고 모름으로 둔다. 대응이 없는 위치는 화면에 "특보 확인 불가"로 나온다.

해수욕장, 항구, 섬, 산은 좌표에 주소가 없을 수 있다. 그런 위치는 원천 자료의 주소 첫머리에 적힌 시도와 시군구를 쓴다. 이름이 시군구 하나로 정해지지 않으면 쓰지 않는다. "화성시 송산면"처럼 구가 빠졌거나 "인천 중구 을왕동"처럼 나뉜 옛 시군구는 읍면동으로 지금 시군구가 하나로 정해질 때만 잇는다([읍면동 표](../../src/kortravelweather/reference/district_dongs.json), `scripts/build_district_dongs.py`). 원천에도 주소가 없으면 사람이 확인해 적은 [대응표](../../src/kortravelweather/reference/location_regions.json)를 쓴다. 표를 적을 때보다 좌표가 1km 안팎 넘게 달라졌으면 쓰지 않는다. 가까운 육지 주소로는 짐작하지 않는다. 섬은 가장 가까운 육지가 다른 시군구일 수 있다. 어느 쪽으로 이었는지는 `weather_location_alert_areas.evidence`에 `source_address`나 `reviewed_region`으로 남는다. 원천 주소나 표가 바뀌면 다음 특보 수집 때 반영된다.

대응표에 더할 때는 위치 이름과 좌표가 같은 곳을 가리키는지 먼저 본다. 둘이 어긋나면 적지 않고 원천의 좌표부터 확인한다. 둘 이상의 시군구에 걸치면 적지 않는다.

매핑 재생성은 scripts/build_alert_area_mapping.py에 이전 대응표, 별표 9 한글 파일, 법정동 CSV, 도로명주소 ZIP을 전달한다. 입력 판이 달라지면 구역 차이를 다시 검토한다. 원본 파일은 읽기만 하고 저장소에 넣지 않는다. 패키지는 변환된 reference JSON만 포함한다.

## 위치별 현재 상태와 부분 일치 선택 (#437)

기본값은 `include_partial=false`다. `GET /v1/weather/alert-events`는 이때
`scope_status=verified`인 관측만 기존 모양으로 돌려준다. `include_partial=true`로
조회하면 확인된 일부 구역의 관측도 포함한다. 이 경우 `scope_status=partial`이고
행마다 `scope=exact|partial`을 더한다. 응답 전체의 `mapping_coverage=partial`은
전국 대응표의 한계를 뜻한다. 개별 행의 범위와 구분한다. 두 모드 모두 공식 발표 시각에
유효한 대응만 인정한다. 해제 알림은 이력에 있는 명시적 해제 발표에서만 만든다.

현재 상태는 `/v1/weather/markers`(full·compact), `/v1/weather/locations/{location_id}/latest`,
`/v1/weather/nearby`, `/v1/weather/resolve`와
`POST /v1/service/weather/locations/batch`에서 같은 쿼리 옵션을 받는다.
서비스 상세는 `sections`에 `alerts`를 넣는다. 기본 소비자는 정확히 일치하는 발효 중인
지역 발표를 기존 행 모양으로 받는다. KMA 외 제공처의 위치별 특보는 별도로 읽는다.
지역 발표 수집을 시작한 뒤에는 구역별 상태가 비어 있어도 기존 복제 특보를 쓰지 않는다.

관리자는 명시적으로 선택한다. 확장 응답의 구역별 행은 `area_code`, `area_name`, `scope`,
`event_id`, `issued_at`, `valid_from`, `valid_until`, `alert_state`를 사용한다.
`active`만 발효 중이며 `scheduled`는 발효 예정, `needs_review`는 확인 필요,
`expiry_unconfirmed`는 해제 확인 못 함이다. `alert_context`는 위치별 객체에 둔다.
latest는 `meta`, 서비스 상세는 `alerts` 안에 둔다. `mapping_status=unknown`,
`collection_status=delayed|unavailable`인 빈 목록으로 특보가 없다고 단정하지 않는다.
확장 응답은 최대 세 행이며 `truncated`와 `total_count`로 생략 여부를 표시한다.
해상 특보는 확인하지 않는다.

기본 응답은 일부 구역의 행을 빼지만, 그 구역에 발효 중이거나 발효 예정인 특보가 있으면 빈 목록만 주지 않는다.
확인 필요와 해제 확인 못 함도 끝나지 않은 특보로 본다. 해제됐거나 특보가 없으면 정상적인 빈 목록이다.

- 위치별 현재 상태는 `alert_scope_unverified=true`로 답한다. 확인된 특보 행은 그대로 준다.
- 발표 이력은 `unverified_scope_count`에 구역 수를 더한다. 확인된 발표가 하나도 없으면 `events_complete=false`로 답한다.
  확인된 발표가 함께 있으면 `events_complete`를 바꾸지 않는다. false로 답하면 소비자가 확인된 발표의 알림까지 버리기 때문이다.

PinVi와 Telegram은 일부 지역임을 명시할 수 있게 될 때까지 기본값을 쓴다.

OpenAPI의 기본 200 응답과 `x-compact-schema`는 기존 소비자가 사용한다.
선택 응답은 200의 `x-include-partial-schema`와 `x-compact-include-partial-schema`를 따른다.

## 조회와 최신성

bjd_code는 필수다. since는 timezone-aware 최초 관측 시각 기준이며 기본 최근3일, 최대31일 이내다. 발표 시각만으로 영구 cursor를 전진하면 늦게 관측된 정정·취소를 놓칠 수 있으므로 구간을 겹쳐 조회하고 안정적인 ID로 중복을 막는다.

- region_status는 입력 코드의 확인 여부다. mapping_coverage는 partial이며 완전한 전국 적용 범위를 뜻하지 않는다.
- mapping_valid_from 이전 또는 코드 유효기간 밖 관측은 알림용 verified 이벤트에서 빠지고 unverified_scope_count에 표시한다.
- collection_status·last_attempt_at·last_success_at·last_error_code는 성공적인 빈 목록과 미수집/실패를 구분한다.
- fresh는 최근15분 내 성공과 최신 실행의 상태를 확인한다. 최신 실패 또는 오래된 성공은 fresh=false다.
- events_complete=false는 5000행 조회 상한을 넘겼거나, 기본 응답에서 빠진 일부 구역에 특보가 있다는 뜻이다. 소비자는 이를 완전한 결과로 사용하면 안 된다.
- absence_is_clear는 항상 false다. 해제 알림은 명시적 release 관측만으로 판단한다.
- retained_since는 지원 보존 경계이며 history_available_since는 실제 성공 이력이 시작된 시각이다. DB가 그 이전부터 수집했다는 뜻이 아니다.

공개 DTO는 원천 payload·요청 URL·credential·운영 오류 원문을 내보내지 않는다. source_record_key는 원천 추적용 식별자다.

## 수집과 보존

kma_regional_alert_events_job을5분마다 실행한다. 기존 활성 카드의 hourly 작업과 WeatherValue export 계약은 유지한다. 공개 SDK가 조회·인증·응답 오류 처리를 소유한다.

이전 실행이 대기·진행 중이면 tick을 합친다(common coalescing_schedule). 같은 오류 코드로3회 이상 연속 실패하면 다음 실행까지 간격을10·20·40분, 최대60분으로 늘리고, 늘린 간격마다 한 번은 실행하여 회복하면 바로5분 주기로 돌아온다. 실패 상태를 읽지 못하면 실행을 막지 않는다. 느린 조회도 같다: 조회 transaction의 lock·statement 대기를3초로 묶고 평가는 연결·네트워크 정지를 포함해 최대15초만 기다린다(schedule gRPC 평가 상한60초 안). 넘으면 tick 로그 ALERT_BREAKER_STATE_UNAVAILABLE을 남기고 실행을 요청한다. 상한을 넘긴 조회 thread는 하나만 남고, 그동안의 평가는 기다리지 않고 바로 실행을 요청한다. 조회용 연결 pool은 code-server 프로세스에서 DSN마다 한 번 만들어 재사용하며 create_schema(trigger DROP/CREATE)를 하지 않는다. 지문은 weather_sync_runs.error의 고정 코드다. 차단 상태는 gauge와 Prometheus 경보(docs/architecture/observability.md)로 남는다.

KST 기준 3일 전부터 오늘까지 나흘치를 pageNo=1, numOfRows=10000으로 한 번에 받는다. 발표 시각이 같은 행의 정렬이 고정되지 않아 페이지를 나누면 일부가 반복되고 다른 행이 빠진다. 2026-12-29에 12월 25~28일을 조회한 결과 원천이 numOfRows=10000을 그대로 반환했고 1,042행이 날짜별 411·296·262·73행과 중복 횟수까지 일치했다.

나흘 총합이 10,000행을 초과하거나 응답 행 수와 totalCount가 다르면 기존 게시본을 유지한다. 8MiB 크기 제한과 빈 응답 처리 규칙도 유지한다. 단일 요청으로 페이지 경계 누락을 방지하며 원천 자체의 누락까지 보장하지 않는다.

받은 행은 event_id로 묶는다. 모든 원천 필드가 같은 반복 행은 하나만 게시한다. 같은 event_id인데 원천 필드가 하나라도 다른 행은 어느 쪽이 맞는지 원천만으로 정할 수 없으므로 그 event_id의 행 전부를 게시하지 않고 원천 기록 payload의 quarantined에 원문 그대로 남긴다(격리). 나머지 관측은 정상 게시한다. 격리 행이 max(10, 행 수×5%)를 넘으면 원천 응답 자체를 믿을 수 없다고 보고 ALERT_QUARANTINE_LIMIT로 실패하며 아무것도 게시하지 않는다. 2026-11-18..24 운영 관측의 격리 대상은 당진(L1031200)이 원천에 지역명 두 개(당진시·당진군)로 같은 관측을 두 행씩 내는 경우였다. 이 동안 당진의 해당 관측은 게시되지 않으며 성공 run metadata의 quarantined_area_codes와 경고 collection_warning=ALERT_ROWS_QUARANTINED로 드러난다.

응답을 받은 후 원천 canonical key·이벤트·run-source 연결과 성공 종결을 같은 짧은 transaction으로 게시한다. 실행 행을 잠그고 running 소유권을 다시 확인하여 회수된 실행이 뒤늦게 게시하지 못한다. 시작 결과를 기다리는 중 취소돼도 DB thread의 결과를 회수하여 실행을 취소 상태로 닫는다. 한 관측은 최초 관측 시각과 원천 연결을 유지한다.

조회 기간은 31일이다. 열린 상태를 재구성할 근거와 삭제로 인해 접기 결과가 바뀔 관측은 정리 대상에서 제외한다. 기존 정리 작업에서 오래된 이벤트를 지운 뒤 어떤 이벤트도 참조하지 않는 원천만 정리한다. 기존 fact/run-source 참조 보호도 유지한다. 특보 cleanup은 종결 SQL의 lock/statement 대기를 각각5초로 제한하고 더 엄격한 기존 session 설정은 유지한다. DB 종결 실패는 고정 로그와 ktw_alert_cleanup_failures_total의 terminalize stage로 알리고 기존 lease/orchestrator 회수에 맡긴다. client_close 장애는 같은 지표의 별도 stage로 기록하며5초 정리 상한을 둔다. 정리 장애가 원래 취소·정제 오류·이미 커밋된 성공을 덮지 않는다. 같은 원천을 재조회한 시각으로 데이터의 최초 관측 시각을 덮지 않는다. source의 최초 fetched_at을 수집 성공 최신성으로 오용하지 않는다.

## 오류 분류와 검증

응답 메타데이터·행 수 불일치·상한·격리 상한 초과, 인증 거절·요청 한도·제공자 장애·전체 시간 초과·실행 소유권 상실을 고정된 안전한 오류 코드로 남긴다. 여러 페이지 수집 시절의 ALERT_PAGE_TOTAL_CHANGED·ALERT_PAGE_DUPLICATE·ALERT_FIRST_PAGE_CHANGED는 과거 실행 기록을 설명하기 위해 분류에 남아 있다. 원문 URL이나 인증키를 예외 chain과 공개 API에 보관하지 않는다. 관리자 수집 실행 화면은 이 작업의 원인을 한국어 설명과 코드로 표시하며, 알 수 없는 원문 오류는 그대로 노출하지 않는다.

WSL에서 소유 Postgres와 실제 공개 SDK의 소유 HTTP fixture를 사용한다. 원천 의미·지역 매핑·게시 원자성·원천 GC·취소/회수·페이지 완결성·공개 HTTP 계약을 검증한다. 최종 전체 검증과 두 전문 적대 리뷰·정확 HEAD CI를 마친 뒤 owner PR을 병합하고 소비자가 실제 병합 계약을 동기화한다. 운영 접근·배포·시험은 하지 않으며 최종 운영 테스트는 Claude Code 담당이다.
