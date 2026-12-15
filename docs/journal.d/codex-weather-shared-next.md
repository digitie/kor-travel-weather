## 2026-12-16 — Common 1.3.0 관리자 화면과 요청 검증 통합

- [Common #213](https://github.com/digitie/kor-travel-common/pull/213)의 섹션 카드, 실패 알림 쪽 이동, 비밀번호 확인과 요청 출처 검증을 Weather에 연결했다. 타일 오류는 식별자만 보관하고 군집 확대 시 공용 함수를 통해 지도 캔버스로 초점을 옮긴다.
- Weather의 인증 제한, 세션과 권한, 지도 색상, 관측 지점 수와 겹침 방지 정책을 유지한다. 데이터 수집과 운영 설정은 변경하지 않는다.
- Common 후보 `74d99ae`의 Python 소스와 UI 산출물을 사용해 출처 설정 10건과 관리자 단위 시험 549건을 확인했다. 변경한 Python 파일의 Ruff와 관리자 TypeScript, ESLint, React Doctor를 통과했다.
- 기존 고정본에는 새 모듈이 없다. PR 중간 커밋의 Python CI는 `kortravelcommon.origins`를 찾지 못했다. PostgreSQL 통합 시험과 브라우저 시험, 앱 빌드는 이번 격리 검증에 포함하지 않았다.
- 다음: 정식 패키지와 정책을 고정한 뒤 CI와 관리자 브라우저 시험에서 카드 제목, 실패 필터, 타일 복구와 군집 포커스를 다시 확인한다.
