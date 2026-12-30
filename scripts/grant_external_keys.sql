-- 0073 적용 후 DB 소유자와 실행 역할이 다를 때만 사용한다.
-- psql 변수는 이미 존재하는 역할 이름이다. 로그인·비밀번호·역할 상속은 바꾸지 않는다.
\set ON_ERROR_STOP on
BEGIN;
GRANT SELECT, INSERT, UPDATE ON
    weather_public_api_keys,
    weather_public_api_keys_counters,
    weather_public_api_keys_usage
    TO :"api_role";
GRANT INSERT ON weather_admin_audit_events TO :"api_role";
GRANT SELECT (day), DELETE ON weather_public_api_keys_usage TO :"retention_role";
COMMIT;
