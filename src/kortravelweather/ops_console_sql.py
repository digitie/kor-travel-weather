# ruff: noqa: E501  -- 생성된 SQL 문장은 줄을 나누지 않는다.
"""생성 파일 — 손으로 고치지 않는다. `scripts/gen_ops_console_sql.py`가 만든다.

kor-travel-common `kortravelcommon.ops.events.ledger_upgrade_sql`·`ops.store.store_upgrade_sql`
출력을 weather 설정(`ops_console.py`)으로 렌더한 **현재** DDL이다. fresh init(`ktwctl init-db`·
시험의 `create_schema`)이 쓴다. alembic revision은 자기 문장을 따로 얼린다
(`0059_ops_console_ledger`). `CREATE SCHEMA`는 생성기가 하지 않는다 — 호출자가 먼저 만든다.
"""

from __future__ import annotations

__all__ = ["OPS_CONSOLE_DOWNGRADE_SQL", "OPS_CONSOLE_UPGRADE_SQL"]

OPS_CONSOLE_UPGRADE_SQL: tuple[str, ...] = (
    """CREATE TABLE ops_console.ops_event (
  seq        bigint      PRIMARY KEY,
  topic      text        NOT NULL,
  key        text        NOT NULL,
  kind       text        NOT NULL,
  data       jsonb       NOT NULL,
  data_ref   text        NULL,
  dedupe_key text        NULL,
  created_at timestamptz NOT NULL,
  CONSTRAINT ops_event_dedupe_key_key UNIQUE (dedupe_key),
  CONSTRAINT ops_event_data_size CHECK (octet_length(data::text) <= 65536)
)""",
    """CREATE INDEX ops_event_topic_seq_idx ON ops_console.ops_event (topic, seq)""",
    """CREATE SEQUENCE ops_console.ops_event_seq AS bigint MINVALUE 1 START 1 CACHE 1 NO CYCLE""",
    """CREATE TABLE ops_console.ops_event_watermark (
  id             smallint PRIMARY KEY CHECK (id = 1),
  purged_through bigint   NOT NULL CHECK (purged_through >= 0),
  ledger_id      uuid     NOT NULL
)""",
    """INSERT INTO ops_console.ops_event_watermark (id, purged_through, ledger_id) VALUES (1, 0, gen_random_uuid())""",
    """CREATE TABLE ops_console.ops_event_pending (
  txid       bigint NOT NULL,
  ord        bigint GENERATED ALWAYS AS IDENTITY,
  topic      text   NOT NULL,
  key        text   NOT NULL,
  kind       text   NOT NULL,
  data       jsonb  NOT NULL,
  data_ref   text   NULL,
  dedupe_key text   NULL,
  PRIMARY KEY (txid, ord)
) WITH (autovacuum_vacuum_scale_factor = 0.0, autovacuum_vacuum_threshold = 500, autovacuum_vacuum_cost_limit = 2000, autovacuum_vacuum_cost_delay = 0)""",
    """CREATE TABLE ops_console.ops_event_txmark (
  txid          bigint   PRIMARY KEY,
  requeue_count smallint NOT NULL DEFAULT 0
) WITH (autovacuum_vacuum_scale_factor = 0.0, autovacuum_vacuum_threshold = 500, autovacuum_vacuum_cost_limit = 2000, autovacuum_vacuum_cost_delay = 0)""",
    """CREATE TABLE ops_console.ops_live_ticket_claim (
  nonce_sha256 bytea       PRIMARY KEY,
  expires_at   timestamptz NOT NULL
)""",
    """CREATE INDEX ops_live_ticket_claim_expires_idx ON ops_console.ops_live_ticket_claim (expires_at)""",
    """CREATE TABLE ops_console.ops_bridge_state (
  id                 smallint    PRIMARY KEY CHECK (id = 1),
  epoch              bigint      NOT NULL DEFAULT 0,
  leader             text        NULL,
  runs_updated_after double precision NULL,
  updated_at         timestamptz NOT NULL DEFAULT now()
)""",
    """INSERT INTO ops_console.ops_bridge_state (id) VALUES (1)""",
    """CREATE TABLE ops_console.ops_bridge_run (
  run_id      text             PRIMARY KEY,
  job_key     text             NOT NULL,
  status      text             NOT NULL,
  update_time double precision NULL,
  log_cursor  text             NULL,
  finished    boolean          NOT NULL DEFAULT false,
  updated_at  timestamptz      NOT NULL DEFAULT now()
)""",
    """CREATE INDEX ops_bridge_run_open_idx ON ops_console.ops_bridge_run (run_id) WHERE NOT finished""",
    """CREATE FUNCTION ops_console.emit_event(
  p_topic text, p_key text, p_kind text, p_data jsonb,
  p_dedupe_key text DEFAULT NULL, p_data_ref text DEFAULT NULL
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  v_txid bigint := pg_catalog.pg_current_xact_id()::text::bigint;
  v_bytes integer;
  v_data jsonb := p_data;
BEGIN
  IF p_topic IS NULL OR p_key IS NULL OR p_kind IS NULL OR p_data IS NULL THEN
    RAISE EXCEPTION 'emit_event: topic·key·kind·data는 null일 수 없습니다'
      USING ERRCODE = 'null_value_not_allowed';
  END IF;
  v_bytes := pg_catalog.octet_length(p_data::text);
  IF v_bytes > 65536 THEN
    v_data := pg_catalog.jsonb_build_object('truncated', true, 'bytes', v_bytes);
  END IF;
  INSERT INTO ops_console.ops_event_pending (txid, topic, key, kind, data, data_ref, dedupe_key)
  VALUES (v_txid, p_topic, p_key, p_kind, v_data, p_data_ref, p_dedupe_key);
  INSERT INTO ops_console.ops_event_txmark (txid) VALUES (v_txid) ON CONFLICT (txid) DO NOTHING;
END
$fn$""",
    """CREATE FUNCTION ops_console.ops_event_apply() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  v_constraint text;
  r record;
BEGIN
  -- 두 번 자신을 deferred 줄 맨 뒤로 미룬다: 한 번만 미루는 다른 deferred trigger가 먼저 끝난다.
  IF NEW.requeue_count < 2 THEN
    UPDATE ops_console.ops_event_txmark SET requeue_count = requeue_count + 1 WHERE txid = NEW.txid;
    RETURN NULL;
  END IF;
  PERFORM pg_catalog.set_config('lock_timeout', '30s', true);
  PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
  PERFORM pg_catalog.pg_advisory_xact_lock(1263993008, 1);
  IF pg_catalog.current_setting('transaction_isolation') = 'read committed' THEN
    INSERT INTO ops_console.ops_event (seq, topic, key, kind, data, data_ref, dedupe_key, created_at)
    SELECT pg_catalog.nextval('ops_console.ops_event_seq'), q.topic, q.key, q.kind, q.data, q.data_ref,
           q.dedupe_key, pg_catalog.clock_timestamp()
    FROM (SELECT p.topic, p.key, p.kind, p.data, p.data_ref, p.dedupe_key
          FROM ops_console.ops_event_pending p WHERE p.txid = NEW.txid ORDER BY p.ord) q
    ON CONFLICT (dedupe_key) DO NOTHING;
  ELSE
    BEGIN
      INSERT INTO ops_console.ops_event (seq, topic, key, kind, data, data_ref, dedupe_key, created_at)
      SELECT pg_catalog.nextval('ops_console.ops_event_seq'), q.topic, q.key, q.kind, q.data, q.data_ref,
             q.dedupe_key, pg_catalog.clock_timestamp()
      FROM (SELECT p.topic, p.key, p.kind, p.data, p.data_ref, p.dedupe_key
            FROM ops_console.ops_event_pending p
            WHERE p.txid = NEW.txid
              AND (p.dedupe_key IS NULL OR NOT EXISTS (
                     SELECT 1 FROM ops_console.ops_event e WHERE e.dedupe_key = p.dedupe_key))
            ORDER BY p.ord) q;
    EXCEPTION WHEN unique_violation THEN
      GET STACKED DIAGNOSTICS v_constraint = CONSTRAINT_NAME;
      IF v_constraint IS DISTINCT FROM 'ops_event_dedupe_key_key' THEN
        RAISE;
      END IF;
      -- 드문 fallback: 내 snapshot에 안 보이는 commit된 충돌. 행 단위로 다시 넣는다.
      FOR r IN SELECT p.topic, p.key, p.kind, p.data, p.data_ref, p.dedupe_key
               FROM ops_console.ops_event_pending p WHERE p.txid = NEW.txid ORDER BY p.ord LOOP
        BEGIN
          INSERT INTO ops_console.ops_event (seq, topic, key, kind, data, data_ref, dedupe_key, created_at)
          VALUES (pg_catalog.nextval('ops_console.ops_event_seq'), r.topic, r.key, r.kind, r.data,
                  r.data_ref, r.dedupe_key, pg_catalog.clock_timestamp());
        EXCEPTION WHEN unique_violation THEN
          GET STACKED DIAGNOSTICS v_constraint = CONSTRAINT_NAME;
          IF v_constraint IS DISTINCT FROM 'ops_event_dedupe_key_key' THEN
            RAISE;
          END IF;
        END;
      END LOOP;
    END;
  END IF;
  DELETE FROM ops_console.ops_event_pending WHERE txid = NEW.txid;
  DELETE FROM ops_console.ops_event_txmark WHERE txid = NEW.txid;
  RETURN NULL;
END
$fn$""",
    """CREATE CONSTRAINT TRIGGER ops_event_txmark_apply
  AFTER INSERT OR UPDATE ON ops_console.ops_event_txmark
  DEFERRABLE INITIALLY DEFERRED
  FOR EACH ROW EXECUTE FUNCTION ops_console.ops_event_apply()""",
    """CREATE FUNCTION ops_console.ops_event_advance_watermark(p_keep interval) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  v_w bigint;
  v_now bigint;
BEGIN
  -- 보존 하한 1시간: runtime 역할이 음수·0 보존으로 원장 전체를 지우지 못하게 한다.
  SELECT pg_catalog.max(seq) INTO v_w FROM ops_console.ops_event
  WHERE created_at < pg_catalog.now() - GREATEST(p_keep, interval '1 hour');
  UPDATE ops_console.ops_event_watermark
     SET purged_through = GREATEST(purged_through, COALESCE(v_w, 0))
   WHERE id = 1
  RETURNING purged_through INTO v_now;
  RETURN v_now;
END
$fn$""",
    """CREATE FUNCTION ops_console.ops_event_delete_purged(p_batch integer) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
  v_n integer;
BEGIN
  DELETE FROM ops_console.ops_event WHERE seq IN (
    SELECT e.seq FROM ops_console.ops_event e
    WHERE e.seq <= (SELECT w.purged_through FROM ops_console.ops_event_watermark w WHERE w.id = 1)
    ORDER BY e.seq LIMIT GREATEST(p_batch, 1));
  GET DIAGNOSTICS v_n = ROW_COUNT;
  RETURN v_n;
END
$fn$""",
    """REVOKE ALL ON TABLE ops_console.ops_event FROM PUBLIC""",
    """REVOKE ALL ON TABLE ops_console.ops_event_watermark FROM PUBLIC""",
    """REVOKE ALL ON TABLE ops_console.ops_event_pending FROM PUBLIC""",
    """REVOKE ALL ON TABLE ops_console.ops_event_txmark FROM PUBLIC""",
    """REVOKE ALL ON TABLE ops_console.ops_live_ticket_claim FROM PUBLIC""",
    """REVOKE ALL ON TABLE ops_console.ops_bridge_state FROM PUBLIC""",
    """REVOKE ALL ON TABLE ops_console.ops_bridge_run FROM PUBLIC""",
    """REVOKE ALL ON SEQUENCE ops_console.ops_event_seq FROM PUBLIC""",
    """REVOKE ALL ON FUNCTION ops_console.emit_event(text, text, text, jsonb, text, text) FROM PUBLIC""",
    """REVOKE ALL ON FUNCTION ops_console.ops_event_apply() FROM PUBLIC""",
    """REVOKE ALL ON FUNCTION ops_console.ops_event_advance_watermark(interval) FROM PUBLIC""",
    """REVOKE ALL ON FUNCTION ops_console.ops_event_delete_purged(integer) FROM PUBLIC""",
    """CREATE TABLE ops_console.ops_action (
  id                  bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  actor               text        NOT NULL,
  action_id           uuid        NOT NULL,
  action              text        NOT NULL,
  target_kind         text        NOT NULL,
  target_id           text        NOT NULL,
  tier                smallint    NOT NULL CHECK (tier BETWEEN 0 AND 3),
  reason              text        NULL,
  params              jsonb       NOT NULL DEFAULT '{}'::jsonb,
  dry_run             boolean     NOT NULL DEFAULT false,
  request_fingerprint text        NOT NULL,
  request_id          text        NULL,
  state               text        NOT NULL CHECK (state IN ('in_progress', 'done')),
  result              text        NULL
                      CHECK (result IN ('accepted', 'unchanged', 'blocked', 'unknown')),
  http_status         smallint    NULL,
  effect              jsonb       NULL,
  reason_code         text        NULL,
  lease_until         timestamptz NULL,
  attempt             smallint    NOT NULL DEFAULT 1 CHECK (attempt >= 1),
  attempt_token       uuid        NULL,
  recovered_request_id text       NULL,
  resolved_by         text        NULL
                      CONSTRAINT ops_action_resolved_by_check
                      CHECK (resolved_by IN ('requery', 'operator')),
  resolved_request_id text        NULL,
  resolution_actor    text        NULL,
  resolution_reason   text        NULL,
  created_at          timestamptz NOT NULL DEFAULT now(),
  updated_at          timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT ops_action_actor_key UNIQUE (actor, action_id),
  CONSTRAINT ops_action_done_has_result CHECK (state <> 'done' OR result IS NOT NULL),
  CONSTRAINT ops_action_in_progress_shape CHECK (
    state <> 'in_progress'
    OR (result IS NULL AND lease_until IS NOT NULL AND attempt_token IS NOT NULL)),
  CONSTRAINT ops_action_http_status CHECK (http_status IS NULL OR http_status BETWEEN 200 AND 599),
  CONSTRAINT ops_action_operator_resolution CHECK (
    (resolved_by IS NOT DISTINCT FROM 'operator') = (resolution_actor IS NOT NULL)
    AND (resolution_reason IS NULL OR resolved_by = 'operator'))
)""",
    """CREATE INDEX ops_action_created_idx ON ops_console.ops_action (created_at)""",
    """CREATE INDEX ops_action_target_idx ON ops_console.ops_action (target_kind, target_id, created_at DESC, id DESC)""",
    """CREATE OR REPLACE FUNCTION ops_console.ops_action_guard() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $fn$
BEGIN
  IF TG_OP = 'DELETE' THEN
    -- 첫 시도의 진행 중 거절만(lease 안 — 만료된 시도는 효과가 있었을 수 있다)
    IF OLD.state = 'in_progress' AND OLD.attempt = 1 AND OLD.lease_until >= pg_catalog.now() THEN
      RETURN OLD;
    END IF;
    IF OLD.state = 'done' AND ((false) OR pg_catalog.pg_has_role(
         current_user, (SELECT c.relowner FROM pg_catalog.pg_class c WHERE c.oid = TG_RELID),
         'MEMBER')) THEN
      RETURN OLD;  -- 보존 삭제(purge_older_than)는 정비 역할만
    END IF;
    RAISE EXCEPTION 'ops_action: 완료된 감사 행은 지울 수 없다'
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  -- 확정 표시(재조회·운영자)는 unknown → 확정 전이에서만 붙는다(위조·떼기 금지).
  IF (NEW.resolved_by IS DISTINCT FROM OLD.resolved_by
      OR NEW.resolved_request_id IS DISTINCT FROM OLD.resolved_request_id
      OR NEW.resolution_actor IS DISTINCT FROM OLD.resolution_actor
      OR NEW.resolution_reason IS DISTINCT FROM OLD.resolution_reason)
     AND NOT (OLD.state = 'done' AND OLD.result = 'unknown' AND NEW.state = 'done'
              AND NEW.result IS DISTINCT FROM 'unknown'
              AND NEW.resolved_by IN ('requery', 'operator')) THEN
    RAISE EXCEPTION 'ops_action: 확정 표시는 unknown 확정에서만 바꿀 수 있다'
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  -- 정비 역할(표 소유자 아님)은 purge 전 lease 만료 시도를 unknown(202)으로 확정하는 것만 한다.
  IF (false) AND NOT pg_catalog.pg_has_role(current_user,
       (SELECT c.relowner FROM pg_catalog.pg_class c WHERE c.oid = TG_RELID), 'MEMBER') THEN
    IF OLD.state = 'in_progress' AND OLD.lease_until < pg_catalog.now()
       AND NEW.state = 'done' AND NEW.result = 'unknown' AND NEW.http_status = 202
       AND NEW.attempt = OLD.attempt AND NEW.attempt_token IS NOT DISTINCT FROM OLD.attempt_token
       AND NEW.effect IS NOT DISTINCT FROM OLD.effect
       AND NEW.reason_code IS NOT DISTINCT FROM OLD.reason_code THEN
      RETURN NEW;
    END IF;
    RAISE EXCEPTION 'ops_action: 정비 역할은 만료 시도의 unknown 확정만 할 수 있다'
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  -- 같은 시도 안의 전이(renew·완료·lease 만료 확정·같은 시도의 늦은 확정): 시도·토큰 고정
  IF NEW.attempt = OLD.attempt AND NEW.attempt_token IS NOT DISTINCT FROM OLD.attempt_token
     AND ((OLD.state = 'in_progress' AND NEW.state = 'done')
          OR (OLD.state = 'in_progress' AND NEW.state = 'in_progress'
              AND OLD.lease_until >= pg_catalog.now())  -- 만료된 lease는 되살리지 않는다
          OR (OLD.state = 'done' AND OLD.result = 'unknown' AND NEW.state = 'done')) THEN
    RETURN NEW;
  END IF;
  -- recover: unknown → 새 시도(시도 +1, 새 토큰)
  IF OLD.state = 'done' AND OLD.result = 'unknown' AND NEW.state = 'in_progress'
     AND NEW.attempt = OLD.attempt + 1
     AND NEW.attempt_token IS DISTINCT FROM OLD.attempt_token THEN
    RETURN NEW;
  END IF;
  RAISE EXCEPTION 'ops_action: 허용되지 않는 상태 전이 % → %', OLD.state, NEW.state
    USING ERRCODE = 'insufficient_privilege';
END
$fn$""",
    """CREATE TRIGGER ops_action_guard BEFORE UPDATE OR DELETE ON ops_console.ops_action
  FOR EACH ROW EXECUTE FUNCTION ops_console.ops_action_guard()""",
    """CREATE INDEX ops_action_request_idx ON ops_console.ops_action (request_id) WHERE request_id IS NOT NULL""",
    """CREATE TABLE ops_console.ops_log (
  log_id     text        PRIMARY KEY,
  at         timestamptz NOT NULL,
  level      text        NOT NULL
             CHECK (level IN ('DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL')),
  logger     text        NOT NULL,
  event      text        NULL,
  message    text        NOT NULL,
  request_id text        NULL,
  run_id     text        NULL,
  actor      text        NULL,
  detail     jsonb       NOT NULL DEFAULT '{}'::jsonb
)""",
    """CREATE INDEX ops_log_at_idx ON ops_console.ops_log (at)""",
    """CREATE INDEX ops_log_request_idx ON ops_console.ops_log (request_id) WHERE request_id IS NOT NULL""",
    """CREATE TABLE ops_console.ops_request_log (
  request_log_id text     PRIMARY KEY,
  request_id  text        NOT NULL,
  at          timestamptz NOT NULL,
  method      text        NOT NULL,
  route       text        NOT NULL,
  status      smallint    NOT NULL,
  duration_ms integer     NOT NULL CHECK (duration_ms >= 0),
  actor       text        NULL,
  client      text        NULL,
  bytes_out   bigint      NULL,
  error_code  text        NULL
)""",
    """CREATE INDEX ops_request_log_at_idx ON ops_console.ops_request_log (at)""",
    """CREATE INDEX ops_request_log_request_idx ON ops_console.ops_request_log (request_id)""",
    """CREATE TABLE ops_console.ops_call_log (
  call_id     text        PRIMARY KEY,
  direction   text        NOT NULL CHECK (direction IN ('outbound', 'inbound')),
  request_id  text        NULL,
  run_id      text        NULL,
  step_key    text        NULL,
  target      text        NOT NULL,
  operation   text        NULL,
  method      text        NOT NULL,
  url         text        NOT NULL,
  status      smallint    NULL,
  result_code text        NULL,
  duration_ms integer     NOT NULL CHECK (duration_ms >= 0),
  bytes_in    bigint      NULL,
  attempt     smallint    NOT NULL DEFAULT 1,
  error_class text        NULL,
  started_at  timestamptz NOT NULL,
  ended_at    timestamptz NOT NULL
)""",
    """CREATE INDEX ops_call_log_started_idx ON ops_console.ops_call_log (started_at)""",
    """CREATE INDEX ops_call_log_request_idx ON ops_console.ops_call_log (request_id) WHERE request_id IS NOT NULL""",
    """CREATE INDEX ops_call_log_run_idx ON ops_console.ops_call_log (run_id, step_key) WHERE run_id IS NOT NULL""",
    """REVOKE ALL ON TABLE ops_console.ops_action FROM PUBLIC""",
    """REVOKE ALL ON TABLE ops_console.ops_log FROM PUBLIC""",
    """REVOKE ALL ON TABLE ops_console.ops_request_log FROM PUBLIC""",
    """REVOKE ALL ON TABLE ops_console.ops_call_log FROM PUBLIC""",
)

OPS_CONSOLE_DOWNGRADE_SQL: tuple[str, ...] = (
    """DROP TABLE IF EXISTS ops_console.ops_call_log""",
    """DROP TABLE IF EXISTS ops_console.ops_request_log""",
    """DROP TABLE IF EXISTS ops_console.ops_log""",
    """DROP TABLE IF EXISTS ops_console.ops_action""",
    """DROP FUNCTION IF EXISTS ops_console.ops_action_guard()""",
    """DROP TRIGGER IF EXISTS ops_event_txmark_apply ON ops_console.ops_event_txmark""",
    """DROP FUNCTION IF EXISTS ops_console.ops_event_delete_purged(integer)""",
    """DROP FUNCTION IF EXISTS ops_console.ops_event_advance_watermark(interval)""",
    """DROP FUNCTION IF EXISTS ops_console.ops_event_apply()""",
    """DROP FUNCTION IF EXISTS ops_console.emit_event(text, text, text, jsonb, text, text)""",
    """DROP TABLE IF EXISTS ops_console.ops_bridge_run""",
    """DROP TABLE IF EXISTS ops_console.ops_bridge_state""",
    """DROP TABLE IF EXISTS ops_console.ops_live_ticket_claim""",
    """DROP TABLE IF EXISTS ops_console.ops_event_txmark""",
    """DROP TABLE IF EXISTS ops_console.ops_event_pending""",
    """DROP TABLE IF EXISTS ops_console.ops_event_watermark""",
    """DROP SEQUENCE IF EXISTS ops_console.ops_event_seq""",
    """DROP TABLE IF EXISTS ops_console.ops_event""",
)
