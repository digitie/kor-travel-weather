"""Dagster run 요약, 실패 서명·발생 및 Telegram 전달 기록.

Revision ID: 0060_ops_console_bridge
Revises: 0059_ops_console_ledger
"""

from alembic import op

revision = "0060_ops_console_bridge"
down_revision = "0059_ops_console_ledger"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(UPGRADE_SQL)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE ops_console.ops_alert_delivery")
    op.execute("DROP TABLE ops_console.ops_failure_occurrence")
    op.execute("DROP TABLE ops_console.ops_failure_signature")
    op.execute("DROP TABLE ops_console.ops_run_summary")


UPGRADE_SQL = """
CREATE TABLE ops_console.ops_run_summary (
  run_id        TEXT PRIMARY KEY,
  job_key       TEXT NOT NULL,
  status        TEXT NOT NULL,
  trigger_kind  TEXT NOT NULL
                CHECK (trigger_kind IN ('schedule','sensor','action','reexecution','manual')),
  trigger_name  TEXT,
  parent_run_id TEXT,
  request_id    TEXT,
  action_id     TEXT,
  started_at    TIMESTAMPTZ,
  ended_at      TIMESTAMPTZ,
  duration_ms   BIGINT CHECK (duration_ms IS NULL OR duration_ms >= 0),
  signature     TEXT,
  max_cpu_pct   DOUBLE PRECISION,
  max_rss_bytes BIGINT,
  recorded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE ops_console.ops_failure_signature (
  signature       TEXT PRIMARY KEY,
  components      JSONB NOT NULL,
  job_keys        TEXT[] NOT NULL,
  first_seen_at   TIMESTAMPTZ NOT NULL,
  last_seen_at    TIMESTAMPTZ NOT NULL,
  count_total     BIGINT NOT NULL CHECK (count_total >= 1),
  last_run_id     TEXT NOT NULL,
  sample_message  TEXT,
  state           TEXT NOT NULL CHECK (state IN ('open','acked','resolved')),
  ack_by          TEXT,
  ack_at          TIMESTAMPTZ,
  ack_memo        TEXT,
  mute_until      TIMESTAMPTZ,
  last_alerted_at TIMESTAMPTZ
);

CREATE TABLE ops_console.ops_failure_occurrence (
  run_id    TEXT PRIMARY KEY,
  signature TEXT NOT NULL REFERENCES ops_console.ops_failure_signature(signature) ON DELETE CASCADE,
  job_key   TEXT NOT NULL,
  at        TIMESTAMPTZ NOT NULL
);

CREATE TABLE ops_console.ops_alert_delivery (
  delivery_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  signature       TEXT NOT NULL
                  REFERENCES ops_console.ops_failure_signature(signature) ON DELETE CASCADE,
  run_id          TEXT NOT NULL,
  channel         TEXT NOT NULL,
  status          TEXT NOT NULL CHECK (status IN ('pending','sent','failed','suppressed')),
  attempts        SMALLINT NOT NULL DEFAULT 0,
  error_code      TEXT,
  next_attempt_at TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  sent_at         TIMESTAMPTZ,
  CONSTRAINT ops_alert_delivery_once
    UNIQUE (signature, run_id, channel)
);

CREATE INDEX idx_ops_run_summary_job_ended
  ON ops_console.ops_run_summary (job_key, ended_at DESC);
CREATE INDEX idx_ops_run_summary_ended
  ON ops_console.ops_run_summary (ended_at);
CREATE INDEX idx_ops_failure_signature_last_seen
  ON ops_console.ops_failure_signature (last_seen_at DESC);
CREATE INDEX idx_ops_failure_occurrence_signature_at
  ON ops_console.ops_failure_occurrence (signature, at DESC);
CREATE INDEX idx_ops_failure_occurrence_at ON ops_console.ops_failure_occurrence (at);
CREATE INDEX idx_ops_alert_delivery_created ON ops_console.ops_alert_delivery (created_at);
CREATE INDEX idx_ops_alert_delivery_due
  ON ops_console.ops_alert_delivery (next_attempt_at)
  WHERE status IN ('pending','failed');

REVOKE ALL ON TABLE ops_console.ops_run_summary, ops_console.ops_failure_signature,
  ops_console.ops_failure_occurrence, ops_console.ops_alert_delivery
  FROM PUBLIC;
REVOKE ALL ON SEQUENCE ops_console.ops_alert_delivery_delivery_id_seq FROM PUBLIC;
"""
