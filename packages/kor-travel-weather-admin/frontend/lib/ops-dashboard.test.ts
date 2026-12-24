import { describe, expect, it } from "vitest";
import type { OpsEnvelope, OpsMeta } from "@kor-travel/ui/ops";

import { weatherDashboard } from "./ops-dashboard";
import type { RunItem, WeatherFailure, WeatherOverview } from "./ops-weather-view";

const at = "2026-12-13T12:05:00+09:00";
const meta: OpsMeta = {
  request_id: "test", duration_ms: 2, generated_at: at,
  sources: ["postgres", "dagster"].map((name) => ({ name, status: "ok", checked_at: at })),
};
const run = (status: RunItem["status"]): RunItem => ({
  run_id: "test-" + status, job_key: "weather:job", status,
  started_at: status === "STARTED" ? "2026-12-13T12:00:00+09:00" : null,
  ended_at: null, trigger_kind: null, trigger_name: null, duration_ms: null,
});
const overview: OpsEnvelope<WeatherOverview> = { meta, data: {
  active_runs: [run("STARTING"), run("QUEUED"), run("STARTED"), run("NOT_STARTED"), run("CANCELING")],
  stalled_run_items: [run("STARTED")], running_runs: 5, stalled_runs: 1,
  open_signatures: 12, stale_datasets: 3, recent_actions: [], recent_actions_scope: "all",
} };
const failure: WeatherFailure = {
  signature: "v1:abc", job_keys: ["weather:job"], last_seen_at: at, first_seen_at: at, state: "acked",
  count_24h: 4, count_total: 40, allowed_actions: [], sample_message: "가린 요약", last_run_id: null,
  ack: null, mute_until: null, delivery: null, step_key: null, error_class: null, sqlstate: null,
  reason: "internal-only",
};
const failures = { data: { items: [failure] }, meta: { ...meta, page: { page_size: 50, next_cursor: null } } };

describe("Weather 운영 개요", () => {
  it("카탈로그 대기 중에도 권한이 있으면 개요의 실행·대기열과 실행 표를 표시한다", () => {
    const pending = weatherDashboard({ overview, dagster: { catalog: undefined } }, "");
    expect(pending.summary.running?.value).toBe(1);
    expect(pending.summary.queued?.value).toBe(1);
    expect(pending.runs).toHaveLength(5);
    expect(pending.app).toBeUndefined();
    const denied = weatherDashboard({ overview }, "");
    expect(denied.summary.running).toBeUndefined();
    expect(denied.summary.queued).toBeUndefined();
    expect(denied.runs).toBeUndefined();
  });

  it("활성 전체와 진행·대기를 구분하고 검색으로 합계를 바꾸지 않는다", () => {
    const result = weatherDashboard({ overview, dagster: { catalog: null } }, " TEST-started ");
    expect(result.summary.running?.value).toBe(1);
    expect(result.summary.queued?.value).toBe(1);
    expect(result.runs).toHaveLength(1);
    expect(result.runs?.[0]).toMatchObject({ elapsedMs: 300000, status: { label: "정체 의심" } });
    expect(result.runs?.[0]).not.toHaveProperty("cpuPct");
    expect(result.runLabel).toContain("5건");
    expect(result.app).toBeNull();
    expect(result.summary).not.toHaveProperty("heartbeat");
    expect(result.summary).not.toHaveProperty("delayed");
  });

  it("일부 표본에서 빠진 상태를 0으로 추정하지 않는다", () => {
    const sample = { meta, data: { ...overview.data, active_runs: [run("STARTED")], running_runs: 23 } };
    const result = weatherDashboard({ overview: sample, dagster: { catalog: null } }, "");
    expect(result.summary.running?.value).toBe("최소 1");
    expect(result.summary.queued?.value).toBeNull();
    expect(result.runLabel).toContain("표본 1건 / 전체 23건");
  });

  it("Dagster 조회 상한에 도달하면 전체 건수를 단정하지 않는다", () => {
    const capped: OpsMeta = { ...meta, sources: [
      { name: "dagster", status: "unavailable", checked_at: at, reason: "DAGSTER_ACTIVE_LIMIT" },
    ] };
    const result = weatherDashboard({ overview: { ...overview, meta: capped }, dagster: { catalog: null } }, "");
    expect(result.runLabel).toContain("조회 한도 초과");
    expect(result.summary.running?.value).toBeNull();
  });

  it("미해결 원인·누계 대신 최근 24시간 발생 수만 합산한다", () => {
    const result = weatherDashboard({ overview, failures }, "");
    expect(result.summary.failed24h?.value).toBe(4);
    expect(result.failures?.[0]).toMatchObject({ reason: "가린 요약", repeats: "4회 / 24시간" });
    expect(JSON.stringify(result)).not.toContain("internal-only");
    const part = { ...failures, meta: { ...meta, page: { page_size: 50, next_cursor: "next" } } };
    expect(weatherDashboard({ overview, failures: part }, "").summary.failed24h?.value).toBe("최소 4");
  });

  it("미지원과 원천 결측, 성공한 빈 결과가 서로 다르다", () => {
    const empty = weatherDashboard({ overview }, "");
    expect(empty.summary).toEqual({});
    expect(empty.failures).toBeUndefined();
    expect(empty.runs).toBeUndefined();
    const missing = weatherDashboard({ overview, failures: null }, "");
    expect(missing.failures).toBeNull();
    expect(missing.summary.failed24h?.value).toBeNull();
    const zero = weatherDashboard({ overview, failures: { ...failures, data: { items: [] } } }, "");
    expect(zero.failures).toEqual([]);
    expect(zero.summary.failed24h?.value).toBe(0);
  });

  it("개요 집계 0만으로 상세 조회 실패를 정상으로 표시하지 않는다", () => {
    const zero = { meta, data: { ...overview.data, stale_datasets: 0 } };
    const absent = weatherDashboard({ overview: zero, datasets: null }, "");
    expect(absent.summary.stale).toMatchObject({ value: null, warning: true });
    expect(absent.summary.stale?.note).toContain("부분 수집 여부 미확인");
    const empty = weatherDashboard({ overview: zero, datasets: { meta, data: { items: [] } } }, "");
    expect(empty.summary.stale).toMatchObject({ value: 0, warning: false });
    expect(empty.notices).toEqual([]);
    const outage: OpsMeta = { ...meta, sources: [{ name: "postgres", checked_at: at, status: "unavailable" }] };
    const missing = weatherDashboard({ overview, datasets: { meta: outage, data: { items: [] } } }, "");
    expect(missing.summary.stale).toMatchObject({ value: 3, warning: true });
    expect(missing.summary.stale?.note).toContain("미확인");
  });

  it("원천 장애 시 빈 실행·실패 자료를 0건으로 표시하지 않는다", () => {
    const outage: OpsMeta = { ...meta, sources: meta.sources?.map((entry) => ({ ...entry, status: "unavailable" })) };
    const result = weatherDashboard({
      overview: { meta: outage, data: { ...overview.data, running_runs: 0, active_runs: [] } }, dagster: { catalog: null },
      failures: { meta: { ...outage, page: failures.meta.page }, data: { items: [] } },
    }, "");
    expect(result.runs).toBeNull();
    expect(result.summary.running?.value).toBeNull();
    expect(result.summary.failed24h?.value).toBeNull();
  });

  it("부분 갱신을 전체 성공으로 표시하지 않고 경고 표본 범위를 밝힌다", () => {
    const items = Array.from({ length: 7 }, (_, index) => ({
      dataset_key: "kma-" + index, label: "예보" + index, state: "due" as const, flags: { partial: true, skipped: false },
      actual: { last_success_at: null, last_update_at: at, last_attempt_at: at, latest_status: "partial" },
      consecutive_failures: 0, allowed_actions: [], policy: { expected_interval_ms: 300, sla_ms: 600 },
    }));
    const result = weatherDashboard({ overview, datasets: { meta, data: { items } } }, "");
    expect(result.notices?.[0]).toContain("예보0 부분 수집");
    expect(result.notices?.at(-1)).toContain("경고 7건 중 5건 표시 · 나머지 2건");
    expect(result.notices?.[0]).toContain("전체 성공 미확인");
    expect(result.summary.stale?.value).toBe(3);
  });
});
