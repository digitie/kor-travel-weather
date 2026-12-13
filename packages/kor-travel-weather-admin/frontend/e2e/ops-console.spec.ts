import type { OpsResources } from "@kor-travel/ui/ops";
import { expect, test, type Page, type WebSocketRoute } from "@playwright/test";

const WS_URL = "ws://127.0.0.1:29710/v1/ops/live";
const RUN = "ef134dd4-eab2-44e2-9961-1c3e7bf8765e";
const LEDGER = "40a06744-daad-4367-98d4-ae7dddbcc135";
const NEW_LEDGER = "2c979fb2-41e8-4db5-b3bb-4d100c887f02";
const STAMP = new Date().toISOString();
const JOB = "kortravelweather_dagster.definitions:weather_collection_job";
const RUN_PATH = "/admin/ops/dagster/runs/" + RUN;
const CONFIRM = "FORCE " + RUN.slice(0, 8);

function envelope<T>(data: T, seq = "10", ledger = LEDGER) {
  return { data, meta: {
    request_id: RUN, duration_ms: 1, generated_at: new Date().toISOString(), live_cursor: seq, ledger_id: ledger,
    page: { page_size: 50, next_cursor: null },
    sources: [{ name: "dagster", status: "ok", checked_at: STAMP }, { name: "postgres", status: "ok", checked_at: STAMP }],
  } };
}

async function login(page: Page, to: string) {
  await page.goto("/login?next=" + encodeURIComponent(to));
  await page.locator('input[name="username"]').fill("admin");
  await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD!);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  await expect.poll(() => new URL(page.url()).pathname).toBe(to);
}

function hello(ws: WebSocketRoute, ledger: string) {
  ws.send(JSON.stringify({
    type: "hello", conn_id: RUN, server_time: STAMP, hb_interval_ms: 10_000,
    ledger_id: ledger, topics_allowed: ["log.tail"], replay: {}, max_frame_bytes: 8192,
  }));
}

type Sub = { sub_id: string; topic: string; since: string; filter: Record<string, string> };
function logEvent(sub_id: string, seq: string, message: string) {
  return {
    type: "event", v: 1, sub_ids: [sub_id], topic: "log.tail", kind: "append", key: seq, seq, ts: STAMP,
    data: { log_id: seq, source: "system", level: "INFO", message, at: STAMP },
  };
}
function logFixture(page: Page) {
  let seq = "10";
  let ledger = LEDGER;
  return {
    install: async () => {
      await page.route("**/api/ops/capabilities", (route) => route.fulfill({
        json: envelope({ capabilities: ["logs", "live"], topics: ["log.tail"], actions: [] }),
      }));
      await page.route("**/api/ops/logs?*", (route) => route.fulfill({
        json: envelope({ items: [{ log_id: seq, at: STAMP, level: "INFO", source: "system", message: "snapshot " + seq }] }, seq, ledger),
      }));
    },
    reset(nextSeq: string) { seq = nextSeq; ledger = NEW_LEDGER; },
  };
}

test("resources requires the capability even on direct navigation", async ({ page }) => {
  let reads = 0;
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["overview"], topics: [], actions: [] }),
  }));
  await page.route("**/api/ops/resources**", (route) => {
    reads += 1;
    return route.fulfill({ status: 403 });
  });
  await login(page, "/admin/ops/resources");
  await expect(page.getByText("이 환경에서 제공하지 않는 운영 화면입니다.")).toBeVisible();
  await expect(page.getByRole("link", { name: "자원", exact: true })).toHaveCount(0);
  expect(reads).toBe(0);
});

test("resources retries a failed read and keeps healthy sources visible on mobile", async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 812 });
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["overview", "resources"], topics: [], actions: [] }),
  }));
  const snapshot = envelope<OpsResources>({
    hosts: [{
      host: "odroid", sampled_at: STAMP, cpu_pct: 0, load1: 0.25, psi: null,
      mem_total_bytes: 8589934592, mem_used_bytes: 4294967296,
      disks: [{ mount: "/", total_bytes: 64000000000, used_bytes: 32000000000, avail_bytes: 31000000000 }],
    }],
    containers: [{
      host: "odroid", name: "kor-travel-weather-dagster-code-server-1", shared_network: true,
      cpu_pct: 120, mem_bytes: 1234567890, mem_limit_bytes: 2684354560,
      net_rx_bps: null, net_tx_bps: null, state: null, health: null,
    }],
    db: null, valkey: null, concurrency: [],
    run_queue: { counts_scope: "instance", queued: 0, in_progress: 2, max_concurrent: 4 },
  });
  let reads = 0;
  await page.route("**/api/ops/resources**", (route) => {
    expect(route.request().method()).toBe("GET");
    expect(new URL(route.request().url()).search).toBe("");
    if (++reads === 1) return route.fulfill({ status: 502, json: { detail: "internal error" } });
    return route.fulfill({ json: { ...snapshot, meta: { ...snapshot.meta, sources: [
      { name: "prometheus", status: "stale", reason: "INCOMPLETE_SAMPLES", checked_at: STAMP },
      { name: "postgres", status: "unavailable", checked_at: STAMP },
      { name: "dagster", status: "ok", checked_at: STAMP },
    ] } } });
  });
  await login(page, "/admin/ops/resources");
  const nav = page.getByRole("navigation", { name: "운영 콘솔" });
  await expect(nav.getByRole("link", { name: "자원" })).toHaveAttribute("aria-current", "page");
  const error = page.locator('[data-slot="resource-board-error"]');
  await expect(error).toContainText("운영 정보를 읽지 못했습니다.");
  await expect(error).not.toContainText("internal error");
  await error.getByRole("button", { name: "다시 시도" }).click();

  const board = page.locator('[data-slot="resource-board"]');
  await expect(board).toContainText("일부 지표만 수집했습니다.");
  await expect(board.locator('[data-source="postgres"]')).toBeVisible();
  await expect(board.getByRole("region", { name: "PostgreSQL" })).toContainText("확인 불가");
  const host = board.getByRole("region", { name: "odroid" });
  await expect(host).toContainText("자원 대기율(PSI) 확인 불가");
  await expect(host).toContainText("0.0%");
  await expect(board.getByRole("region", { name: "컨테이너" })).toContainText("호스트 공유");
  await expect(board.getByRole("region", { name: "Dagster 실행 대기열" })).toContainText("공유 인스턴스 대기");
  await expect(board.getByText("Valkey")).toHaveCount(0);
  expect(reads).toBe(2);
  expect(await board.evaluate((el) => el.scrollWidth - el.clientWidth)).toBeLessThanOrEqual(1);
});

test("live ticket, reconnect resume, and changed ledger reset", async ({ page }) => {
  const fixture = logFixture(page);
  await fixture.install();
  const sockets: WebSocketRoute[] = [];
  const subs: Sub[] = [];
  const tickets: string[] = [];
  page.on("response", async (reply) => {
    if (reply.url().endsWith("/api/ops/live/ticket") && reply.ok()) {
      tickets.push((await reply.json()).ticket);
    }
  });
  await page.routeWebSocket(WS_URL, (ws) => {
    sockets.push(ws);
    ws.onMessage((message) => {
      const frame = JSON.parse(String(message));
      if (frame.type === "subscribe") subs.push(...frame.subs);
    });
    hello(ws, sockets.length < 3 ? LEDGER : NEW_LEDGER);
  });
  await login(page, "/admin/ops/logs");
  await expect(page.getByRole("navigation", { name: "운영 콘솔" }).getByRole("link")).toHaveCount(1);
  await expect.poll(() => subs[0]?.since).toBe("10");
  expect(subs[0]?.filter).toEqual({ source: "system" });
  await expect.poll(() => tickets.length).toBe(1);
  const claim = JSON.parse(Buffer.from(tickets[0].split(".")[1], "base64url").toString("utf8"));
  expect(claim).toMatchObject({
    aud: "weather-ops-live", origin: new URL(page.url()).origin, sub: "weather-admin", scopes: ["ops:read", "ops:logs"],
  });
  expect(claim.exp - claim.iat).toBe(30);
  sockets[0].send(JSON.stringify(logEvent(subs[0].sub_id, "11", "live weather log")));
  await expect(page.getByText("live weather log", { exact: true })).toBeVisible();
  sockets[0].close({ code: 1012 });
  await expect.poll(() => subs[1]?.since, { timeout: 10_000 }).toBe("11");
  await expect.poll(() => tickets.length).toBe(2);
  expect(tickets[1]).not.toBe(tickets[0]);
  fixture.reset("3");
  sockets[1].close({ code: 1012 });
  await expect.poll(() => subs[2]?.since, { timeout: 10_000 }).toBe("3");
  await expect(page.getByText("snapshot 3", { exact: true })).toBeVisible();
  await expect(page.getByText("live weather log", { exact: true })).toHaveCount(0);
});

test("WebSocket failure falls back to scoped polling", async ({ page }) => {
  const fixture = logFixture(page);
  await fixture.install();
  await page.routeWebSocket(WS_URL, (ws) => ws.close({ code: 1012 }));
  await page.route("**/api/ops/live/events?*", (route) => {
    const encoded = new URL(route.request().url()).searchParams.get("subs")!;
    const [spec] = JSON.parse(Buffer.from(encoded, "base64url").toString("utf8")) as Sub[];
    expect(spec.topic).toBe("log.tail");
    expect(spec.filter).toEqual({ source: "system" });
    return route.fulfill({ json: envelope({
      ledger_id: LEDGER, events: [logEvent(spec.sub_id, "12", "polled weather log")],
      delivered_through: { [spec.sub_id]: "12" }, resets: [],
    }) });
  });
  await login(page, "/admin/ops/logs");
  await expect(page.locator('[data-slot="ops-live-badge"]')).toHaveAttribute("data-state", "polling", { timeout: 20_000 });
  await expect(page.getByText("polled weather log", { exact: true })).toBeVisible();
});

test("tier 3 confirms once and resolves an unknown result by requery", async ({ page }) => {
  let reads = 0;
  let submittedKey = "";
  let requests = 0;
  let checked = 0;
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["dagster"], topics: [], actions: ["run.force_terminate"] }),
  }));
  await page.route("**/api/ops/dagster/runs/**", (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/events")) return route.fulfill({ json: envelope({ items: [] }) });
    if (path.endsWith("/stall")) return route.fulfill({ json: envelope({ suspected: false, estimate: null, confidence: null, evidence: [] }) });
    reads += 1;
    return route.fulfill({ json: envelope({
      run: { run_id: RUN, job_key: JOB, status: checked ? "CANCELED" : "NEW_ENUM_FROM_SERVER", started_at: STAMP, ended_at: null,
        duration_ms: null, trigger_kind: null, trigger_name: null },
      tags: {}, parent_run_id: null, steps: [], failure_reason: null, failure_message: null,
      signature: null, same_signature_count_30d: null,
      allowed_actions: [{ action: "run.force_terminate", tier: 3, confirm_phrase: CONFIRM }],
    }) });
  });
  await page.route("**/api/ops/actions", (route) => {
    requests += 1;
    submittedKey = route.request().headers()["idempotency-key"];
    expect(route.request().postDataJSON()).toMatchObject({
      action: "run.force_terminate", target: { kind: "run", id: RUN },
      confirm_text: CONFIRM, reason: "fixture operation",
    });
    return route.fulfill({ status: 202, json: envelope({ result: "unknown", action_id: submittedKey }) });
  });
  await page.route("**/api/ops/actions/*", (route) => {
    expect(route.request().method()).toBe("GET");
    expect(new URL(route.request().url()).pathname).toContain(submittedKey);
    checked += 1;
    return route.fulfill({ json: envelope({ result: "accepted", action_id: submittedKey }) });
  });
  await login(page, RUN_PATH);
  const force = page.getByRole("button", { name: "강제 종료", exact: true });
  await expect(force).toBeVisible();
  await expect(page.getByText("NEW_ENUM_FROM_SERVER", { exact: true })).toHaveCount(0);
  await force.click();
  const modal = page.getByRole("alertdialog");
  const inputs = modal.locator("input, textarea");
  await expect(inputs).toHaveCount(2);
  await inputs.nth(0).fill("fixture operation");
  await inputs.nth(1).fill(CONFIRM);
  await modal.getByRole("button", { name: "강제 종료", exact: true }).click();
  const check = page.getByRole("button", { name: "결과 확인", exact: true });
  await expect(check).toBeVisible();
  const readsBefore = reads;
  await check.click();
  await expect(page.getByText("취소됨", { exact: true }).first()).toBeVisible();
  expect(reads).toBeGreaterThan(readsBefore);
  expect(checked).toBe(1);
  expect(requests).toBe(1);
});
