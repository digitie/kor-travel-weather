// SPDX-License-Identifier: GPL-3.0-or-later
import type { OpsResources } from "@kor-travel/ui/ops";
import { expectCallTimeline, expectInboundCall, captureLogSearchPosition, expectLogControls, expectMobileLogDetail } from "@kor-travel/ui/ops-browser-test";
import { expect, test, type Locator, type Page, type WebSocketRoute } from "@playwright/test";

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
  await expect.poll(() => new URL(page.url()).pathname, { timeout: 30_000 }).toBe(to);
}

function hello(ws: WebSocketRoute, ledger: string, supportsDisconnect = false) {
  ws.send(JSON.stringify({
    type: "hello", conn_id: RUN, server_time: STAMP, hb_interval_ms: 10_000,
    ...(supportsDisconnect ? { disconnect_supported: true } : {}),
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
      await page.route("**/api/ops/logs?*", (route) => {
        const query = new URL(route.request().url()).searchParams;
        if (query.has("minutes")) {
          return route.fulfill({ json: envelope({ first_cursor: "start", items: [] }, seq, ledger) });
        }
        expect(query.get("source")).toBe("system");
        return route.fulfill({ json: envelope({ items: [
          { log_id: seq, at: STAMP, level: "INFO", source: "system", message: "snapshot " + seq },
        ] }, seq, ledger) });
      });
    },
    reset(nextSeq: string) { seq = nextSeq; ledger = NEW_LEDGER; },
  };
}

function opsNavigation(page: Page) {
  return page.getByRole("navigation", { name: "주요 메뉴", exact: true });
}

function groupLinks(nav: Locator, name: string) {
  return nav.getByRole("list", { name, exact: true }).getByRole("link");
}

async function checkOpsGroups(nav: Locator) {
  await expect(groupLinks(nav, "수집 파이프라인")).toHaveText([
    "운영 개요", "Dagster 카탈로그", "실패 알림", "스케줄·센서", "수집 일정", "데이터셋 신선도", "자원·실시간 지표",
  ]);
  await expect(groupLinks(nav, "모니터링")).toHaveText(["API 호출", "로그·요청 타임라인"]);
  await expect(groupLinks(nav, "수집 도구")).toHaveText(["수집 실행"]);
  await expect(nav.getByRole("link", { name: "수집 실행" })).toHaveCount(1);
  expect(await nav.locator('a[href^="/admin/ops"]').evaluateAll((links) =>
    links.map((link) => link.getAttribute("href")))).toEqual([
    "/admin/ops", "/admin/ops/dagster", "/admin/ops/failures", "/admin/ops/schedules", "/admin/ops/collections",
    "/admin/ops/datasets", "/admin/ops/resources", "/admin/ops/calls", "/admin/ops/logs",
  ]);
}

const failure = {
  signature: "weather-test", job_keys: [JOB], last_run_id: RUN, count_24h: 4, count_total: 42,
  first_seen_at: STAMP, last_seen_at: STAMP, state: "open", sample_message: "가린 실패 요약",
  reason: "수집 오류", allowed_actions: [], delivery: null, ack: null, mute_until: null,
  step_key: null, sqlstate: null, error_class: null,
};

for (const width of [320, 390, 1440]) test("홈과 공통 운영 메뉴·개요 " + width, async ({ page }) => {
  await page.setViewportSize({ width, height: 910 });
  const routes = {
    capabilities: { capabilities: ["calls", "dagster", "logs", "resources", "datasets", "failures", "overview"] },
    overview: {
      active_runs: [
        { run_id: RUN, job_key: JOB, status: "STARTED", started_at: STAMP },
        { run_id: LEDGER, job_key: "wait_job", status: "QUEUED", started_at: null },
      ],
      running_runs: 2, stalled_runs: 0, stalled_run_items: [], stale_datasets: 1,
      open_signatures: 7, recent_actions: [],
    },
    "dagster/catalog": { locations: [{ name: "weather", load_status: "LOADED", jobs: [], schedule_count: 2, sensor_count: 1 }] },
    "failures?*": { items: [failure] },
    datasets: { items: [{ label: "예보", flags: { partial: true }, actual: { last_update_at: STAMP } }] },
  };
  for (const [path, data] of Object.entries(routes)) {
    await page.route("**/api/ops/" + path, (route) => route.fulfill({ json: envelope(data) }));
  }
  await login(page, "/");
  const home = page.getByRole("navigation", { name: "운영 바로가기" });
  await checkOpsGroups(home);
  for (const name of ["운영 기준", "최근 실행"]) {
    const heading = page.getByRole("heading", { name, level: 2, exact: true });
    await expect(heading).toBeVisible();
    await expect(heading).toHaveAttribute("data-slot", "card-title");
  }
  await home.getByRole("link", { name: "운영 개요" }).click();
  await expect(page).toHaveURL(/\/admin\/ops$/);
  const board = page.locator('[data-slot="ops-dashboard"]');
  await expect(board).toContainText("예보 부분 수집");
  await expect(board).toContainText("주기 조회");
  await expect(board).toContainText("KST");
  await expect(board.getByRole("link", { name: /24시간 실패/ })).toContainText("4");
  await expect(page.getByText("7개", { exact: true })).toBeVisible();
  await expect(board.getByRole("link", { name: /wait_job/ })).toBeVisible();
  const search = board.getByRole("searchbox");
  await search.fill(RUN.slice(0, 8));
  await search.press("Enter");
  await expect(board.getByRole("link", { name: /wait_job/ })).toHaveCount(0);
  await expect(board.locator('a[href="' + RUN_PATH + '"]')).toHaveCount(1);
  await expect(page.getByRole("navigation", { name: "운영 콘솔 화면" })).toHaveCount(0);
  expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)).toBeLessThanOrEqual(1);
  if (width < 1024) await page.locator('[data-slot="admin-shell-menu-button"]').click();
  const nav = opsNavigation(page);
  await checkOpsGroups(nav);
  await expect(nav.getByRole("link")).toHaveText([
    "홈", "날씨 지도", "위치 카탈로그", "데이터셋",
    "운영 개요", "Dagster 카탈로그", "실패 알림", "스케줄·센서", "수집 일정", "데이터셋 신선도",
    "자원·실시간 지표", "API 호출", "로그·요청 타임라인", "수집 실행",
    "설정", "API 점검", "로그인·관리자 감사", "비밀번호·키",
  ]);
  await expect(groupLinks(nav, "시스템")).toHaveText(["설정", "API 점검"]);
  const active = nav.locator('a[aria-current="page"]');
  await expect(active).toHaveText("운영 개요");
  await expect(active).toHaveClass(/\bbg-kt-brand\b/);
});

test("카탈로그가 지연돼도 개요의 실행 표가 먼저 표시된다", async ({ page }) => {
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["overview", "dagster"], topics: [], actions: [] }),
  }));
  await page.route("**/api/ops/overview", (route) => route.fulfill({ json: envelope({
    active_runs: [{ run_id: RUN, job_key: JOB, status: "STARTED", started_at: STAMP }],
    running_runs: 1, stalled_runs: 0, stalled_run_items: [], recent_actions: [],
  }) }));
  let releaseCatalog!: () => void;
  const gate = new Promise<void>((resolve) => { releaseCatalog = resolve; });
  await page.route("**/api/ops/dagster/catalog", async (route) => {
    await gate;
    await route.fulfill({ json: envelope({ locations: [] }) });
  });
  const requested = page.waitForRequest("**/api/ops/dagster/catalog");
  const board = page.locator('[data-slot="ops-dashboard"]');
  try {
    await Promise.all([login(page, "/admin/ops"), requested]);
    await expect(board.locator('a[href="' + RUN_PATH + '"]')).toBeVisible();
    await expect(board.getByText("대기열", { exact: true })).toBeVisible();
    await expect(board.getByRole("heading", { name: "앱 상태" })).toHaveCount(0);
  } finally {
    releaseCatalog();
  }
  await expect(board.getByRole("heading", { name: "앱 상태" })).toBeVisible();
});

test("개요 집계 0과 신선도 조회 장애를 구분하고 처리 중인 동작을 보존한다", async ({ page }) => {
  const denied: string[] = [];
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["overview", "datasets"], topics: [], actions: [] }),
  }));
  await page.route("**/api/ops/overview", (route) => route.fulfill({ json: envelope({
    stale_datasets: 0, open_signatures: 7, active_runs: [], running_runs: 0,
    recent_actions_scope: "all",
    // 남의 동작은 서버가 번호를 비워 보낸다. 번호가 없는 줄이 둘이어도 모두 보인다.
    recent_actions: [
      { action_id: RUN, action: "ack", result: null, actor: "weather-admin", target_id: "weather-test", at: STAMP },
      { action_id: null, action: "ack", result: "accepted", actor: "second-operator", target_id: "weather-other", at: STAMP },
      { action_id: null, action: "failure.ack", result: "unknown", actor: "second-operator", target_id: "weather-other", at: STAMP },
    ],
  }) }));
  await page.route("**/api/ops/datasets", (route) => route.fulfill({ status: 503 }));
  await page.route(/\/api\/ops\/(dagster|failures)/, (route) => {
    denied.push(route.request().method());
    return route.fulfill({ status: 403 });
  });
  await login(page, "/admin/ops/overview");
  const board = page.locator('[data-slot="ops-dashboard"]');
  await expect(board).toContainText("부분 수집 여부 미확인");
  await expect(page.getByText("처리 중", { exact: true })).toBeVisible();
  await expect(page.getByRole("listitem").filter({ hasText: "weather-other · second-operator" })).toHaveCount(2);
  await expect(page.getByRole("listitem").filter({ hasText: "결과 미확정" })).toHaveCount(1);
  await expect(board.getByRole("searchbox")).toHaveCount(0);
  await expect(page.getByText("미해결 원인", { exact: true })).toHaveCount(0);
  await expect(opsNavigation(page).locator('a[aria-current="page"]')).toHaveText("운영 개요");
  expect(denied).toEqual([]);
});

for (const [scope, title, empty] of [
  ["all", "최근 동작", "최근 동작이 없습니다."], ["own", "내 최근 동작", "최근 내 동작이 없습니다."],
] as const) {
  test("동작이 없을 때 서버가 알린 범위로 말한다 " + scope, async ({ page }) => {
    await page.route("**/api/ops/capabilities", (route) => route.fulfill({ json: envelope({ capabilities: ["overview"], topics: [], actions: [] }) }));
    await page.route("**/api/ops/overview", (route) => route.fulfill({ json: envelope({ recent_actions: [], recent_actions_scope: scope }) }));
    await login(page, "/admin/ops/overview");
    await expect(page.getByRole("heading", { name: title, exact: true })).toBeVisible();
    await expect(page.getByText(empty, { exact: true })).toBeVisible();
  });
}

test("실패 목록의 다음 쪽에서 취소 포함과 쪽 크기를 바꾸면 첫 쪽을 조회한다", async ({ page }) => {
  await page.route("**/api/ops/capabilities", route => route.fulfill({
    json: envelope({ capabilities: ["failures"], actions: [] }),
  }));
  const cursor = "later+/=";
  await page.route("**/api/ops/failures?*", route => {
    const params = new URL(route.request().url()).searchParams;
    const next = params.get("cursor");
    const label = [params.get("page_size"), params.get("include_canceled") ?? "기본", next ?? "처음"].join(" · ");
    const { meta, data } = envelope({ items: [{ ...failure, sample_message: label }] });
    return route.fulfill({ json: { data, meta: { ...meta, page: {
      page_size: Number(params.get("page_size")), next_cursor: next ? null : cursor,
    } } } });
  });
  await login(page, "/admin/ops/failures");
  const inbox = page.locator('[data-slot="failure-inbox"]');
  const next = inbox.getByRole("button", { name: "다음", exact: true });
  await expect(inbox).toContainText("50 · 기본 · 처음");
  await next.click();
  await expect(inbox).toContainText("50 · 기본 · " + cursor);
  await inbox.getByRole("switch", { name: "사람이 한 취소 포함" }).click();
  await expect(inbox).toContainText("50 · true · 처음");
  await next.click();
  await expect(inbox).toContainText("50 · true · " + cursor);
  await inbox.getByLabel("쪽 크기").selectOption("20");
  await expect(inbox).toContainText("20 · true · 처음");
  await expect(inbox.locator('a[href^="/admin/ops/dagster"]')).toHaveCount(0);
});

for (const dagster of [false, true]) test("실패 상세 실행 링크 권한 " + dagster, async ({ page }) => {
  const capabilities = dagster ? ["failures", "dagster"] : ["failures"];
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({ json: envelope({ capabilities }) }));
  await page.route("**/api/ops/failures/weather-test", (route) => route.fulfill({ json: envelope({
    signature: failure, occurrences: [{ job_key: "weather_occurrence", run_id: RUN }],
  }) }));
  await login(page, "/admin/ops/failures/weather-test");
  await expect(opsNavigation(page).locator('a[aria-current="page"]')).toHaveText("실패 알림");
  const main = page.getByRole("main");
  await expect(main.getByText("weather_occurrence")).toBeVisible();
  if (dagster) await expect(main.getByRole("link", { name: "weather_occurrence" })).toHaveAttribute("href", RUN_PATH);
  else await expect(main.locator('a[href^="/admin/ops/dagster"]')).toHaveCount(0);
});

for (const width of [320, 390]) test("서랍에서 신선도 이동 후 본문 초점 " + width, async ({ page }) => {
  await page.setViewportSize({ width, height: 812 });
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["overview", "datasets"], topics: [], actions: [] }),
  }));
  await page.route("**/api/ops/overview", (route) => route.fulfill({ json: envelope({ recent_actions: [] }) }));
  await page.route("**/api/ops/datasets", (route) => route.fulfill({ json: envelope({ items: [] }) }));
  await login(page, "/admin/ops");
  const trigger = page.locator('[data-slot="admin-shell-menu-button"]');
  const drawer = page.getByRole("dialog", { name: "메뉴", exact: true });
  await expect(page.locator('[data-slot="ops-dashboard"]')).toBeVisible();
  await trigger.click();
  await drawer.getByRole("link", { name: "데이터셋 신선도" }).click();
  await expect(page).toHaveURL(/\/admin\/ops\/datasets$/);
  await expect(drawer).toHaveCount(0);
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("날씨 - 데이터셋 신선도");
  await expect(page.getByRole("main")).toBeFocused();
  await trigger.click();
  await expect(drawer.locator('a[aria-current="page"]')).toHaveText("데이터셋 신선도");
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
});

test("공통 메뉴 순서와 카탈로그·스케줄 분리, 요청 추적 딥링크를 유지한다", async ({ page }) => {
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({
      capabilities: ["calls", "dagster", "logs", "resources", "datasets", "failures", "overview"],
      topics: [], actions: [],
    }),
  }));
  await page.route("**/api/address-refresh", (route) => route.fulfill({ status: 503 }));
  await page.route("**/api/ops/dagster/catalog", (route) => route.fulfill({
    json: envelope({ locations: [] }),
  }));
  let schedules = 0;
  await page.route("**/api/ops/dagster/schedules", (route) => {
    schedules += 1;
    return route.fulfill({ json: envelope({ items: [] }) });
  });
  await page.route("**/api/ops/timeline/" + RUN, (route) => route.fulfill({
    json: envelope({ request_id: RUN, items: [] }),
  }));

  await login(page, "/admin/ops/dagster");
  const nav = opsNavigation(page);
  await checkOpsGroups(nav);
  await expect(nav.getByRole("link", { name: "API 점검" })).toHaveAttribute("href", "/api-test");
  const current = nav.locator('a[aria-current="page"]');
  await expect(current).toHaveText("Dagster 카탈로그");
  await expect(page.getByRole("region", { name: "주소 갱신" })).toBeVisible();
  await expect(page.getByRole("region", { name: "코드 위치" })).toBeVisible();
  await expect(page.locator('[data-slot="schedule-board"]')).toHaveCount(0);
  expect(schedules).toBe(0);

  await nav.getByRole("link", { name: "스케줄·센서" }).focus();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/admin\/ops\/schedules$/);
  await expect(current).toHaveText("스케줄·센서");
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("날씨 - 스케줄·센서");
  await expect(page.getByText("스케줄·센서가 없습니다.")).toBeVisible();
  await expect(page.getByRole("region", { name: "주소 갱신" })).toHaveCount(0);
  await expect(page.locator('[data-slot="dagster-catalog"]')).toHaveCount(0);
  expect(schedules).toBe(1);

  await page.route("**/api/ops/logs?*", (route) => route.fulfill({ json: envelope({ items: [], first_cursor: "start" }) }));
  await nav.getByRole("link", { name: "로그·요청 타임라인" }).click();
  await page.getByRole("link", { name: "요청 번호로 조회" }).click();
  await page.getByLabel("요청 번호", { exact: true }).fill(RUN);
  await page.getByRole("button", { name: "타임라인 보기" }).click();
  await expect(page).toHaveURL(new RegExp("/admin/ops/timeline/" + RUN + "$"));
  await expect(current).toHaveText("로그·요청 타임라인");
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("날씨 - 요청 타임라인");
  await page.goBack();
  await expect(page).toHaveURL(/\/admin\/ops\/timeline$/);
  await page.goBack();
  await expect(page).toHaveURL(/\/admin\/ops\/logs$/);
  await expect(current).toHaveText("로그·요청 타임라인");
  await page.goto("/admin/dagster");
  await expect(page).toHaveURL(/\/admin\/ops\/dagster$/);
  await expect(current).toHaveText("Dagster 카탈로그");
});

test("스케줄과 요청 추적은 상위 권한이 없으면 직접 접근해도 조회하지 않는다", async ({ page }) => {
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["overview", "schedules", "timeline", "calls"], topics: [], actions: [] }),
  }));
  const reads: string[] = [];
  await page.route(/\/api\/ops\/(dagster\/schedules|timeline\/.*)$/, (route) => {
    reads.push(route.request().url());
    return route.fulfill({ status: 403 });
  });
  await login(page, "/admin/ops/schedules");
  const denied = page.getByText("이 환경에서 제공하지 않는 운영 화면입니다.");
  await expect(denied).toBeVisible();
  await expect(groupLinks(opsNavigation(page), "수집 파이프라인")).toHaveText(["운영 개요"]);
  await expect(groupLinks(opsNavigation(page), "모니터링")).toHaveText(["API 호출"]);
  await page.goto("/admin/ops/timeline/" + RUN);
  await expect(denied).toBeVisible();
  await expect(groupLinks(opsNavigation(page), "수집 파이프라인")).toHaveText(["운영 개요"]);
  await expect(groupLinks(opsNavigation(page), "모니터링")).toHaveText(["API 호출"]);
  expect(reads).toEqual([]);
});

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
  await expect(opsNavigation(page).getByRole("link", { name: "자원·실시간 지표", exact: true })).toHaveCount(0);
  expect(reads).toBe(0);
});

test("지연 지점 열은 640px부터 보이고 좁은 폭에서는 상태가 온전히 보인다", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 812 });
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["overview", "datasets"], topics: [], actions: [] }),
  }));
  await page.route("**/api/ops/datasets", (route) => route.fulfill({ json: envelope({ items: [{
    dataset_key: "kma_ultra_short_nowcast", label: "초단기실황", state: "stale", consecutive_failures: 0,
    allowed_actions: [], flags: { partial: false, skipped: false }, locations: { status: "ok", total: 1200, delayed: 3, lost: 100, unsupplied: 1300, received: 1097, shrunk: true, groups: [{ state: "lost", count: 100, locations: [{ location_id: "sample", name: "시험 격자", collected_at: STAMP }] }] },
    policy: { expected_interval_ms: 3_600_000, sla_ms: 10_800_000 },
    actual: { last_success_at: STAMP, last_update_at: STAMP, last_attempt_at: STAMP, latest_status: "success" },
  }] }) }));
  await login(page, "/admin/ops/datasets");
  const table = page.locator('[data-slot="dataset-freshness-table"]');
  const column = table.getByRole("columnheader", { name: "지연 지점" });
  const status = table.getByText("SLA 초과", { exact: true });
  await expect(status).toBeInViewport({ ratio: 1 });
  await expect(column).toHaveCount(0);
  // 줄어든 것은 열이 없는 좁은 폭에서도 알린다.
  await expect(page.getByText("초단기실황: 받은 적 있는 2,500곳 가운데 지금 1,097곳")).toBeInViewport({ ratio: 1 });
  // 어느 지점인지 이름과 마지막으로 받은 시각을 펼쳐 본다.
  await expect(page.getByText("시험 격자")).toBeHidden();
  await page.getByText("초단기실황 끊김").click();
  await expect(page.getByText("시험 격자")).toBeVisible();
  await expect(page.getByText("끊김 100곳 가운데 오래된 1곳")).toBeVisible();
  await page.setViewportSize({ width: 639, height: 812 });
  await expect(status).toBeInViewport({ ratio: 1 });
  await expect(column).toHaveCount(0);
  await page.setViewportSize({ width: 640, height: 812 });
  await expect(column).toHaveCount(1);
  await expect(status).toBeInViewport({ ratio: 1 });
  await expect(table.getByText(/^지연\s3 · 끊김\s100\s\/\s1,200곳 · 원천\s미제공\s1,300 · 지금\s받은\s곳\s1,097$/)).toBeVisible();
  await expect(page.getByText("지연 지점은 지점마다 받은 시각으로 판단합니다")).toBeVisible();
});

test("지점 수를 센 때를 보이고, 세는 중이면 곧 다시 읽고, 새로고침으로 다시 센다", async ({ page }) => {
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["overview", "datasets"], topics: [], actions: [] }),
  }));
  const asked: string[] = [];
  let release = () => {};
  const body = (status: string, delayed: number | null, at: string | null) => envelope({ items: [{
    dataset_key: "kma_short_forecast", label: "단기예보", state: "fresh", consecutive_failures: 0,
    allowed_actions: [], flags: { partial: false, skipped: false },
    locations: { status, total: delayed === null ? null : 1200, delayed, lost: delayed === null ? null : 0, unsupplied: 0, received: null, shrunk: null, groups: [] },
    policy: { expected_interval_ms: 3_600_000, sla_ms: 10_800_000 },
    actual: { last_success_at: STAMP, last_update_at: STAMP, last_attempt_at: STAMP, latest_status: "success" },
  }], locations_counted_at: at });
  await page.route((url) => url.pathname.endsWith("/api/ops/datasets"), async (route) => {
    const search = new URL(route.request().url()).search;
    asked.push(search);
    if (search === "?refresh=true") {
      await new Promise<void>((resolve) => { release = resolve; });
      return route.fulfill({ json: body("ok", 7, "2026-12-26T14:09:00+09:00") });
    }
    return route.fulfill({ json: asked.length === 1 ? body("counting", null, null) : body("ok", 3, "2026-12-26T14:05:00+09:00") });
  });
  await login(page, "/admin/ops/datasets");
  await expect(page.getByText("지점 수를 세는 중입니다.")).toBeVisible();
  // 세는 동안에도 나머지 표는 보인다.
  await expect(page.getByText("단기예보").first()).toBeVisible();
  await expect(page.getByText(/지점 수는 .*14:05.*이후에 센 값입니다/)).toBeVisible({ timeout: 10_000 });
  await expect(page.getByText(/지연\s3/)).toBeVisible();
  const refresh = page.locator('[data-slot="refresh-button"]');
  await refresh.click();
  await expect(refresh).toHaveAttribute("data-busy", "true");
  await expect(page.getByText(/지연\s3/)).toBeVisible();
  release();
  await expect(page.getByText(/지점 수는 .*14:09.*이후에 센 값입니다/)).toBeVisible();
  await expect(page.getByText(/지연\s7/)).toBeVisible();
  expect(asked.filter((search) => search === "?refresh=true")).toHaveLength(1);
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
  await page.locator('[data-slot="admin-shell-menu-button"]').click();
  const nav = opsNavigation(page);
  await expect(nav.getByRole("link", { name: "자원·실시간 지표", exact: true })).toHaveAttribute("aria-current", "page");
  expect(await nav.evaluate((el) => el.scrollWidth - el.clientWidth)).toBeLessThanOrEqual(1);
  await page.keyboard.press("Escape");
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
  await expect(page.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
  expect(sockets).toHaveLength(0);
  await page.getByRole("button", { name: "실시간 로그 보기" }).click();
  await expect(groupLinks(opsNavigation(page), "모니터링")).toHaveText(["로그·요청 타임라인"]);
  await expect.poll(() => subs[0]?.since).toBe("10");
  expect(subs[0]?.filter).toEqual({ source: "system" });
  await expect.poll(() => tickets.length).toBe(1);
  const claim = JSON.parse(Buffer.from(tickets[0].split(".")[1], "base64url").toString("utf8"));
  expect(claim).toMatchObject({
    aud: "weather-ops-live", origin: new URL(page.url()).origin, sub: expect.stringMatching(/^[0-9a-f]{32}$/), scopes: ["ops:read", "ops:logs", "ops:audit"],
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
  await page.getByRole("button", { name: "기간별 로그 검색으로 돌아가기" }).click();
  await expect(page.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
  await expect(page.locator('[data-slot="ops-live-badge"]')).toHaveCount(0);
});

for (const supported of [false, true]) {
  test(`실시간 보기 종료와 서버 협상 지원 여부 ${supported}`, async ({ page }) => {
    await logFixture(page).install();
    const frames: string[] = [];
    const codes: Array<number | undefined> = [];
    let connections = 0;
    await page.routeWebSocket(WS_URL, (ws) => {
      connections += 1;
      ws.onMessage((message) => {
        const frame = JSON.parse(String(message));
        frames.push(frame.type);
        if (frame.type === "disconnect") {
          expect(frame.id).toEqual(expect.stringMatching(/\S/));
          ws.send(JSON.stringify({ type: "bye", code: 1000, reason: "client" }));
          void ws.close({ code: 1000 });
        }
      });
      ws.onClose((code) => codes.push(code));
      hello(ws, LEDGER, supported);
    });
    await login(page, "/admin/ops/logs");
    await page.getByRole("button", { name: "실시간 로그 보기" }).click();
    await expect.poll(() => frames).toContain("subscribe");
    expect(frames).not.toContain("disconnect");
    expect(codes).toHaveLength(0);
    await page.getByRole("button", { name: "기간별 로그 검색으로 돌아가기" }).click();
    await expect(page.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
    if (supported) await expect.poll(() => frames).toContain("disconnect");
    else await expect.poll(() => codes).toEqual([1000]);
    expect(frames.filter((type) => type === "disconnect")).toHaveLength(supported ? 1 : 0);
    expect(connections).toBe(1);
  });
}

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
  await page.getByRole("button", { name: "실시간 로그 보기" }).click();
  await expect(page.locator('[data-slot="ops-live-badge"]')).toHaveAttribute("data-state", "polling", { timeout: 20_000 });
  await expect(page.getByText("polled weather log", { exact: true })).toBeVisible();
});

function forceRun(status: string) {
  return envelope({
    run: { run_id: RUN, job_key: JOB, status, started_at: STAMP, ended_at: null,
      duration_ms: null, trigger_kind: null, trigger_name: null },
    tags: {}, parent_run_id: null, steps: [], failure_reason: null, failure_message: null,
    signature: null, same_signature_count_30d: null,
    allowed_actions: [{ action: "run.force_terminate", tier: 3, confirm_phrase: CONFIRM }],
  });
}

test("실시간 구독 없이 저장 로그 메뉴와 조회를 유지한다", async ({ page }) => {
  let tickets = 0;
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["logs"], topics: [], actions: [] }),
  }));
  await page.route("**/api/ops/live/ticket", (route) => {
    tickets++;
    return route.abort();
  });
  await page.route("**/api/ops/logs?*", (route) => route.fulfill({
    json: envelope({ items: [], first_cursor: "start" }),
  }));
  await login(page, "/admin/ops/logs");
  await expect(groupLinks(opsNavigation(page), "모니터링")).toHaveText(["로그·요청 타임라인"]);
  await expect(page.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
  expect(tickets).toBe(0);
});

test("권한 수가 같아도 포커스 복귀 시 회수한 동작과 확인창을 폐기한다", async ({ page }) => {
  let grant = "run.force_terminate";
  let reads = 0;
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["dagster"], topics: [], actions: [grant] }),
  }));
  await page.route("**/api/ops/dagster/runs/**", (route) => {
    if (route.request().url().endsWith("/stall")) {
      return route.fulfill({ json: envelope({ suspected: false, estimate: null, confidence: null, evidence: [] }) });
    }
    reads++;
    // 갱신된 응답에 이전 동작이 남아 있어도 현재 허용 목록을 우선한다.
    return route.fulfill({ json: forceRun("STARTED") });
  });
  await login(page, RUN_PATH);
  const force = page.getByRole("button", { name: "강제 종료", exact: true });
  await force.click();
  const dialog = page.getByRole("alertdialog");
  await dialog.locator("input, textarea").first().fill("이전 초안");
  const before = reads;
  grant = "run.cancel";
  await page.evaluate(() => window.dispatchEvent(new Event("focus")));
  await expect.poll(() => reads).toBeGreaterThan(before);
  await expect(dialog).toHaveCount(0);
  await expect(force).toHaveCount(0);
  grant = "run.force_terminate";
  await page.evaluate(() => window.dispatchEvent(new Event("focus")));
  await force.click();
  await expect(dialog.locator("input, textarea").first()).toHaveValue("");
});

test("tier 3 confirms once and resolves an unknown result by requery", async ({ page }) => {
  let reads = 0;
  let submittedKey = "";
  let eventReads = 0;
  let requests = 0;
  let checked = 0;
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["dagster"], topics: [], actions: ["run.force_terminate"] }),
  }));
  await page.route("**/api/ops/dagster/runs/**", (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/events")) {
      eventReads += 1;
      return route.fulfill({ json: envelope({ items: [] }) });
    }
    if (path.endsWith("/stall")) return route.fulfill({ json: envelope({ suspected: false, estimate: null, confidence: null, evidence: [] }) });
    reads += 1;
    return route.fulfill({ json: forceRun(checked ? "CANCELED" : "NEW_ENUM_FROM_SERVER") });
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
  await expect(opsNavigation(page).locator('a[aria-current="page"]')).toHaveText("Dagster 카탈로그");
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
  expect(eventReads).toBe(0);
  expect(requests).toBe(1);
});

for (const width of [320, 390, 414, 768, 1099, 1100, 1440]) {
  test("기간별 로그 선택·상세·복귀 " + width, async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    const seen: URLSearchParams[] = [];
    let timelines = 0;
    await page.route("**/api/ops/capabilities", (route) => route.fulfill({
      json: envelope({ capabilities: ["logs"], topics: [], actions: [] }),
    }));
    await page.route("**/api/ops/logs?*", async (route) => {
      const params = new URL(route.request().url()).searchParams;
      seen.push(params);
      const later = params.get("cursor") === "next";
      const items = later ? [] : [
        { log_id: "l_second", at: STAMP, source: "system", app: "weather", level: "INFO",
          message: "로컬 진단", run_id: "r".repeat(300), detail: { session: "fixture-only" } },
        { log_id: "r_first", at: STAMP, source: "request", app: "weather", level: "INFO",
          message: "요청 확인 " + "가".repeat(300), request_id: RUN },
      ];
      const response = envelope({ first_cursor: "start", items });
      await route.fulfill({ json: {
        ...response,
        meta: { ...response.meta, page: { page_size: 9, next_cursor: later ? null : "next" } },
      } });
    });
    await page.route("**/api/ops/timeline/" + RUN, async (route) => {
      timelines++;
      await route.fulfill({ json: envelope({ request_id: RUN, items: [
        { at: STAMP, app: "weather", kind: "request", summary: "기상 요청 시작", ref: RUN },
      ] }) });
    });
    await login(page, "/admin/ops/logs");
    const ui = page.locator('[data-slot="ops-log-console"]');
    await expect(ui.getByRole("heading", { level: 2 })).toHaveText("로그·요청 타임라인");
    const localRow = ui.locator('[data-slot="ops-log-row"]').filter({ hasText: "로컬 진단" });
    const requestRow = ui.locator('[data-slot="ops-log-row"]').filter({ hasText: "요청 확인" });
    await expect(localRow).toBeVisible();
    const sources = page.getByRole("group", { name: "로그 원천" }).getByRole("button");
    await expectLogControls(page);
    const targets = await sources.evaluateAll((buttons) =>
      buttons.map((button) => {
        const { width, height } = button.getBoundingClientRect();
        return Math.min(width, height);
      }),
    );
    expect(Math.min(...targets)).toBeGreaterThanOrEqual(44);
    const searchBox = page.getByRole("textbox", { name: "로그 검색" });
    await expect(searchBox).toBeVisible();
    expect(await searchBox.evaluate((input) => input.getBoundingClientRect().height)).toBeGreaterThanOrEqual(36);
    expect(Object.fromEntries(seen[0])).toEqual({ source: "all", minutes: "60", page_size: "9" });
    const narrow = width < 1100;
    const details = narrow ? ui.getByRole("dialog", { name: "선택 로그 상세" })
      : ui.getByRole("region", { name: "선택 로그" });
    if (narrow) await expect(details).toHaveCount(0);
    await localRow.focus();
    await localRow.press("Enter");
    await expect(details.getByText("로그 상세 JSON")).toBeVisible();
    await expect(details.locator("pre")).not.toContainText("fixture-only");
    await expect(details.locator("pre")).toContainText("[REDACTED]");
    expect(timelines).toBe(0);
    expect(await details.evaluate((el) => el.scrollWidth - el.clientWidth)).toBeLessThanOrEqual(1);
    if (narrow) {
      await page.keyboard.press("Escape");
      await expect(details).toHaveCount(0);
      await expect(localRow).toBeFocused();
      await expect.poll(() => page.evaluate(() => history.state?.ktBack?.above ?? 0)).toBe(0);
    }
    await requestRow.focus();
    await requestRow.press("Enter");
    await expect(details.getByText("기상 요청 시작")).toBeVisible();
    await expect(details.getByText("선택한 로그", { exact: true })).toBeVisible();
    await expect(details.getByText(RUN, { exact: true }).first()).toBeVisible();
    if (narrow) {
      await page.goBack();
      await expect(details).toHaveCount(0);
      await expect(requestRow).toBeFocused();
      await expect(page).toHaveURL(/\/admin\/ops\/logs$/);
    }
    expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)).toBeLessThanOrEqual(1);
    await ui.getByRole("button", { name: "다음 페이지" }).click();
    await expect(ui.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
    expect(seen.at(-1)?.get("cursor")).toBe("next");
    await ui.getByRole("button", { name: "이전 페이지" }).click();
    await expect(localRow).toBeVisible();
    expect(seen.at(-1)?.get("cursor")).toBe("start");
    await ui.getByLabel("조회 기간").selectOption("15");
    await expect.poll(() => seen.at(-1)?.get("minutes")).toBe("15");
    expect(seen.at(-1)?.has("cursor")).toBe(false);
  });
}

test("logs 권한 없이 로그와 타임라인을 직접 열어도 조회하지 않는다", async ({ page }) => {
  const reads: string[] = [];
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["calls", "timeline", "live"], topics: ["log.tail"] }),
  }));
  await page.route(/\/api\/ops\/(logs(?:\?.*)?|timeline\/.*|live\/(ticket|events).*)$/, (route) => {
    reads.push(new URL(route.request().url()).pathname);
    return route.fulfill({ status: 403 });
  });
  await login(page, "/admin/ops/logs");
  const denied = page.getByText("이 환경에서 제공하지 않는 운영 화면입니다.");
  await expect(denied).toBeVisible();
  await page.goto("/admin/ops/timeline/" + RUN);
  await expect(denied).toBeVisible();
  expect(reads).toEqual([]);
});

test.describe("터치로 요청 첫 행 열기", () => {
  test.use({ hasTouch: true });
  for (const width of [320, 390]) {
    test("명시적 열기 전 상세 조회 금지 및 닫기 " + width, async ({ page }) => {
      await page.setViewportSize({ width, height: 740 });
      let timelines = 0;
      await page.route("**/api/ops/capabilities", (route) => route.fulfill({
        json: envelope({ capabilities: ["logs"], topics: [], actions: [] }),
      }));
      await page.route("**/api/ops/logs?*", (route) => route.fulfill({
        json: envelope({ first_cursor: "first", items: [{
          at: STAMP, log_id: "r_primary", request_id: RUN, source: "request",
          app: "weather", level: "INFO", message: "터치 열기 " + "x".repeat(300),
        }] }),
      }));
      await page.route("**/api/ops/timeline/" + RUN, (route) => {
        timelines++;
        const response = envelope({
          request_id: RUN,
          items: [{ at: STAMP, kind: "request", app: "weather", ref: RUN, summary: "터치 상세" }],
        });
        return route.fulfill({ json: {
          ...response, meta: { ...response.meta, request_id: NEW_LEDGER },
        } });
      });
      await login(page, "/admin/ops/logs");
      const row = page.locator('[data-slot="ops-log-row"]').filter({ hasText: "터치 열기" });
      const dialog = page.getByRole("dialog", { name: "선택 로그 상세" });
      await expect(row).toBeVisible();
      await expect(dialog).toHaveCount(0);
      expect(timelines).toBe(0);
      await row.tap();
      await expect(dialog.getByText("터치 상세")).toBeVisible();
      await expect(dialog.getByText("선택한 로그", { exact: true })).toBeVisible();
      await expect(dialog.getByText(RUN, { exact: true }).first()).toBeVisible();
      await expect(dialog).not.toContainText(NEW_LEDGER);
      await expect(dialog.getByText(/^응답 시간/)).toContainText("—");
      await expectMobileLogDetail(page);
      await dialog.getByRole("button", { name: "상세 닫기" }).tap();
      await expect(dialog).toHaveCount(0);
      await expect(row).toBeVisible();
      await expect(page).toHaveURL(/\/admin\/ops\/logs$/);
    });
  }
});

test("로그 원천·기간·수준·검색을 함께 보내고 실패와 부분 결과를 구분한다", async ({ page }) => {
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["logs"], topics: [], actions: [] }),
  }));
  const search = "한글 %_ &+?#";
  let latest: Record<string, string> = {};
  let attempts = 0;
  let lookups = 0;
  let offline = true;
  const unavailable = { name: "postgres", status: "unavailable", checked_at: STAMP };
  await page.route("**/api/ops/logs?*", (route) => {
    latest = Object.fromEntries(new URL(route.request().url()).searchParams);
    if (latest.q === search && ++attempts === 1) return route.fulfill({ status: 503 });
    const response = envelope({ first_cursor: "first", items: [] });
    if (latest.q === "원천 장애") {
      return route.fulfill({ json: { ...response, meta: { ...response.meta, sources: [unavailable] } } });
    }
    if (latest.q === search && !latest.cursor) {
      return route.fulfill({ json: { ...response, meta: {
        ...response.meta, page: { page_size: 9, next_cursor: "continue" },
        sources: [...response.meta.sources, { ...unavailable, name: "logs.search", reason: "LOG_SEARCH_LIMIT" }],
      } } });
    }
    return route.fulfill({ json: response });
  });
  await page.route("**/api/ops/timeline/" + RUN, (route) => {
    lookups++;
    if (offline) return route.fulfill({ status: 503 });
    const response = envelope({ request_id: RUN, items: [] });
    return route.fulfill({ json: { ...response, meta: { ...response.meta, sources: [unavailable] } } });
  });

  await login(page, "/admin/ops/logs");
  const ui = page.locator('[data-slot="ops-log-console"]');
  await expect(ui.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
  await expect(ui.getByText(/일부만 저장/)).toBeVisible();
  await expect(page.getByRole("button", { name: "실시간 로그 보기" })).toHaveCount(0);
  const sources = ui.getByRole("group", { name: "로그 원천" });
  for (const [label, source] of [["실행", "run"], ["감사", "audit"], ["요청", "request"], ["시스템", "system"]]) {
    await sources.getByRole("button", { name: label, exact: true }).click();
    await expect.poll(() => latest.source).toBe(source);
  }
  await ui.getByLabel("조회 기간").selectOption("1440");
  await ui.getByLabel("최소 로그 수준").selectOption("WARNING");
  const input = ui.getByLabel("로그 검색", { exact: true });
  await input.fill("원천 장애");
  await expect(ui.getByText("현재 받은 기록에서 일치하는 항목을 찾지 못했습니다.")).toBeVisible();
  await expect(ui.getByText("일부 원천에서 최신 기록을 받지 못했습니다.")).toBeVisible();
  await expect(ui.getByText("조건에 맞는 기록이 없습니다.")).toHaveCount(0);
  await input.fill(search);
  await expect(ui.getByRole("alert")).toContainText("로그를 불러오지 못했습니다.");
  expect(latest).toEqual({ source: "system", minutes: "1440", min_level: "WARNING", q: search, page_size: "9" });
  await ui.getByRole("button", { name: "다시 조회" }).click();
  await expect(ui.getByText("현재 페이지에서 일치하는 항목을 찾지 못했습니다.")).toBeVisible();
  await expect(ui.getByText("검색 한도에 도달했습니다. 다음 페이지에서 검색을 이어갈 수 있습니다.")).toBeVisible();
  await expect(ui.getByText("일부 원천에서 최신 기록을 받지 못했습니다.")).toHaveCount(0);
  await ui.getByRole("button", { name: "다음 페이지" }).click();
  await expect(ui.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
  expect(latest).toMatchObject({ cursor: "continue", q: search, source: "system", min_level: "WARNING" });
  await input.press("Enter");
  expect(lookups).toBe(0);
  await input.fill(RUN);
  await input.press("Enter");
  const inspector = ui.getByRole("region", { name: "선택 로그" });
  await expect(inspector.getByRole("alert")).toContainText("요청 기록을 불러오지 못했습니다.");
  offline = false;
  await inspector.getByRole("button", { name: "다시 조회" }).click();
  await expect(inspector.getByText("일부 원천의 기록이 누락됐습니다.")).toBeVisible();
  await expect(inspector.getByText("현재 받은 기록에는 이벤트가 없습니다.")).toBeVisible();
  await ui.getByRole("button", { name: "필터 초기화" }).click();
  await expect.poll(() => latest).toEqual({ source: "all", minutes: "60", page_size: "9" });
  await expect(input).toHaveValue("");
  await expect(inspector.getByText(RUN, { exact: true })).toHaveCount(0);
});

test("로그 권한 회수 시 열려 있던 상세와 검색을 비우고 재부여 후 새로 조회한다", async ({ page }) => {
  await page.clock.install();
  let allowed = true;
  let queries = 0;
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: allowed ? ["logs"] : ["calls"], topics: [], actions: [] }),
  }));
  await page.route("**/api/ops/logs?*", (route) => {
    queries++;
    return route.fulfill({ json: envelope({ first_cursor: "first", items: [] }) });
  });
  await page.route("**/api/ops/timeline/" + RUN, (route) => route.fulfill({
    json: envelope({ request_id: RUN, items: [
      { at: STAMP, kind: "request", ref: RUN, app: "weather", summary: "권한 변경 전 상세" },
    ] }),
  }));
  await login(page, "/admin/ops/logs");
  const input = page.getByLabel("로그 검색", { exact: true });
  await input.fill(RUN);
  await input.press("Enter");
  await expect(page.getByText("권한 변경 전 상세")).toBeVisible();
  await expect(page.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
  allowed = false;
  await page.clock.fastForward(31_000);
  await expect(page.getByText("이 환경에서 제공하지 않는 운영 화면입니다.")).toBeVisible();
  await expect(page.getByText("권한 변경 전 상세")).toHaveCount(0);
  const before = queries;
  allowed = true;
  await page.clock.fastForward(31_000);
  await expect(input).toHaveValue("");
  await expect(page.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
  expect(queries).toBeGreaterThan(before);
  await expect(page.getByText("권한 변경 전 상세")).toHaveCount(0);
});

test("다른 탭 로그아웃은 상세를 즉시 지우고 같은 권한으로 재로그인해도 복귀 검사를 기다린다", async ({ page, context }) => {
  let reads = 0;
  let release!: () => void;
  const resume = new Promise<void>((resolve) => { release = resolve; });
  let hold = false;
  await page.route("**/api/ops/capabilities", async (route) => {
    if (hold) await resume;
    await route.fulfill({ json: envelope({ capabilities: ["logs"], topics: [], actions: [] }) });
  });
  await page.route("**/api/ops/logs?*", (route) => {
    reads++;
    return route.fulfill({ json: envelope({ first_cursor: "first", items: [] }) });
  });
  await page.route("**/api/ops/timeline/" + RUN, (route) => route.fulfill({
    json: envelope({ request_id: RUN, items: [
      { at: STAMP, kind: "request", ref: RUN, app: "weather", summary: "이전 로그인 상세" },
    ] }),
  }));
  await login(page, "/admin/ops/logs");
  const input = page.getByLabel("로그 검색", { exact: true });
  await input.fill(RUN);
  await input.press("Enter");
  const previous = page.getByText("이전 로그인 상세");
  await expect(previous).toBeVisible();
  await expect(page.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();

  const other = await context.newPage();
  await other.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities: ["logs"], topics: [], actions: [] }),
  }));
  await other.goto("/admin/ops/timeline");
  await expect(other.getByRole("button", { name: "타임라인 보기" })).toBeVisible();
  await other.getByRole("button", { name: "로그아웃" }).click();
  await expect(other).toHaveURL(/\/login$/);
  await expect(previous).toHaveCount(0);
  await expect(input).toHaveCount(0);
  await expect(page.getByText(/세션 또는 권한을 확인할 수 없습니다/)).toBeVisible();

  await login(other, "/admin/ops/timeline");
  const before = reads;
  hold = true;
  const checking = page.waitForRequest("**/api/ops/capabilities");
  await page.bringToFront();
  await page.evaluate(() => window.dispatchEvent(new Event("focus")));
  await checking;
  await expect(page.getByText(/세션과 권한을 확인하고 있습니다|세션 또는 권한을 확인할 수 없습니다/)).toBeVisible();
  await expect(previous).toHaveCount(0);
  await expect(input).toHaveCount(0);
  expect(reads).toBe(before);
  release();
  await expect(input).toHaveValue("");
  await expect(page.getByText("조건에 맞는 기록이 없습니다.")).toBeVisible();
  expect(reads).toBeGreaterThan(before);
  await expect(previous).toHaveCount(0);
});

test("페이지를 떠나면 실시간 구독을 닫고 BFCache 복귀 인증 실패 시 다시 열지 않는다", async ({ page }) => {
  await logFixture(page).install();
  let closed = false;
  let sockets = 0;
  await page.routeWebSocket(WS_URL, (ws) => {
    sockets++;
    ws.onClose(() => { closed = true; });
    hello(ws, LEDGER);
  });
  await login(page, "/admin/ops/logs");
  await page.getByRole("button", { name: "실시간 로그 보기" }).click();
  await expect.poll(() => sockets).toBe(1);
  await expect(page.getByText("snapshot 10", { exact: true })).toBeVisible();
  await page.evaluate(() => window.dispatchEvent(new PageTransitionEvent("pagehide", { persisted: true })));
  await expect.poll(() => closed).toBe(true);
  await expect(page.getByText("snapshot 10", { exact: true })).toHaveCount(0);
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({ status: 401 }));
  const failed = page.waitForResponse((response) => response.url().endsWith("/api/ops/capabilities") && response.status() === 401);
  await page.evaluate(() => window.dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true })));
  await failed;
  await expect(page.getByText("세션 또는 권한을 확인할 수 없습니다.")).toBeVisible();
  await expect(page.getByRole("button", { name: "실시간 로그 보기" })).toHaveCount(0);
  expect(sockets).toBe(1);
});

const CALL = {
  call_id: "weather-out-1", target: "provider-" + "w".repeat(64), operation: "getForecast",
  method: "GET", status: 200, duration_ms: 15, started_at: STAMP, ended_at: STAMP,
  request_id: RUN, run_id: NEW_LEDGER, url: "https://private.invalid/hidden-path?query=private-value",
  body: "private-value",
};
const INBOUND = {
  at: STAMP, request_log_id: "weather-in-1", request_id: RUN, method: "GET",
  route: "/v1/weather/" + "r".repeat(70) + "?query=private-value#private-fragment", status: 200, duration_ms: 5,
  actor: "private-value", client: "private-value", body: "private-value",
};
const OUTBOUND = {
  items: [{ target: CALL.target, calls: 21, errors: 1, p95_ms: 42, last_call_at: STAMP }],
};

async function callFixture(page: Page, capabilities = ["calls", "logs", "dagster"]) {
  await page.route("**/api/ops/capabilities", (route) => route.fulfill({
    json: envelope({ capabilities, topics: [], actions: [] }),
  }));
  await page.route("**/api/ops/dependencies", (route) => route.fulfill({
    json: envelope({ items: [{ name: CALL.target, status: "ok", ended_at: STAMP }] }),
  }));
  await page.route("**/api/ops/calls/outbound?hours=24", (route) => route.fulfill({ json: envelope(OUTBOUND) }));
  await page.route("**/api/ops/calls?*", (route) => route.fulfill({ json: envelope({ items: [CALL] }) }));
  await page.route("**/api/ops/calls/" + CALL.call_id, (route) => route.fulfill({ json: envelope(CALL) }));
  await page.route("**/api/ops/calls/inbound?*", (route) => {
    const params = new URL(route.request().url()).searchParams;
    const later = params.get("cursor") === "after+/=";
    const response = envelope({ items: later ? [] : [INBOUND] });
    return route.fulfill({ json: {
      ...response, meta: { ...response.meta, page: { page_size: 50, next_cursor: later ? null : "after+/=" } },
    } });
  });
}

async function checkCallWidth(page: Page, table: Locator) {
  await expect(table).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)).toBeLessThanOrEqual(1);
  expect(await table.evaluate((el) => {
    const box = el.parentElement!;
    return box.scrollWidth - box.clientWidth;
  })).toBeLessThanOrEqual(1);
}

/** 터치 화면에서는 호출 표의 단추와 링크가 모두 44px 이상이다. 폭이 아니라 손가락으로 쓰는 화면인지로 정해진다. */
async function checkCallTouchHeight(table: Locator) {
  await expect(table.getByRole("button", { name: /JSON 보기/ })).toBeVisible();
  const heights = await table.locator("tbody :is(a, button)").evaluateAll((items) =>
    items.map((el) => [el.textContent, el.getBoundingClientRect().height] as const));
  expect(heights.length).toBeGreaterThan(1);
  expect(heights.filter(([, height]) => height < 43.5)).toEqual([]);
}

async function inspectCallJson(page: Page, table: Locator) {
  await table.getByRole("button", { name: /JSON 보기/ }).click();
  const json = page.locator('[data-slot="json-viewer"]');
  await expect(json).toContainText(RUN);
  await expect(json).not.toContainText(/private-|private\.invalid|hidden-path/);
  await page.keyboard.press("Escape");
  await expect(json).toHaveCount(0);
}

for (const [width, touch] of [[320, true], [390, true], [768, false], [1024, false], [1100, true], [1440, false]] as const) {
  test.describe(() => {
  test.use({ hasTouch: touch, isMobile: touch });
  test("API 호출 집계·표본·커서·상세 " + width + (touch ? " 터치" : ""), async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    await callFixture(page);
    const inbound: URLSearchParams[] = [];
    page.on("request", (request) => {
      const url = new URL(request.url());
      if (url.pathname.endsWith("/calls/inbound")) inbound.push(url.searchParams);
    });
    await login(page, "/admin/ops/calls");
    const explorer = page.locator('[data-slot="ops-call-explorer"]');
    await expect(page.getByText(/저장된 표본/)).toBeVisible();
    const target = explorer.getByRole("button", { name: CALL.target });
    await expect(target).toBeVisible();
    const aggregate = explorer.getByRole("table", { name: "상위 API별 아웃바운드 집계" });
    await checkCallWidth(page, aggregate);
    expect(await aggregate.locator('[data-call-field="target"]').evaluate((el) =>
      getComputedStyle(el, "::before").content)).toBe(width < 1440 ? '"대상"' : "none");
    expect(inbound).toHaveLength(0);
    await explorer.getByRole("tab", { name: "의존성 상태" }).click();
    await expect(explorer.getByRole("list", { name: "의존 서비스 상태" })).toContainText(CALL.target);
    await explorer.getByRole("tab", { name: "인바운드 요청" }).click();
    const requests = explorer.getByRole("table", { name: "인바운드 요청" });
    const href = "/admin/ops/timeline/" + RUN;
    const request = await expectInboundCall(page, {
      requestId: RUN, href, expected: "weather-in-1", forbidden: /private-|private\.invalid|hidden-path/,
    });
    await explorer.getByRole("button", { name: "다음", exact: true }).click();
    await expect(requests).toContainText("기록된 인바운드 요청이 없습니다.");
    expect(inbound.at(-1)?.get("cursor")).toBe("after+/=");
    await explorer.getByRole("button", { name: "처음", exact: true }).click();
    await expect(requests.getByRole("link", { name: RUN })).toBeVisible();
    await page.route("**/api/ops/timeline/" + RUN, route => route.fulfill({
      json: envelope({ request_id: RUN, items: [
        { at: STAMP, kind: "request", ref: RUN, app: "weather", summary: "호출 표본 상세" },
      ] }),
    }));
    await expectCallTimeline(page, request, href, "호출 표본 상세");
    await page.goto("/admin/ops/calls");
    await explorer.getByRole("tab", { name: "상위 API별" }).click();
    const filtered = page.waitForRequest("**/api/ops/calls?*");
    await target.click();
    expect(new URL((await filtered).url()).searchParams.get("target")).toBe(CALL.target);
    const calls = explorer.getByRole("table", { name: "아웃바운드 호출" });
    await expect(calls.getByRole("link", { name: NEW_LEDGER })).toHaveAttribute("href", "/admin/ops/dagster/runs/" + NEW_LEDGER);
    await checkCallWidth(page, calls);
    if (touch) await checkCallTouchHeight(calls);
    await inspectCallJson(page, calls);
    await calls.getByRole("button", { name: /호출 .* 상세/ }).click();
    await expect(page).toHaveURL(/\/admin\/ops\/calls\/weather-out-1$/);
    const detail = page.getByRole("table", { name: "아웃바운드 호출" });
    await expect(detail).toContainText(CALL.target);
    await checkCallWidth(page, detail);
    if (touch) await checkCallTouchHeight(detail);
    await inspectCallJson(page, detail);
  });
  });
}

test("API 호출 조회 실패는 빈 집계·요청·호출과 구분하고 다시 시도한다", async ({ page }) => {
  await callFixture(page, ["calls", "logs"]);
  for (const pattern of ["calls/outbound?*", "calls/inbound?*", "calls?*"]) {
    await page.route("**/api/ops/" + pattern, (route) => route.fulfill({ status: 503 }), { times: 1 });
  }
  await login(page, "/admin/ops/calls");
  const ui = page.locator('[data-slot="ops-call-explorer"]');
  for (const [tab, empty] of [
    ["상위 API별", "집계할 아웃바운드 호출이 없습니다."],
    ["인바운드 요청", "기록된 인바운드 요청이 없습니다."],
    ["아웃바운드 호출", "조건에 맞는 호출이 없습니다."],
  ]) {
    await ui.getByRole("tab", { name: tab }).click();
    await expect(ui.getByRole("alert")).toContainText("불러오지 못했습니다.");
    await expect(ui.getByText(empty)).not.toBeVisible();
    if (tab === "아웃바운드 호출") {
      await expect(ui.locator('[data-slot="ops-outbound-call-table"]')).toHaveCount(0);
    }
    await ui.getByRole("button", { name: "다시 시도" }).click();
    await expect(ui.getByRole("alert")).toHaveCount(0);
    await expect(ui.getByRole("table")).toContainText(tab === "상위 API별" ? CALL.target : RUN);
    await expect(ui.getByRole("link", { name: NEW_LEDGER })).toHaveCount(0);
  }
});

test("API 호출 권한만 주어지면 집계와 의존성만 조회한다", async ({ page }) => {
  await callFixture(page, ["calls"]);
  const reads: string[] = [];
  page.on("request", (request) => {
    const path = new URL(request.url()).pathname;
    if (path.startsWith("/api/ops/calls") && !path.endsWith("/outbound")) reads.push(path);
  });
  await login(page, "/admin/ops/calls");
  const ui = page.locator('[data-slot="ops-call-explorer"]');
  await expect(ui.getByText(CALL.target, { exact: true })).toBeVisible();
  await expect(ui.getByRole("tab")).toHaveText(["상위 API별", "의존성 상태"]);
  await expect(ui.getByRole("button", { name: CALL.target })).toHaveCount(0);
  await expect(page.getByRole("search", { name: "요청 탐색" })).toHaveCount(0);
  await page.goto("/admin/ops/calls/" + CALL.call_id);
  await expect(page.getByText("이 환경에서 제공하지 않는 운영 화면입니다.")).toBeVisible();
  expect(reads).toEqual([]);
});

test("API 호출 권한이 없으면 목록과 상세 URL에서 조회하지 않는다", async ({ page }) => {
  await callFixture(page, ["logs"]);
  let reads = 0;
  page.on("request", (request) => {
    if (/\/api\/ops\/(calls|dependencies)/.test(request.url())) reads++;
  });
  await login(page, "/admin/ops/calls");
  const denied = page.getByText("이 환경에서 제공하지 않는 운영 화면입니다.");
  await expect(denied).toBeVisible();
  await page.goto("/admin/ops/calls/" + CALL.call_id);
  await expect(denied).toBeVisible();
  expect(reads).toBe(0);
});

test("API 호출 403은 이미 읽은 집계와 검색을 지운다", async ({ page }) => {
  await callFixture(page);
  await page.route("**/api/ops/calls/inbound?*", (route) => route.fulfill({ status: 403 }));
  await login(page, "/admin/ops/calls");
  await expect(page.getByRole("button", { name: CALL.target })).toBeVisible();
  await page.getByRole("tab", { name: "인바운드 요청" }).click();
  await expect(page.getByText(/세션 또는 권한을 확인할 수 없습니다/)).toBeVisible();
  await expect(page.locator('[data-slot="ops-call-explorer"]')).toHaveCount(0);
  await expect(page.getByRole("search", { name: "요청 탐색" })).toHaveCount(0);
});

async function rejectLogSubscription(page: Page, code: "UNAVAILABLE" | "SCOPE_DENIED") {
  await logFixture(page).install();
  let subscriptions = 0;
  let closed = false;
  let reject!: () => void;
  await page.routeWebSocket(WS_URL, (ws) => {
    ws.onClose(() => { closed = true; });
    ws.onMessage((message) => {
      const frame = JSON.parse(String(message));
      if (frame.type !== "subscribe") return;
      subscriptions++;
      reject = () => ws.send(JSON.stringify({
        type: "error", id: frame.id, code, message: "private-server-detail",
      }));
    });
    hello(ws, LEDGER);
  });
  await login(page, "/admin/ops/logs");
  await page.getByRole("button", { name: "실시간 로그 보기" }).click();
  await expect.poll(() => subscriptions).toBe(1);
  await expect(page.getByText("snapshot 10", { exact: true })).toBeVisible();
  reject();
  return { subscriptions: () => subscriptions, closed: () => closed };
}

test("실시간 로그 구독 거절은 서버 원문 없이 코드로 안내한다", async ({ page }) => {
  const live = await rejectLogSubscription(page, "UNAVAILABLE");
  await expect(page.locator('[data-slot="ops-live-rejected"]')).toContainText("UNAVAILABLE");
  await expect(page.locator("body")).not.toContainText("private-server-detail");
  await page.getByRole("button", { name: "기간별 로그 검색으로 돌아가기" }).click();
  await expect(page.locator('[data-slot="ops-live-rejected"]')).toHaveCount(0);
  expect(live.subscriptions()).toBe(1);
});

test("실시간 로그 구독 권한이 거부되면 연결을 닫고 조회한 로그를 지운다", async ({ page }) => {
  const live = await rejectLogSubscription(page, "SCOPE_DENIED");
  await expect(page.getByText("세션 또는 권한을 확인할 수 없습니다.")).toBeVisible();
  await expect.poll(live.closed).toBe(true);
  await expect(page.getByText("snapshot 10", { exact: true })).toHaveCount(0);
  await expect(page.getByRole("button", { name: "기간별 로그 검색으로 돌아가기" })).toHaveCount(0);
  await expect(page.locator('[data-slot="ops-live-rejected"]')).toHaveCount(0);
  await expect(page.locator("body")).not.toContainText("private-server-detail");
  expect(live.subscriptions()).toBe(1);
});

test.describe("모바일 로그 검색", () => {
  test.use({ hasTouch: true, viewport: { width: 390, height: 660 } });
  test("검색 응답 대기와 필터 초기화 중 스크롤·검색 위치 유지", async ({ page }) => {
    await page.route("**/api/ops/capabilities", (route) => route.fulfill({
      json: envelope({ capabilities: ["logs"], topics: [], actions: [] }),
    }));
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    await page.route("**/api/ops/logs?*", async (route) => {
      if (new URL(route.request().url()).searchParams.has("q")) await gate;
      const items = Array.from({ length: 9 }, (_, index) => ({
        at: STAMP, log_id: String(index), source: "system", app: "weather", level: "INFO", message: "진단 " + index,
      }));
      await route.fulfill({ json: envelope({ first_cursor: "first", items }) });
    });
    await login(page, "/admin/ops/logs");
    await expect(page.getByText("진단 0", { exact: true })).toBeVisible();
    const field = page.getByRole("textbox", { name: "로그 검색" });
    const stable = await captureLogSearchPosition(page, 52);
    const requested = page.waitForRequest((request) => new URL(request.url()).searchParams.get("q") === "진단");
    try {
      await field.fill("진단");
      await requested;
      await stable();
      await page.getByRole("button", { name: "필터 초기화" }).tap();
      await expect(field).toHaveValue("");
      await expect(page.getByText("진단 0", { exact: true })).toBeVisible();
      await stable();
    } finally {
      release();
    }
  });
});
