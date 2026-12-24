// SPDX-License-Identifier: GPL-3.0-or-later
// 수집 일정 화면. 공용 화면의 세부는 Common이 시험하고, 여기서는 이 앱의 경로·권한·요청이 이어지는지 본다.
import type {
  OpsCollection, OpsCollectionDetail, OpsCollectionLive, OpsCollectionLoad, OpsCollectionPreview, OpsCollectionTimeline, OpsTimelineRow,
} from "@kor-travel/ui/ops";
import { expect, test, type Page, type Request } from "@playwright/test";

const ID = "ef134dd4-eab2-44e2-9961-1c3e7bf8765e";
const SCHEDULE = "three_hourly_open_meteo_current_weather";
const LOCKED = "hourly_kma_ultra_short_nowcast";
const NOW = Date.now();
const at = (minutes: number) => new Date(NOW + minutes * 60_000).toISOString();
const every3 = { cron: "47 */3 * * *", text: "0시부터 3시간마다, 47분", notes: [] };
const every6 = { cron: "47 */6 * * *", text: "0시부터 6시간마다, 47분", notes: [] };
const permission = (action: "schedule.set_cron" | "schedule.clear_cron", disabled_reason: string | null): OpsCollection["allowed_actions"][number] =>
  ({ action, disabled_reason, tier: 1 });

const open: OpsCollection = {
  schedule: SCHEDULE, label: "Open-Meteo 현재 날씨", kind: "data", kind_label: "현재 날씨", provides: "지점별 현재 날씨",
  applied: true, problem: null, revision: 4, current: every3, default: every3,
  recommended: { ...every3, reason: "제공처가 갱신하는 간격에 맞습니다.", decided_by_owner: false },
  matches_recommended: true, enabled: true, seasonal: false, cadence: null, next_run_at: at(40), next_run_may_skip: false,
  crowded_runs: 0, crowd: null, recent_together: 1, last_load: null,
  last_run: { run_id: ID, started_at: at(-140), seconds: 95, status: "SUCCESS" },
  edit: { editable: ["interval", "time"], locked_reason: null, min_interval_seconds: 3600, max_interval_seconds: 86_400 },
  allowed_actions: [permission("schedule.set_cron", null), permission("schedule.clear_cron", "NOT_OVERRIDDEN")],
};
const locked: OpsCollection = {
  ...open, schedule: LOCKED, label: "초단기실황", kind_label: "관측",
  edit: { editable: [], locked_reason: "소유자가 정한 주기", min_interval_seconds: null, max_interval_seconds: null },
  allowed_actions: [permission("schedule.set_cron", "SCHEDULE_LOCKED")],
};
// 일정이 아니라 감지기가 위치마다 때를 보고 띄우는 수집. 보기만 한다.
const perTarget = { cron: "", text: "대상마다 다름", notes: ["183일마다"] };
const addresses: OpsCollection = {
  ...open, schedule: "address_refresh", label: "위치 주소 갱신", kind: "place", kind_label: "장소", provides: "위치의 주소",
  current: perTarget, default: perTarget, recommended: { ...perTarget, reason: "대상마다 앱에서 정합니다.", decided_by_owner: false },
  revision: 0, next_run_at: null, crowded_runs: null, recent_together: null, allowed_actions: [],
  edit: { editable: [], locked_reason: "대상마다 앱에서 정하는 간격", min_interval_seconds: null, max_interval_seconds: null },
  targets: { count: 120, due: 0, min_interval_seconds: 183 * 86_400, max_interval_seconds: 183 * 86_400, next_check_at: at(3 * 1440) },
};
const row: OpsTimelineRow = {
  app: "날씨", own: true, schedule: SCHEDULE, label: open.label, seasonal: false, cadence: null,
  typical_seconds: 95, long_seconds: 140, next_run_at: at(40), runs: [{ start: at(-140), may_skip: false }],
};
const day = new Date(NOW + 9 * 3_600_000).toISOString().slice(0, 10);
const midnight = Date.parse(day + "T00:00:00+09:00");
const timeline: OpsCollectionTimeline = {
  start: new Date(midnight).toISOString(), end: new Date(midnight + 86_400_000).toISOString(), now: at(0),
  crowd_limit: 4, recent_max: null, missing: [], rows: [row], counts: [],
};
const load: OpsCollectionLoad = {
  run_id: ID, started_at: at(-140), seconds: 95, cpu_seconds: 12, peak_rss_bytes: 310_000_000, unusual: [],
  read_bytes: 0, write_bytes: 0, db_active_seconds: 3, db_lock_seconds: 0, db_read_bytes: 0, db_wal_bytes: 0,
};
const live: OpsCollectionLive = {
  server: { cpu_count: 4, cpu_pct: 21, io_wait_pct: 1, mem_total_bytes: 8e9, mem_used_bytes: 4e9 }, db: null, runs: [],
};
const detail: OpsCollectionDetail = {
  collection: open, calls_yesterday: null, loads: [load], usual: [], recommended_crowded_runs: 0,
  about: {
    source: "Open-Meteo", source_update: "한 시간마다", terms: null, to_confirm: [], apply: { state: "not_required", url: null },
    docs: { state: "url", url: "https://open-meteo.com/en/docs" }, quota: { state: "to_confirm", daily_limit: null, daily_share: null },
  },
  changes: [{ at: at(-3000), actor: "weather-admin", before: every6.text, after: every3.text, reason: "원래 간격으로 되돌림", applied: true }],
};

function preview(cron: string): OpsCollectionPreview {
  const after = cron === every6.cron ? every6 : { cron, text: cron, notes: [] };
  const side = (view: typeof every3, runs: number) => ({ view, runs_per_day: runs, calls_per_day: null, crowded: [], next_run_at: at(40) });
  return {
    revision: 4, daily_share: null, before: side(every3, 8), after: cron === every3.cron ? side(every3, 8) : side(after, 4),
    blockers: [], warnings: [], timeline, timeline_before: row,
  };
}

const envelope = (data: unknown) => ({ data, meta: {
  request_id: ID, duration_ms: 1, generated_at: at(0), page: null, live_cursor: null, ledger_id: null,
  sources: [{ name: "dagster", status: "ok", checked_at: at(0) }],
} });

type Answer = { status: number; body: unknown };

/** 수집 화면이 읽는 주소를 모두 막는다. `saved`는 저장 요청의 답, `checked`는 결과를 다시 물을 때의 답이다. */
async function install(page: Page, { actions, saved, checked, targets }: {
  actions: string[]; saved?: Answer; checked?: Answer; targets?: Pick<NonNullable<OpsCollection["targets"]>, "count" | "due" | "none_reason">;
}) {
  const state = { item: open, lists: 0, sent: [] as Request[], checks: [] as string[], unexpected: [] as string[] };
  await page.route("**/api/weather/v1/admin/me", (route) => route.fulfill({
    json: { data: { actor: "admin", roles: ["viewer", "operator", "admin"] }, meta: {} },
  }));
  await page.route("**/api/ops/**", (route) => {
    const request = route.request();
    const path = new URL(request.url()).pathname.replace("/api/ops/", "");
    if (request.method() === "POST" && path === "actions") {
      state.sent.push(request);
      if (saved) return route.fulfill({ status: saved.status, json: saved.body });
    }
    if (request.method() === "GET" && path.startsWith("actions/")) {
      state.checks.push(path.slice("actions/".length));
      if (checked) return route.fulfill({ status: checked.status, json: checked.body });
    }
    const found: Record<string, unknown> = {
      capabilities: { capabilities: ["dagster", "logs"], topics: [], actions },
      collections: { items: [state.item, locked, { ...addresses, targets: { ...addresses.targets!, ...targets } }] }, "collections/timeline": timeline, "collections/live": live,
      ["collections/" + SCHEDULE]: { ...detail, collection: state.item },
      ["collections/" + SCHEDULE + "/preview"]: preview(new URL(request.url()).searchParams.get("cron") ?? ""),
    };
    if (path === "collections") state.lists += 1;
    if (request.method() === "GET" && path in found) return route.fulfill({ json: envelope(found[path]) });
    state.unexpected.push(request.method() + " " + path);
    return route.fulfill({ status: 404, json: {} });
  });
  return state;
}

async function login(page: Page, to: string) {
  await page.goto("/login?next=" + encodeURIComponent(to));
  await page.locator('input[name="username"]').fill("admin");
  await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD!);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  await expect.poll(() => new URL(page.url()).pathname, { timeout: 30_000 }).toBe(to);
}

const fits = (page: Page) => expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
const accepted = (applied: boolean) => ({ status: applied ? 200 : 202, body: envelope({
  action_id: ID, action: "schedule.set_cron", target: { kind: "schedule", id: SCHEDULE }, result: "accepted", reason_code: null,
  effect: { before: every3.text, after: every6.text, before_cron: every3.cron, after_cron: every6.cron, revision: 5, applied },
}) });

async function edit(page: Page) {
  await page.getByRole("button", { name: open.label + " 주기 바꾸기" }).click();
  const dialog = page.getByRole("dialog", { name: open.label + " 주기 바꾸기" });
  await expect(dialog).toBeVisible();
  await dialog.getByLabel("간격", { exact: true }).selectOption({ label: "6시간마다" });
  // 640px보다 좁으면 표 대신 목록으로 보인다.
  const compared = page.viewportSize()!.width < 640 ? "list" : "table";
  await expect(dialog.getByRole(compared, { name: "바꾸기 전과 뒤" })).toContainText(every6.text);
  await dialog.getByLabel("바꾸는 이유").fill("호출을 줄입니다");
  return dialog;
}

for (const width of [390, 1100, 1440]) test("수집 간격을 바꾸고 목록을 다시 읽는다 " + width, async ({ page }) => {
  await page.setViewportSize({ width, height: 910 });
  const state = await install(page, { actions: ["schedule.set_cron", "schedule.clear_cron"], saved: accepted(true) });
  await login(page, "/admin/ops/collections");
  await expect(page.getByRole("heading", { name: "수집 일정", level: 1 })).toBeVisible();
  await expect(page.getByRole("heading", { name: "수집 3개" })).toBeVisible();
  // 좁은 화면은 카드, 넓은 화면은 표 하나만 보인다.
  await expect(page.getByRole("list", { name: "수집", exact: true })).toHaveCount(width < 1280 ? 1 : 0);
  await expect(page.getByRole("table", { name: "수집", exact: true })).toHaveCount(width < 1280 ? 0 : 1);
  await expect(page.getByText("소유자가 정한 주기").filter({ visible: true })).toHaveCount(1);
  for (const { label } of [locked, addresses]) await expect(page.getByRole("button", { name: label + " 주기 바꾸기" })).toHaveCount(0);
  await expect(page.getByText("확인하는 때는 대상마다 다름, 대상 120개").filter({ visible: true })).toHaveCount(1);
  await fits(page);
  const change = (await page.getByRole("button", { name: open.label + " 주기 바꾸기" }).boundingBox())!;
  expect(change.x).toBeGreaterThanOrEqual(0);
  expect(change.x + change.width).toBeLessThanOrEqual(width);
  // 옆 메뉴를 펼친 1440px에서 마지막 칸의 글이 표 밖으로 잘리지 않는다.
  if (width >= 1280) expect(await page.getByRole("table", { name: "수집", exact: true })
    .evaluate((table) => table.parentElement!.scrollWidth - table.parentElement!.clientWidth)).toBe(0);

  const dialog = await edit(page);
  await fits(page);
  const before = state.lists;
  state.item = { ...open, revision: 5, current: every6, matches_recommended: false };
  await dialog.getByRole("button", { name: "저장", exact: true }).click();
  await expect(dialog).toHaveCount(0);
  await expect(page.getByText(open.label + " 주기를 바꿨습니다.", { exact: true })).toBeVisible();
  await expect.poll(() => state.lists).toBeGreaterThan(before);
  await expect(page.getByText(every6.text).filter({ visible: true }).first()).toBeVisible();
  expect(state.sent).toHaveLength(1);
  expect(state.sent[0]!.postDataJSON()).toMatchObject({
    action: "schedule.set_cron", target: { kind: "schedule", id: SCHEDULE }, reason: "호출을 줄입니다",
    params: { cron: every6.cron, expected_cron: every3.cron, expected_revision: 4 },
  });
  expect(state.unexpected).toEqual([]);
});

for (const reason of ["인증키를 넣지 않음", "자동 갱신을 꺼 둠", null]) test("주소 갱신의 대상이 없는 까닭을 보인다 " + (reason ?? "까닭 없음"), async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 910 });
  await install(page, { actions: [], targets: { count: 0, due: 0, none_reason: reason } });
  await login(page, "/admin/ops/collections");
  await expect(page.getByRole("listitem").filter({ hasText: addresses.label })).toContainText(reason ?? "대상 없음");
});

test("결과를 모르면 같은 요청의 결과를 다시 묻고, 반영이 늦으면 저장만 됐다고 알린다", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 910 });
  const state = await install(page, { actions: ["schedule.set_cron"], saved: { status: 503, body: {} }, checked: accepted(false) });
  await login(page, "/admin/ops/collections");
  const dialog = await edit(page);
  await dialog.getByRole("button", { name: "저장", exact: true }).click();
  await expect(dialog.getByRole("alert")).toContainText("저장됐는지 확인하지 못했습니다");
  await dialog.getByRole("button", { name: "다시 확인", exact: true }).click();
  await expect(page.getByText(/아직 반영하지 못해 몇 분 안에 다시 시도합니다/)).toBeVisible();
  // 다시 저장하지 않고 처음 보낸 요청의 결과를 묻는다.
  expect(state.sent).toHaveLength(1);
  expect(state.checks).toEqual([state.sent[0]!.headers()["idempotency-key"]]);
});

test("바꿀 권한이 없으면 보기만 한다", async ({ page }) => {
  const state = await install(page, { actions: [] });
  await login(page, "/admin/ops/collections");
  await expect(page.getByRole("link", { name: open.label }).filter({ visible: true }).first()).toBeVisible();
  await expect(page.getByRole("button", { name: /주기 바꾸기/ })).toHaveCount(0);
  await page.getByRole("link", { name: open.label }).filter({ visible: true }).first().click();
  await expect(page).toHaveURL(new RegExp("/admin/ops/collections/" + SCHEDULE + "$"));
  await expect(page.getByRole("heading", { name: open.label, level: 2 })).toBeVisible();
  await expect(page.getByRole("button", { name: "다르게 바꾸기" })).toHaveCount(0);
  expect(state.sent).toHaveLength(0);
});

test("좁은 화면에서 부하와 수집 설명을 연다", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 910 });
  const state = await install(page, { actions: ["schedule.set_cron"] });
  await login(page, "/admin/ops/collections");
  await page.getByRole("navigation", { name: "수집 화면" }).getByRole("link", { name: "부하" }).click();
  await expect(page).toHaveURL(/\/admin\/ops\/collections\/load$/);
  await expect(page.getByRole("heading", { name: "지금 서버" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "실행 기록" })).toBeVisible();
  await fits(page);
  await page.goto("/admin/ops/collections/" + SCHEDULE);
  await expect(page.getByRole("list", { name: "바꾼 기록" })).toContainText("원래 간격으로 되돌림");
  await expect(page.getByRole("button", { name: "다르게 바꾸기" })).toBeVisible();
  await fits(page);
  expect(state.unexpected).toEqual([]);
});
