import { readFileSync } from "node:fs";
import { expect, test, type Page } from "@playwright/test";

// 좁은 화면의 날씨 시트와 지역 점을 fixture로 확인한다. 운영 API·실제 타일은 쓰지 않는다.
// 배경지도 단추는 지도 키가 있어야 나오므로 타일 fixture 서버에서도 같은 시험을 돌린다.
const REGIONS = [["서울특별시", 37.56, 126.98], ["인천광역시", 37.46, 126.7], ["강원특별자치도", 37.8, 128.2], ["경기도", 37.1, 127.3], ["충청북도", 36.8, 127.7], ["전북특별자치도", 35.8, 127.1], ["경상북도", 36.4, 128.7]] as const;
const locations = REGIONS.map(([name, latitude, longitude], index) => ({ location_id: `region-${index}`, name, sido_name: name, sigungu_name: null, latitude, longitude, nx: null, ny: null, region_code: null, enabled: true, metadata: {} }));

function weather(location_id: string) {
  const now = new Date();
  const hour = new Date(now); hour.setUTCMinutes(0, 0, 0);
  const value = (metric_key: string, value_number: number | null, unit: string | null, target_at: string, value_text: string | null = null) => ({
    value_id: `${location_id}-${metric_key}-${target_at}`, location_id, provider: "python-kma-api", dataset_key: "short", weather_domain: "weather",
    forecast_style: "short", metric_key, value_number, value_text, unit, target_at, issued_at: now.toISOString(), collected_at: now.toISOString(), source_record_key: "fixture" });
  const latest = [value("T1H", -3.4, "°C", now.toISOString()), value("REH", 45, "%", now.toISOString()), value("VEC", 315, "deg", now.toISOString()), value("WSD", 5.2, "m/s", now.toISOString())];
  const forecast = Array.from({ length: 12 }, (_, index) => new Date(hour.getTime() + index * 3_600_000).toISOString())
    .flatMap((at, index) => [value("TMP", -4 + index, "°C", at), value("SKY", 3, null, at, "구름많음"), value("POP", 30, "%", at)]);
  return { latest, forecast };
}

type AlertCase = "other" | "exact" | "partial" | "late" | "unconfirmed" | "marine";

function alertData(scenario?: AlertCase) {
  if (!scenario) return { alerts: [] };
  const alerts = scenario === "marine" ? [] : [{
    value_id: "fixture-alert", value_text: "강풍주의보", metric_name: "강풍", severity: "주의보",
    scope: scenario === "partial" ? "partial" : "exact",
    issued_at: scenario === "other" ? null : "2026-12-26T08:00:00Z",
    alert_state: scenario === "other" ? undefined : scenario === "unconfirmed" ? "expiry_unconfirmed" : "active",
  }];
  return { alerts, alert_context: {
    mapping_status: scenario === "partial" ? "partial" : "exact",
    collection_status: scenario === "late" ? "delayed" : "fresh",
    last_success_at: "2026-12-26T08:00:00Z", evaluated_at: "2026-12-26T08:20:00Z",
    marine_coverage: "not_checked", total_count: scenario === "partial" ? 4 : alerts.length, truncated: scenario === "partial",
  } };
}

type Markers = "ready" | "pending" | "failed";
async function open(page: Page, size: { width: number; height: number }, options: { alert?: AlertCase; names?: string; blank?: string; missing?: string; boundary?: "failed"; now?: "missing"; sigungu?: string } = {}) {
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  await page.setViewportSize(size);
  await page.route("**/req/wmts/1.0.0/layout-tile-fixture-only/**", (route) => route.fulfill({ contentType: "image/png", body: readFileSync("e2e/fixtures/vworld-tile.png"), headers: { "access-control-allow-origin": "*" } }));
  const state = { markers: "ready" as Markers, release: () => {} };
  const rows = locations.map((row) => ({ ...row, name: options.names ?? row.name, sigungu_name: options.sigungu ?? row.sigungu_name }));
  await page.route("**/api/weather/**", async (route) => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith("/markers")) {
      if (state.markers === "pending") await new Promise<void>((resolve) => { state.release = resolve; });
      if (state.markers === "failed") return route.fulfill({ status: 422, json: { detail: "시험 실패" } });
      return route.fulfill({ json: { data: url.searchParams.getAll("location_id").filter((id) => id !== options.missing).map((id) => ({
        location_id: id, ...(id === options.blank ? { latest: [], forecast: [] } : weather(id)), ...alertData(id === "region-0" ? options.alert : undefined), measurement_point: null })), meta: {} } });
    }
    const id = url.pathname.split("/").at(-2)!;
    if (url.pathname.endsWith("/admin/me")) return route.fulfill({ json: { data: { actor: "admin", roles: ["viewer", "operator", "admin"] }, meta: {} } });
    const data = url.pathname.endsWith("/locations") ? rows : url.pathname.endsWith("/latest") ? (options.now ? [] : weather(id).latest)
      : url.pathname.endsWith("/forecast") ? weather(id).forecast.slice(options.now ? 9 : 0) : [];
    return route.fulfill({ json: { data, meta: {} } });
  });
  // 고른 곳을 둘러싼 네모를 경계로 돌려준다.
  await page.route("**/api/region-boundary?*", (route) => {
    if (options.boundary) return route.fulfill({ status: 503, json: { detail: "시험 실패" } });
    const query = new URL(route.request().url()).searchParams;
    const lat = Number(query.get("lat")), lon = Number(query.get("lon"));
    const [west, south, east, north] = [lon - 0.6, lat - 0.5, lon + 0.6, lat + 0.5];
    return route.fulfill({ json: { data: { level: "sido", code: "11", name: "시험 경계", bbox: [west, south, east, north],
      feature: { type: "Feature", properties: { ctprvn_cd: "11", ctp_kor_nm: "시험 경계" }, geometry: { type: "Polygon", coordinates: [[[west, south], [east, south], [east, north], [west, north], [west, south]]] } } } } });
  });
  return state;
}
async function login(page: Page) {
  await page.goto("/login?next=/weather");
  await page.locator('input[name="username"]').fill("admin");
  await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD!);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  await expect(page.locator(".kt-map-coordinates")).toContainText("z 7.2", { timeout: 30_000 });
}
const marker = (page: Page, name: string) => page.locator(".weather-region-marker").filter({ has: page.getByRole("button", { name: new RegExp(`^${name}:`) }) });
const sheet = (page: Page) => page.locator(".weather-sheet");
async function select(page: Page, name = "서울특별시") {
  await page.getByRole("tab", { name: "목록", exact: true }).click();
  await page.locator(".location-list").getByRole("button").filter({ hasText: name }).first().click();
  await expect(sheet(page)).toHaveAttribute("data-expanded", "false");
  // 올라오는 움직임이 끝난 자리에서 잰다.
  await expect.poll(() => sheet(page).evaluate((element) => Math.round(innerHeight - element.getBoundingClientRect().bottom))).toBe(0);
}

test("날씨 상세는 하단 안전 영역만큼 높이를 늘려 예보를 가리지 않는다", async ({ page, browserName }) => {
  test.skip(browserName !== "chromium", "안전 영역 모의는 Chromium CDP에서 지원한다.");
  await open(page, { width: 390, height: 844 });
  await login(page);
  await expect(page.locator('meta[name="viewport"]')).toHaveAttribute("content", /viewport-fit=cover/);
  await select(page);
  const detail = sheet(page);
  const height = () => detail.evaluate((node) => node.getBoundingClientRect().height);
  const initial = await height();
  const client = await page.context().newCDPSession(page);
  try {
    await client.send("Emulation.setSafeAreaInsetsOverride", { insets: { bottom: 32 } });
    await expect(detail).toHaveCSS("padding-bottom", "32px");
    await expect.poll(height).toBeCloseTo(initial + 32, 0);
    await expect(detail.getByText(/^\d\d:\d\d 수집$/)).toBeInViewport({ ratio: 1 });
    expect(await detail.locator(".kt-detail-sheet-body").evaluate((node) => node.scrollHeight - node.clientHeight)).toBeLessThanOrEqual(0);
  } finally {
    await client.detach();
  }
});

for (const [width, height] of [[360, 643], [390, 844]] as const) test(`접힌 시트에 지금 날씨와 여섯 시간 예보가 스크롤 없이 모두 보인다 ${width}x${height}`, async ({ page }) => {
  await open(page, { width, height });
  await login(page);
  await select(page);
  const detail = sheet(page);
  await expect(detail.locator(".weather-sheet-now:visible")).toHaveText(/-3\.4°.*구름/);
  await expect(detail.locator(".weather-sheet-facts")).toContainText("강수30%");
  await expect(detail.locator(".weather-sheet-facts")).toContainText("5.2m/s");
  await expect(detail.locator(".weather-sheet-hours li")).toHaveCount(6);
  await expect(detail.getByText(/^\d\d:\d\d 수집$/)).toBeInViewport({ ratio: 1 });
  expect(await detail.locator(".kt-detail-sheet-body").evaluate((body) => body.scrollHeight - body.clientHeight)).toBeLessThanOrEqual(0);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
});

test("고른 경계와 지도 출처가 접힌 시트에 가리지 않는다", async ({ page }) => {
  await open(page, { width: 360, height: 643 });
  await login(page);
  await marker(page, "서울특별시").getByRole("button").click();
  await expect(page.locator(".weather-boundary-status")).toHaveText("시험 경계 경계");
  const top = (await sheet(page).boundingBox())!.y;
  const stage = (await page.locator(".weather-region-stage").boundingBox())!;
  const picker = page.locator("[data-slot=basemap-picker]");
  await expect(picker).toHaveCount(process.env.E2E_TILE_FIXTURE ? 1 : 0);
  const ceiling = process.env.E2E_TILE_FIXTURE ? await picker.boundingBox().then((box) => box!.y + box!.height) : stage.y;
  const side = (await page.locator(".maplibregl-ctrl-top-right").boundingBox())!.x;
  // 그려진 경계선(#2563eb)의 화면 범위가 지도 단추, 확대 단추, 시트와 겹치지 않는다.
  const outline = async () => {
    const image = (await page.screenshot({ clip: { x: stage.x, y: stage.y, width: stage.width, height: top - stage.y } })).toString("base64");
    return page.evaluate(async ({ image, x, y }) => {
      const bitmap = await createImageBitmap(await (await fetch(`data:image/png;base64,${image}`)).blob());
      const context = new OffscreenCanvas(bitmap.width, bitmap.height).getContext("2d")!;
      context.drawImage(bitmap, 0, 0);
      const { data } = context.getImageData(0, 0, bitmap.width, bitmap.height);
      const box = { left: Infinity, top: Infinity, right: -Infinity, bottom: -Infinity };
      for (let index = 0; index < data.length; index += 4) {
        if (Math.abs(data[index] - 37) + Math.abs(data[index + 1] - 99) + Math.abs(data[index + 2] - 235) > 24) continue;
        const column = x + (index / 4) % bitmap.width, row = y + Math.floor(index / 4 / bitmap.width);
        box.left = Math.min(box.left, column); box.right = Math.max(box.right, column);
        box.top = Math.min(box.top, row); box.bottom = Math.max(box.bottom, row);
      }
      return box;
    }, { image, x: stage.x, y: stage.y });
  };
  await expect(async () => {
    const box = await outline();
    expect(box.bottom - box.top).toBeGreaterThan(60);
    expect(box.top).toBeGreaterThan(ceiling);
    expect(box.right).toBeLessThan(side);
    expect(box.bottom).toBeLessThan(top - 5);
  }).toPass({ timeout: 10_000 });
  const credit = await page.locator(".maplibregl-ctrl-bottom-right").boundingBox();
  expect(credit!.y + credit!.height).toBeLessThanOrEqual(top);
});

test("받는 중·받지 못함·자료 없음을 서로 다른 점과 이름으로 보이고 받으면 카드가 된다", async ({ page }) => {
  const state = await open(page, { width: 390, height: 844 }, { blank: "region-1", missing: "region-3" });
  state.markers = "pending";
  await login(page);
  await expect(marker(page, "인천광역시")).toHaveClass(/weather-marker-dot-loading/);
  await expect(page.getByRole("button", { name: "인천광역시: 날씨를 받는 중 날씨 보기" })).toBeVisible();
  await expect(page.locator(".weather-region-stage").getByText("정보 없음").filter({ visible: true })).toHaveCount(0);
  state.markers = "failed"; state.release();
  await expect(marker(page, "충청북도")).toHaveClass(/weather-marker-dot-failed/);
  await expect(page.getByRole("button", { name: "충청북도: 날씨를 받지 못함 날씨 보기" })).toBeVisible();
  state.markers = "ready";
  await page.locator("main").getByRole("button", { name: /다시/ }).first().click();
  await expect(marker(page, "인천광역시")).toHaveClass(/weather-marker-dot-empty/);
  await expect(marker(page, "경기도")).toHaveClass(/weather-marker-dot-empty/);
  await expect(marker(page, "충청북도")).not.toHaveClass(/weather-marker-dot/);
});

test("고른 곳의 카드도 받는 중·받지 못함·자료 없음을 글자로 나눠 보인다", async ({ page }) => {
  const state = await open(page, { width: 390, height: 844 }, { blank: "region-0" });
  state.markers = "pending";
  await login(page);
  await marker(page, "서울특별시").getByRole("button").press("Enter");
  const card = marker(page, "서울특별시").getByRole("button");
  await expect(card).toHaveText(/받는 중/);
  state.markers = "failed"; state.release();
  await expect(card).toHaveText(/받지 못함/);
  state.markers = "ready";
  await page.locator("main").getByRole("button", { name: /다시/ }).first().click();
  await expect(card).toHaveText(/정보 없음/);
  await expect(card).toHaveAccessibleName(/날씨 정보 없음/);
});

test("움직임을 줄여도 받는 중인 점은 돌고 자료 없음과 모양이 다르다", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  const state = await open(page, { width: 390, height: 844 });
  state.markers = "pending";
  await login(page);
  const dot = marker(page, "인천광역시").locator(".vworld-weather-marker-button");
  await expect(dot).toHaveCSS("animation-iteration-count", "infinite");
  await expect(dot).toHaveCSS("animation-duration", "1.6s");
  // 멈춘 그림으로도 고리의 절반이 비어 있다.
  await expect(dot).toHaveCSS("border-right-color", "rgba(0, 0, 0, 0)");
  await expect(dot).not.toHaveCSS("border-top-color", "rgba(0, 0, 0, 0)");
});

for (const size of [{ width: 390, height: 844 }, { width: 1440, height: 900 }]) test(`현재값이 없으면 앞으로의 예보를 지금 날씨로 보이지 않는다 ${size.width}`, async ({ page }) => {
  await open(page, size, { now: "missing" });
  await login(page);
  await marker(page, "서울특별시").getByRole("button").press("Enter");
  if (size.width < 1024) {
    await expect(sheet(page).locator(".weather-sheet-hours li").first()).toBeVisible();
    await expect(sheet(page).locator(".weather-sheet-facts")).toHaveCount(0);
    await sheet(page).getByRole("button", { name: "상세 크게 보기", exact: true }).click();
  }
  const now = page.getByRole("region", { name: "현재 날씨", exact: true });
  await expect(now).toContainText("날씨 정보 없음");
  await expect(now).not.toContainText("구름");
});

test("목록에서 고르고 경계를 받지 못해도 고른 곳이 시트 위 가운데에 있다", async ({ page }) => {
  await open(page, { width: 360, height: 643 }, { boundary: "failed" });
  await login(page);
  await select(page, "경상북도");
  await expect(async () => {
    const stage = (await page.locator(".weather-region-stage").boundingBox())!;
    const point = (await marker(page, "경상북도").locator(".weather-region-origin").boundingBox())!;
    const top = (await sheet(page).boundingBox())!.y;
    expect(Math.abs(point.y + point.height / 2 - (stage.y + top) / 2)).toBeLessThan(4);
    expect(Math.abs(point.x + point.width / 2 - (stage.x + stage.width / 2))).toBeLessThan(4);
  }).toPass({ timeout: 10_000 });
});

test("휴대폰 가로에서는 시트가 왼쪽에 붙고 오른쪽 지도에 고른 곳이 보인다", async ({ page }) => {
  await open(page, { width: 844, height: 390 }, { boundary: "failed" });
  await login(page);
  await page.getByRole("tab", { name: "목록", exact: true }).click();
  await page.locator(".location-list").getByRole("button").filter({ hasText: "경상북도" }).first().click();
  const detail = sheet(page);
  await expect(detail).toHaveAttribute("data-docked", "true");
  await expect(detail.getByRole("table", { name: /한국 시간 기준/ })).toBeAttached();
  await expect(async () => {
    const box = (await detail.boundingBox())!;
    const point = (await marker(page, "경상북도").locator(".weather-region-origin").boundingBox())!;
    expect(box.x).toBe(0);
    expect(box.y + box.height).toBe(390);
    expect(844 - box.width).toBeGreaterThan(400);
    expect(point.x).toBeGreaterThan(box.width + 100);
    const stage = (await page.locator(".weather-region-stage").boundingBox())!;
    // 화면에 보이는 지도의 위아래 끝에서 카드 높이만큼은 떨어져 있다.
    expect(point.y).toBeGreaterThan(Math.max(48, stage.y) + 44);
    expect(point.y).toBeLessThan(390 - 44);
  }).toPass({ timeout: 10_000 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await detail.focus();
  await page.keyboard.press("Escape");
  await expect(detail).toHaveCount(0);
});

for (const size of [{ width: 390, height: 844 }, { width: 1440, height: 900 }]) test(`제목 아래에 지도 카드의 지역 이름을 함께 적는다 ${size.width}`, async ({ page }) => {
  await open(page, size, { sigungu: "시험군" });
  await login(page);
  await marker(page, "서울특별시").getByRole("button").press("Enter");
  const detail = page.locator(".weather-inspector");
  await expect(detail.getByRole("heading", { name: "서울특별시", exact: true })).toBeVisible();
  await expect(detail.getByText("시험군 대표 지점", { exact: true })).toBeInViewport({ ratio: 1 });
  if (size.width < 1024) expect(await detail.locator(".kt-detail-sheet-body").evaluate((body) => body.scrollHeight - body.clientHeight)).toBeLessThanOrEqual(0);
});

for (const size of [{ width: 844, height: 390 }, { width: 640, height: 360 }]) test(`휴대폰 가로에서 시트가 탭과 필터를 덮지 않는다 ${size.width}`, async ({ page }) => {
  await open(page, size, { boundary: "failed" });
  await login(page);
  await marker(page, "서울특별시").getByRole("button").press("Enter");
  await expect(sheet(page)).toHaveAttribute("data-docked", "true");
  const edge = (await sheet(page).boundingBox())!.width;
  const toggle = page.getByRole("button", { name: /^지도 필터/ });
  await toggle.click();
  const controls = page.locator(".weather-workbench").locator("[data-slot=map-filter-panel], .kt-map-view-header").locator("button:visible, input:visible");
  expect(await controls.count()).toBeGreaterThan(5);
  // 초점이 가는 단추와 칸이 모두 시트 오른쪽, 화면 안에 있다.
  expect(await controls.evaluateAll((items, left) => items.filter((item) => {
    const box = item.getBoundingClientRect();
    return box.left < left || box.right > innerWidth;
  }).map((item) => item.textContent), edge)).toEqual([]);
  await toggle.click();
  await page.getByRole("tab", { name: "목록", exact: true }).click();
  await expect(page.locator(".location-list")).toBeVisible();
});

test("점은 44px까지 눌리고, 붙은 점끼리도 겹치지 않게 24px 이상 눌린다", async ({ page }) => {
  await open(page, { width: 390, height: 844 }, { boundary: "failed" });
  await login(page);
  await marker(page, "충청북도").getByRole("button").press("Enter");
  await expect(page.locator(".weather-marker-dot-reduced").first()).toBeVisible();
  // 가장 작은 배율에서는 서울과 인천이 44px보다 가깝다.
  await page.locator(".maplibregl-ctrl-zoom-out").click();
  await page.locator(".maplibregl-ctrl-zoom-out").click();
  await expect(page.locator(".kt-map-coordinates")).toContainText("z 6.0");
  await expect(async () => {
    const dots = await page.locator(".weather-marker-dot-reduced .vworld-weather-marker-button").evaluateAll((buttons) => buttons.map((button) => {
      const box = button.getBoundingClientRect(), hit = getComputedStyle(button, "::after");
      const x = box.x + box.width / 2, y = box.y + box.height / 2;
      const left = x + Number.parseFloat(hit.marginLeft), top = y + Number.parseFloat(hit.marginTop);
      const right = left + Number.parseFloat(hit.width), bottom = top + Number.parseFloat(hit.height);
      // 고른 카드나 출처 글에 가린 끝은 괜찮지만 다른 점이 눌리면 안 된다.
      const at = (px: number, py: number) => {
        const hit = document.elementFromPoint(px, py)?.closest("button");
        return hit === button ? "self" : hit?.closest(".weather-marker-dot") ? "other" : "covered";
      };
      return { x, y, left, top, right, bottom, edges: [at(left + 2, y), at(right - 2, y), at(x, top + 2), at(x, bottom - 2)] };
    }));
    expect(dots.length).toBeGreaterThan(3);
    const gaps: number[] = [];
    for (const dot of dots) {
      expect(dot.right - dot.left).toBeGreaterThanOrEqual(24);
      expect(dot.bottom - dot.top).toBeGreaterThanOrEqual(24);
      expect(Math.max(dot.right - dot.left, dot.bottom - dot.top)).toBeLessThanOrEqual(44);
      for (const other of dots) if (other !== dot) {
        gaps.push(Math.max(Math.abs(other.x - dot.x), Math.abs(other.y - dot.y)));
        expect(Math.min(dot.right, other.right) - Math.max(dot.left, other.left) > 1 && Math.min(dot.bottom, other.bottom) - Math.max(dot.top, other.top) > 1).toBe(false);
      }
    }
    // 이 배율에서는 44px보다 가까운 점이 실제로 있다.
    expect(Math.min(...gaps)).toBeLessThan(40);
    expect(dots.filter((dot) => dot.edges.includes("other"))).toEqual([]);
    expect(dots.filter((dot) => dot.edges.every((edge) => edge === "self")).length).toBeGreaterThan(2);
  }).toPass({ timeout: 10_000 });
});

test("키보드로 고르고 펼치고, Escape로 접고 닫으면 초점이 필터 단추로 돌아온다", async ({ page }) => {
  await open(page, { width: 390, height: 844 });
  await login(page);
  const card = marker(page, "서울특별시").getByRole("button");
  await card.focus();
  await page.keyboard.press("Enter");
  const detail = sheet(page);
  await expect(detail).toBeFocused();
  await expect(detail).toHaveAccessibleName("서울특별시");
  await page.keyboard.press("Tab");
  const handle = detail.getByRole("button", { name: "상세 크게 보기", exact: true });
  await expect(handle).toBeFocused();
  await expect(handle).toHaveCSS("outline-style", "solid");
  await page.keyboard.press("Enter");
  await expect(detail).toHaveAttribute("data-expanded", "true");
  await expect(detail.getByRole("table", { name: /한국 시간 기준/ })).toBeVisible();
  await detail.getByRole("button", { name: "지도에서 보기", exact: true }).click();
  await expect(detail).toHaveAttribute("data-expanded", "false");
  await expect(page.locator(".kt-map-coordinates")).toContainText("z 13.0");
  await page.keyboard.press("Escape");
  await expect(detail).toHaveCount(0);
  await expect(page.getByRole("button", { name: /^지도 필터/ })).toBeFocused();
});

test("320px·글자 200%·긴 이름에서도 기온이 보이고 가로로 넘치지 않는다", async ({ page }) => {
  await open(page, { width: 320, height: 640 }, { names: "전북특별자치도 전주시 덕진구 아주 긴 시험 위치 이름" });
  await login(page);
  await page.evaluate(() => { document.documentElement.style.fontSize = "200%"; });
  await select(page, "아주 긴 시험");
  const detail = sheet(page);
  await expect(detail.locator(".weather-sheet-now-wide")).toBeHidden();
  await expect(detail.locator(".weather-sheet-now-narrow strong")).toBeInViewport({ ratio: 0.9 });
  await expect(detail.getByRole("button", { name: "닫기", exact: true })).toBeInViewport({ ratio: 1 });
  await detail.getByRole("button", { name: "상세 크게 보기", exact: true }).click();
  // 펼치면 긴 이름을 자르지 않고 모두 보인다.
  expect(await detail.getByRole("heading", { level: 2 }).evaluate((title) => title.scrollWidth <= title.clientWidth)).toBe(true);
  for (const name of ["새로고침", "지도에서 보기"]) {
    const button = detail.getByRole("button", { name, exact: true });
    await button.scrollIntoViewIfNeeded();
    await expect(button).toBeInViewport({ ratio: 1 });
  }
  expect(await detail.locator(".kt-detail-sheet-body").evaluate((body) => body.scrollWidth <= body.clientWidth)).toBe(true);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
});

for (const theme of ["light", "dark"] as const) test(`접힌 시트의 글자 대비가 4.5:1 이상이다 ${theme}`, async ({ page }) => {
  await open(page, { width: 390, height: 844 });
  await login(page);
  await page.evaluate((dark) => document.documentElement.classList.toggle("dark", dark), theme === "dark");
  await select(page);
  const low = await sheet(page).evaluate((element) => {
    const context = document.createElement("canvas").getContext("2d", { willReadFrequently: true })!;
    const luminance = (color: string) => {
      context.clearRect(0, 0, 1, 1); context.fillStyle = color; context.fillRect(0, 0, 1, 1);
      const [r, g, b] = [...context.getImageData(0, 0, 1, 1).data].slice(0, 3).map((value) => value / 255).map((value) => value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4);
      return 0.2126 * r + 0.7152 * g + 0.0722 * b;
    };
    const back = luminance(getComputedStyle(element).backgroundColor);
    return [...element.querySelectorAll<HTMLElement>("h2, strong, dt, dd, time, p")].filter((node) => node.textContent && node.getClientRects().length).flatMap((node) => {
      const front = luminance(getComputedStyle(node).color);
      const ratio = (Math.max(front, back) + 0.05) / (Math.min(front, back) + 0.05);
      return ratio < 4.5 ? [`${node.tagName} ${node.textContent} ${ratio.toFixed(2)}`] : [];
    });
  });
  expect(low).toEqual([]);
});

test("1440px은 지금처럼 지도 위 카드로 열고 다른 지역 카드를 줄이지 않는다", async ({ page }) => {
  await open(page, { width: 1440, height: 900 });
  await login(page);
  await marker(page, "서울특별시").getByRole("button").press("Enter");
  const detail = page.getByRole("complementary", { name: "선택한 위치 상세" });
  await expect(detail.getByRole("region", { name: "현재 날씨", exact: true })).toContainText("구름");
  await expect(sheet(page)).toHaveCount(0);
  await expect(page.locator(".weather-marker-dot-reduced")).toHaveCount(0);
});

for (const [scenario, label, width] of [
  ["exact", "발효", 1440],
  ["partial", "일부 지역 발효", 390],
  ["late", "늦음", 360],
  ["unconfirmed", "해제 확인 못 함", 320],
  ["marine", "해상 특보는 확인하지 않음", 390],
] as const) test(`특보 카드와 상세에 ${label} 표시 · ${width}px`, async ({ page }) => {
  const name = scenario === "marine" ? "시험해수욕장" : "서울특별시";
  await open(page, { width, height: width === 320 ? 640 : 844 }, {
    alert: scenario, names: scenario === "marine" ? name : undefined,
  });
  await login(page);
  const chip = page.locator(".weather-region-marker .weather-alert-chip").first();
  await expect(chip).toContainText(label);
  await expect(page.locator('.weather-region-marker [aria-live]')).toHaveCount(0);
  if (scenario === "partial") await expect(chip.locator("..")).toHaveAccessibleName(/특보 4건/);
  if (scenario !== "marine") {
    const issued = chip.locator(".weather-issued");
    await expect(issued).toContainText("12.26 17:00");
    expect(await issued.evaluate(el => parseFloat(getComputedStyle(el).fontSize))).toBeGreaterThanOrEqual(12);
  }
  await chip.locator("..").press("Enter");
  const detail = page.getByRole("region", { name: "기상특보", exact: true });
  await expect(detail).toContainText(label);
  await expect(page.locator('.weather-inspector [aria-live="polite"][aria-atomic="true"]').filter({ has: detail })).toHaveCount(1);
  await expect(detail).not.toContainText("기상청");
  if (width === 390) {
    await expect.poll(() => sheet(page).evaluate(el => Math.abs(el.getBoundingClientRect().height - parseFloat(getComputedStyle(document.body).paddingBottom)))).toBeLessThanOrEqual(1);
  }
  if (scenario !== "marine") await expect(detail).toContainText("발표 시각 · 12.26 17:00");
  if (width === 320) await page.evaluate(() => { document.documentElement.style.fontSize = "200%"; });
  if (width < 1024) await sheet(page).getByRole("button", { name: "상세 크게 보기" }).click();
  if (scenario === "partial") await expect(detail).toContainText("이 지점이 포함되는지는 확인되지 않았습니다");
  if (scenario === "late") await expect(detail).toContainText("마지막 수집");
  if (scenario === "unconfirmed") await expect(detail).not.toContainText("발효 중입니다");
  if (scenario === "marine") await expect(detail).toContainText("육상 특보만");
  await expect(detail).toBeVisible();
  await expect.poll(() => detail.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
});

test("특보 시각은 글자를 두 배로 키워도 상태와 같은 크기로 카드 안에 남고 상세와 일치한다", async ({ page }) => {
  await open(page, { width: 390, height: 844 }, { alert: "partial" });
  await login(page);
  const chip = page.locator(".weather-region-marker .weather-alert-chip");
  const issued = chip.locator(".weather-issued");
  await expect(issued).toHaveText("발표 시각 · 12.26 17:00");
  const initial = await issued.evaluate(el => parseFloat(getComputedStyle(el).fontSize));
  expect(initial).toBeGreaterThanOrEqual(12);
  await page.evaluate(() => { document.documentElement.style.fontSize = "200%"; });
  await expect.poll(() => issued.evaluate(el => parseFloat(getComputedStyle(el).fontSize))).toBeCloseTo(initial * 2, 1);
  await expect.poll(() => issued.evaluate(el => {
    const parent = el.parentElement!;
    const chip = el.closest(".weather-alert-chip")!;
    const button = el.closest("button")!;
    const range = document.createRange();
    range.selectNodeContents(el);
    const lines = Array.from(range.getClientRects());
    return getComputedStyle(el).fontSize === getComputedStyle(parent).fontSize && lines.length > 0 &&
      [chip, button].every(container => {
        const box = container.getBoundingClientRect();
        return lines.every(line => line.width > 0 && line.height > 0 &&
          line.left >= box.left - 1 && line.right <= box.right + 1 &&
          line.top >= box.top - 1 && line.bottom <= box.bottom + 1);
      });
  })).toBe(true);
  await expect(chip.locator("..")).toHaveAccessibleName(/특보 4건/);
  await chip.locator("..").press("Enter");
  const detail = sheet(page).getByRole("region", { name: "기상특보", exact: true });
  await expect(detail).toContainText("발표 시각 · 12.26 17:00");
  await sheet(page).getByRole("button", { name: "상세 크게 보기" }).click();
  const time = detail.locator(".weather-alert-panel small").filter({ hasText: "12.26 17:00" }).first();
  await time.scrollIntoViewIfNeeded();
  await expect(time).toBeInViewport({ ratio: 0.95 });
  await expect.poll(() => detail.evaluate(el => el.scrollWidth - el.clientWidth)).toBeLessThanOrEqual(1);
});

for (const [width, height] of [[320, 640], [640, 360], [844, 390]]) {
  test(`특보 발표 시각 미확인 · 글자 200% 가로 넘침 확인 ${width}×${height}`, async ({ page }) => {
    await open(page, { width, height }, { alert: "other" });
    await login(page);
    const chip = page.locator(".weather-region-marker .weather-alert-chip").first();
    await expect(chip).toContainText("발표 시각 미확인");
    await expect(chip).not.toContainText("미확인 발표");
    await chip.locator("..").press("Enter");
    await page.evaluate(() => { document.documentElement.style.fontSize = "200%"; });
    const panel = sheet(page);
    await expect(panel).toHaveAttribute("data-docked", String(width > height));
    if (width < height) await panel.getByRole("button", { name: "상세 크게 보기" }).click();
    const detail = panel.getByRole("region", { name: "기상특보" });
    await expect(detail).toContainText("발표 시각 미확인");
    await expect(detail).not.toContainText("기상청");
    const card = detail.locator(".weather-alert-panel");
    await expect(card).toHaveCount(1);
    await expect.poll(() => card.evaluate(el => {
      const heading = el.querySelector(".weather-alert-panel-heading")!.getBoundingClientRect();
      const body = el.querySelector("p")!.getBoundingClientRect();
      const issued = el.querySelector("small")!.getBoundingClientRect();
      return heading.bottom <= body.top && body.bottom <= issued.top;
    })).toBe(true);
    await card.locator("small").scrollIntoViewIfNeeded();
    await expect(card.locator("small")).toBeInViewport({ ratio: 0.95 });
    await expect(panel.getByRole("button", { name: "닫기", exact: true })).toBeInViewport({ ratio: 1 });
    await expect.poll(() => panel.evaluate(el => {
      const nodes = [document.documentElement, el, ...el.querySelectorAll(".kt-detail-sheet-body, .weather-alert-panel, .weather-alert-panel-heading")];
      return nodes.filter(node => node.scrollWidth > node.clientWidth + 1).map(node => node.className);
    })).toEqual([]);
    await page.screenshot({ path: `test-results/weather-alert-200-${width}.png` });
  });
}
