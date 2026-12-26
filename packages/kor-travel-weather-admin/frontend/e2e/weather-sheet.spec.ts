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

type Markers = "ready" | "pending" | "failed";
async function open(page: Page, size: { width: number; height: number }, options: { names?: string; blank?: string; missing?: string } = {}) {
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  await page.setViewportSize(size);
  await page.route("**/req/wmts/1.0.0/layout-tile-fixture-only/**", (route) => route.fulfill({ contentType: "image/png", body: readFileSync("e2e/fixtures/vworld-tile.png"), headers: { "access-control-allow-origin": "*" } }));
  const state = { markers: "ready" as Markers, release: () => {} };
  const rows = locations.map((row) => ({ ...row, name: options.names ?? row.name }));
  await page.route("**/api/weather/**", async (route) => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith("/markers")) {
      if (state.markers === "pending") await new Promise<void>((resolve) => { state.release = resolve; });
      if (state.markers === "failed") return route.fulfill({ status: 422, json: { detail: "시험 실패" } });
      return route.fulfill({ json: { data: url.searchParams.getAll("location_id").filter((id) => id !== options.missing).map((id) => ({
        location_id: id, ...(id === options.blank ? { latest: [], forecast: [] } : weather(id)), alerts: [], measurement_point: null })), meta: {} } });
    }
    const id = url.pathname.split("/").at(-2)!;
    if (url.pathname.endsWith("/admin/me")) return route.fulfill({ json: { data: { actor: "admin", roles: ["viewer", "operator", "admin"] }, meta: {} } });
    const data = url.pathname.endsWith("/locations") ? rows : url.pathname.endsWith("/latest") ? weather(id).latest
      : url.pathname.endsWith("/forecast") ? weather(id).forecast : [];
    return route.fulfill({ json: { data, meta: {} } });
  });
  // 고른 곳을 둘러싼 네모를 경계로 돌려준다.
  await page.route("**/api/region-boundary?*", (route) => {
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

test("점은 44px까지 눌리고, 가까운 점끼리는 가까운 쪽이 눌린다", async ({ page }) => {
  await open(page, { width: 390, height: 844 });
  await login(page);
  await select(page);
  await expect(page.locator(".weather-marker-dot-reduced").first()).toBeVisible();
  const dots = await page.locator(".weather-marker-dot-reduced .vworld-weather-marker-button").evaluateAll((buttons) => buttons.map((button) => {
    const box = button.getBoundingClientRect();
    return { name: button.getAttribute("aria-label")!, x: box.x + box.width / 2, y: box.y + box.height / 2, hit: Number.parseFloat(getComputedStyle(button, "::after").width) };
  }));
  expect(dots.length).toBeGreaterThan(1);
  for (const dot of dots) {
    const nearest = Math.min(...dots.filter((other) => other !== dot).map((other) => Math.max(Math.abs(other.x - dot.x), Math.abs(other.y - dot.y))));
    expect(dot.hit).toBeGreaterThanOrEqual(Math.min(44, Math.floor(nearest) - 1));
    // 두 점의 누르는 자리는 겹치지 않는다(반올림 1px).
    expect(dot.hit).toBeLessThanOrEqual(Math.max(16, Math.min(44, nearest + 1)));
  }
  // 보이는 점은 누르는 자리의 끝까지 그 지역이 눌린다.
  const missed = await page.evaluate((items) => {
    const at = (x: number, y: number) => document.elementFromPoint(x, y)?.closest("button")?.getAttribute("aria-label");
    const seen = items.filter((dot) => at(dot.x, dot.y) === dot.name);
    return seen.length ? seen.filter((dot) => at(dot.x, dot.y + dot.hit / 2 - 3) !== dot.name).map((dot) => dot.name) : ["보이는 점 없음"];
  }, dots);
  expect(missed).toEqual([]);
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
