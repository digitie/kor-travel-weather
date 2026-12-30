// SPDX-License-Identifier: GPL-3.0-or-later
import { expect, test, type Locator, type Page } from "@playwright/test";

for (const width of [375, 1440]) test(`공통 날씨 종류·필터·오버레이 ${width}px`, async ({ page }) => {
  test.setTimeout(90_000);
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  await page.setViewportSize({ width, height: 1000 });
  const stamp = new Date().toISOString();
  const location = { location_id: "map-kind-fixture", name: "종류 시험 위치", latitude: 36.2, longitude: 127.8, nx: null, ny: null, region_code: null, enabled: true, metadata: {} };
  const forecast = { value_id: "mid-sky", location_id: location.location_id, provider: "python-kma-api", dataset_key: "mid", weather_domain: "weather", forecast_style: "mid", metric_key: "SKY", value_number: null, value_text: "맑음", target_at: stamp, collected_at: stamp, source_record_key: "fixture" };
  const queries: URLSearchParams[] = [];
  await page.route("**/api/weather/**", (route) => {
    const url = new URL(route.request().url());
    queries.push(url.searchParams);
    const data = url.pathname.endsWith("/providers") ? [{ provider: "python-kma-api", label: "기상청", datasets: [{ key: "mid", label: "중기예보" }] }]
      : url.pathname.endsWith("/markers") ? [{ location_id: location.location_id, latest: [], forecast: [forecast], alerts: [] }]
      : url.pathname.endsWith("/forecast") ? [forecast]
      : url.pathname.endsWith("/locations") ? [location] : [];
    return route.fulfill({ json: { data, meta: {} } });
  });
  await page.goto("/login?next=/weather");
  await page.locator('input[name="username"]').fill("admin");
  await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD!);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  await expect(page).toHaveURL(/\/weather$/, { timeout: 30_000 });
  await expect(page.locator('[data-slot="map-workspace"]')).toBeVisible();
  // 지도 모드에서는 전체 위치 목록의 숨은 DOM을 만들지 않는다.
  await expect(page.locator(".location-list button")).toHaveCount(0);
  const filterToggle = page.getByRole("button", { name: /^지도 필터/ });
  if (await filterToggle.isVisible()) await filterToggle.click();
  const kinds = page.getByRole("group", { name: "종류 필터" });
  for (const label of ["특보", "실황", "초단기", "단기", "중기", "관측"]) await expect(kinds.getByRole("button", { name: label, exact: true })).toBeVisible({ timeout: 30_000 });
  await expect.poll(() => queries.some((query) => query.getAll("kind").length === 6)).toBe(true);
  const sizes = await page.locator("[data-slot=map-filter-bar]").evaluate((element) => [
    element.querySelector('input[type="search"]')!, element.querySelector(".kt-map-select-trigger")!, element.querySelector(".kt-map-kinds > button")!,
  ].map((node) => ({ height: node.getBoundingClientRect().height, top: node.getBoundingClientRect().top, width: node.getBoundingClientRect().width })));
  expect(sizes.map((item) => item.height)).toEqual([30, 30, 30]);
  if (width === 1440) {
    expect(sizes[0].width).toBe(176);
    expect(sizes[1].width).toBe(176);
    expect(Math.max(...sizes.map((item) => item.top)) - Math.min(...sizes.map((item) => item.top))).toBeLessThan(2);
  }
  for (const label of ["특보", "실황", "초단기", "단기", "관측"]) await kinds.getByRole("button", { name: label, exact: true }).click();
  await expect.poll(() => queries.some((query) => JSON.stringify(query.getAll("kind")) === '["mid"]')).toBe(true);
  await expect(page.locator(".kt-map-coordinates")).toHaveText(/center -?\d+\.\d{4}, -?\d+\.\d{4} · z \d+\.\d/, { timeout: 30_000 });
  await page.getByRole("tab", { name: "목록", exact: true }).click();
  await page.locator(".location-list").getByRole("button", { name: /종류 시험 위치/ }).click();
  const detail = page.locator(".weather-inspector");
  await expect(detail).toBeVisible();
  // 좁은 화면은 시트가 덮는 만큼 지도의 중심이 고른 곳(36.2)보다 남쪽이다.
  await expect(page.locator(".kt-map-coordinates")).toContainText(width === 375 ? /center 127\.8000, 36\.1\d{3}/ : "center 127.8000, 36.2000");
  const stage = await page.locator(".kt-map-stage:visible").boundingBox();
  const overlay = await detail.boundingBox();
  // 좁은 화면의 시트는 화면 폭을 다 쓰고, 넓은 화면의 카드는 지도 안에 있다.
  const area = width === 375 ? { x: 0, width } : stage!;
  expect(overlay!.x).toBeGreaterThanOrEqual(area.x);
  expect(overlay!.x + overlay!.width).toBeLessThanOrEqual(area.x + area.width + 1);
  await page.screenshot({ path: `test-results/weather-shared-overlay-${width}.png`, fullPage: true });
  await detail.focus();
  await page.keyboard.press("Escape");
  await expect(detail).toHaveCount(0);
  const search = page.getByRole("searchbox", { name: "위치 검색", exact: true });
  await expect(search).toBeFocused();
  const label = page.locator('label[for="weather-location-search"]');
  await expect(label).toBeVisible();
  await expect(label).toHaveText("위치 검색");
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await page.screenshot({ path: `test-results/weather-shared-ui-${width}.png`, fullPage: true });

  await page.getByRole("tab", { name: "목록", exact: true }).click();
  // GET 502는 request()가 두 번 더 보낸다. 풀어 준 뒤에는 재시도도 모두 502로 끝내 최종 실패 안내를 확인한다.
  let releaseCatalog!: () => void;
  const catalogReleased = new Promise<void>((resolve) => { releaseCatalog = resolve; });
  let catalogCalls = 0;
  await page.route("**/api/weather/**/locations?**", async (route) => {
    catalogCalls += 1;
    await catalogReleased;
    await route.fulfill({ status: 502, json: { error: "fixture catalog failure" } });
  });
  await kinds.getByRole("button", { name: "초단기", exact: true }).click();
  await expect.poll(() => catalogCalls).toBeGreaterThan(0);
  await expect(page.getByText("검색 결과가 없습니다.", { exact: true })).toHaveCount(0);
  releaseCatalog();
  await expect(page.getByText("선택한 소스의 위치를 불러오지 못했습니다. 다시 선택해 주세요.", { exact: true })).toBeVisible();
  expect(catalogCalls).toBeGreaterThanOrEqual(3);
  await expect(page.getByText("검색 결과가 없습니다.", { exact: true })).toHaveCount(0);
  await page.unroute("**/api/weather/**/locations?**");
  await page.route("**/api/weather/**/locations?**", (route) => route.fulfill({ json: { data: [], meta: {} } }));
  await kinds.getByRole("button", { name: "단기", exact: true }).click();
  await expect(page.getByText("검색 결과가 없습니다.", { exact: true })).toBeVisible();
});

async function openWeatherPoints(page: Page, baseURL: string | undefined, longitudes: number[]) {
  test.skip(!process.env.E2E_UI_PASSWORD || !baseURL || !["localhost", "127.0.0.1", "[::1]"].includes(new URL(baseURL).hostname));
  await page.setViewportSize({ width: 1440, height: 1000 });
  const stamp = new Date().toISOString();
  const locations = longitudes.map((longitude, index) => ({
    location_id: `cluster-${index}`, name: `묶음 시험 위치 ${index}`, latitude: 36.2, longitude,
    nx: null, ny: null, region_code: null, sido_name: "충청북도", sigungu_name: "영동군", enabled: true, metadata: {},
  }));
  await page.route("**/api/weather/**", (route) => {
    const url = new URL(route.request().url());
    const data = url.pathname.endsWith("/locations") ? locations
      : url.pathname.endsWith("/markers") ? locations.map(({ location_id }) => ({
        location_id, latest: [{ value_id: `${location_id}-t`, location_id, provider: "python-kma-api", dataset_key: "nowcast", metric_key: "T1H", value_number: 20, value_text: null, unit: "°C", target_at: stamp, collected_at: stamp }], forecast: [], alerts: [], measurement_point: null,
      })) : [];
    return route.fulfill({ json: { data, meta: {} } });
  });
  await page.goto("/login?next=/weather");
  await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD!);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  const coordinates = page.locator(".kt-map-coordinates");
  await expect(coordinates).toContainText("z 7.2", { timeout: 20_000 });
  const region = page.locator('.weather-region-marker:not([aria-hidden="true"]) .vworld-weather-marker-button');
  await expect(region.locator(".vworld-weather-marker-icon")).toHaveCSS("width", "33px");
  await region.press("Enter");
  await page.getByRole("button", { name: "지도에서 위치로 이동" }).click();
  const cluster = page.locator(".vworld-weather-cluster");
  const zoomOut = page.locator(".maplibregl-ctrl-zoom-out");
  const points = page.locator(".vworld-weather-marker-button");
  await expect(coordinates).toContainText("z 13.0");
  return { coordinates, cluster, zoomOut, points };
}

async function expectSeparateButtons(buttons: Locator) {
  await expect.poll(() => buttons.evaluateAll(([first, second, extra]) => {
    if (!first || !second || extra) return false;
    const a = first.getBoundingClientRect(), b = second.getBoundingClientRect();
    return a.bottom <= b.top || b.bottom <= a.top || a.right <= b.left || b.right <= a.left;
  })).toBe(true);
}

test("날씨 지점 묶음을 키보드로 펼치면 버튼이 사라진 뒤에도 지도에 포커스가 남는다", async ({ page, baseURL }) => {
  // 줌 12·13에서 각각 약 15px·29px 떨어져 묶음 반경보다 가깝고 카드 폭보다 좁다.
  const { coordinates, cluster, zoomOut, points } = await openWeatherPoints(page, baseURL, [127.8, 127.8025]);
  for (const zoom of [13, 12]) {
    if (zoom === 12) {
      await zoomOut.click();
      await expect(coordinates).toContainText("z 12.0");
    }
    await expect(points).toHaveCount(2);
    await expect(cluster).toHaveCount(0);
    await expectSeparateButtons(points);
    for (const point of await points.all()) await point.click({ trial: true });
  }
  await zoomOut.click();
  await expect(coordinates).toContainText("z 11.0");
  await expect(cluster).toHaveText("2곳");
  await expect(points).toHaveCount(0);
  await cluster.focus();
  await expect(cluster).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(coordinates).toContainText("z 14.0");
  await expect(cluster).toHaveCount(0);
  await expect(points).toHaveCount(2);
  await expect(page.getByRole("status").filter({ hasText: "확대했습니다." })).toHaveText("확대했습니다. 지점 2개가 보입니다.");
  const icon = page.locator(".vworld-weather-marker-icon").first();
  await expect(icon).toHaveCSS("width", "33px");
  await expect(icon).toHaveCSS("height", "33px");
  await expect(icon).toHaveCSS("font-size", "19.5px");
  await expect(page.locator("canvas.maplibregl-canvas")).toBeFocused();
});

test("묶음 확대 안내는 투명한 버튼과 지도 밖 버튼을 빼고 다음 확대에서 다시 센다", async ({ page, baseURL }) => {
  test.setTimeout(90_000);
  const { coordinates, cluster, zoomOut, points } = await openWeatherPoints(page, baseURL, [127.8, 127.8025]);
  const status = page.getByRole("status").filter({ hasText: "확대했습니다." });
  async function expand(from: number) {
    for (let zoom = from - 1; zoom >= 11; zoom--) {
      await zoomOut.click();
      await expect(coordinates).toContainText(`z ${zoom}.0`);
    }
    await expect(cluster).toHaveText("2곳");
    await expect(points).toHaveCount(0);
    await cluster.press("Enter");
    await expect(coordinates).toContainText("z 14.0");
    await expect(points).toHaveCount(2);
  }
  // 마커 풀에는 둘 다 존재한다. 지도 레이아웃과 낭독 결과의 차이를 재현한다.
  const mask = await page.addStyleTag({ content: `
    .weather-point-marker button[aria-label^="묶음 시험 위치 0:"] { opacity: 0 !important; }
    .weather-point-marker button[aria-label^="묶음 시험 위치 1:"] { translate: 200vw 0 !important; }
  ` });
  await expand(13);
  const first = page.locator('.weather-point-marker button[aria-label^="묶음 시험 위치 0:"]');
  const second = page.locator('.weather-point-marker button[aria-label^="묶음 시험 위치 1:"]');
  await expect(first).toHaveCSS("opacity", "0");
  await expect(second).not.toBeInViewport();
  await expect(status).toHaveText("확대했습니다. 보이는 지점과 묶음이 없습니다.", { timeout: 12_000 });
  await mask.evaluate(el => {
    if (!(el instanceof HTMLStyleElement)) throw new Error("시험용 스타일 요소가 아닙니다.");
    el.remove();
  });
  await expand(14);
  await expect(first).toHaveCSS("opacity", "1");
  await expect(first).toBeInViewport();
  await expect(second).toBeInViewport();
  await expect(status).toHaveText("확대했습니다. 지점 2개가 보입니다.", { timeout: 12_000 });
  await expect(page.locator("canvas.maplibregl-canvas")).toBeFocused();
});

test("줌 11에서 가까운 지점 카드와 묶음을 각각 클릭할 수 있다", async ({ page, baseURL }) => {
  // 세 번째 지점은 묶음 중심에서 약 56px로 반경 44px 밖이지만 원래 카드 영역은 원과 겹친다.
  const { coordinates, cluster, zoomOut, points } = await openWeatherPoints(page, baseURL, [127.8, 127.8025, 127.8205]);
  await zoomOut.click();
  await expect(coordinates).toContainText("z 12.0");
  await zoomOut.click();
  await expect(coordinates).toContainText("z 11.0");
  await expect(cluster).toHaveText("2곳");
  await expect(points).toHaveCount(1);
  await expect(points).toHaveAccessibleName(/^묶음 시험 위치 2:/);
  await expectSeparateButtons(points.or(cluster));
  await points.click();
  const detail = page.locator(".weather-inspector");
  await expect(detail.getByRole("heading", { name: "묶음 시험 위치 2" })).toBeVisible();
  await expect(coordinates).toContainText("center 127.8205, 36.2000 · z 11.0");
  await expectSeparateButtons(points.or(cluster));
  await cluster.click();
  await expect(coordinates).toContainText("z 14.0");
  await expect(cluster).toHaveCount(0);
});

const REGIONS = [["서울특별시", 37.56, 126.98], ["부산광역시", 35.18, 129.07], ["대구광역시", 35.87, 128.6], ["인천광역시", 37.46, 126.7], ["광주광역시", 35.16, 126.85], ["대전광역시", 36.35, 127.38], ["울산광역시", 35.54, 129.31], ["경기도", 37.3, 127.2], ["강원특별자치도", 37.8, 128.2], ["충청북도", 36.8, 127.7], ["충청남도", 36.5, 126.8], ["전북특별자치도", 35.8, 127.1], ["전라남도", 34.9, 126.9], ["경상북도", 36.4, 128.7], ["경상남도", 35.3, 128.3], ["제주특별자치도", 33.4, 126.5]] as const;
for (const width of [390, 768, 1440]) test(`전국 지역 카드는 고른 카드와 가리킨 카드까지 서로 겹치지 않는다 ${width}px`, async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  await page.setViewportSize({ width, height: 900 });
  const stamp = new Date().toISOString();
  const locations = REGIONS.map(([name, latitude, longitude], index) => ({ location_id: `region-${index}`, name, sido_name: name, sigungu_name: null, latitude, longitude, nx: null, ny: null, region_code: null, enabled: true, metadata: {} }));
  const value = (location_id: string, metric_key: string, value_number: number | null, value_text: string | null, unit: string | null) => ({ value_id: `${location_id}-${metric_key}`, location_id, provider: "python-kma-api", dataset_key: "nowcast", weather_domain: "weather", forecast_style: "nowcast", metric_key, value_number, value_text, unit, target_at: stamp, collected_at: stamp, source_record_key: "fixture" });
  await page.route("**/api/weather/**", (route) => {
    const path = new URL(route.request().url()).pathname;
    const data = path.endsWith("/locations") ? locations
      : path.endsWith("/markers") ? locations.map(({ location_id }) => ({ location_id, latest: [value(location_id, "T1H", -10.5, null, "°C"), value(location_id, "SKY", null, "구름많음", null)], forecast: [], alerts: [], measurement_point: null })) : [];
    return route.fulfill({ json: { data, meta: {} } });
  });
  await page.goto("/login?next=/weather");
  await page.locator('input[name="username"]').fill("admin");
  await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD!);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  const shown = page.locator('.weather-region-marker:not([data-region-dot="true"]) .vworld-weather-marker-button');
  await expect(shown.first()).toBeVisible({ timeout: 20_000 });
  const coordinates = page.locator(".kt-map-coordinates");
  await expect(coordinates).toContainText("z 7.2", { timeout: 20_000 });
  await page.locator(".maplibregl-ctrl-zoom-out").click();
  await expect(coordinates).toContainText("z 6.2");
  // 좁은 지도에서 자리가 모자란 지역은 점으로 남는다.
  await expect.poll(() => shown.count()).toBeGreaterThan(width === 390 ? 5 : 8);
  const overlaps = () => shown.evaluateAll((cards) => {
    const boxes = cards.map((card) => ({ name: card.getAttribute("aria-label"), box: card.getBoundingClientRect() }));
    return boxes.flatMap((a, index) => boxes.slice(index + 1)
      .filter((b) => a.box.left < b.box.right && b.box.left < a.box.right && a.box.top < b.box.bottom && b.box.top < a.box.bottom)
      .map((b) => `${a.name} / ${b.name}`));
  });
  await expect(page.locator(".weather-region-marker.selected")).toHaveCount(1);
  await expect.poll(overlaps).toEqual([]);
  // 비켜난 카드를 가리켜도 카드가 옆으로 밀리거나 이웃을 덮지 않는다.
  for (const card of await shown.all()) {
    await card.hover();
    await page.waitForTimeout(250);
    expect(await overlaps()).toEqual([]);
  }
});
