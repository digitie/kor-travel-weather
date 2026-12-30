// SPDX-License-Identifier: GPL-3.0-or-later
import { expect, test, type Page } from "@playwright/test";

async function login(page: Page, destination: string) {
  await page.goto(`/login?next=${destination}`);
  await page.locator('input[name="username"]').fill("admin");
  await page
    .locator('input[name="password"]')
    .fill(process.env.E2E_UI_PASSWORD!);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  await expect(page).toHaveURL(new RegExp(`${destination}$`));
}

test("공용 로그인은 서버 원문을 숨기고 재시도 성공 시 로그인 방문 기록을 교체한다", async ({ page, baseURL }) => {
  test.skip(!baseURL || !["localhost", "127.0.0.1", "[::1]"].includes(new URL(baseURL).hostname));
  let attempts = 0;
  await page.route("**/api/auth/login", async (route) => {
    const request = route.request();
    expect(request.method()).toBe("POST");
    expect(request.postDataJSON()).toEqual({ username: "admin", password: "local-fixture", next: "/weather" });
    attempts += 1;
    if (attempts === 1) {
      await route.fulfill({ status: 503, json: { detail: "서버 내부 원문" } });
    } else {
      await route.fulfill({ json: { next: "/weather" } });
    }
  });
  await page.route((url) => url.pathname === "/weather", (route) => route.fulfill({ contentType: "text/html", body: "<main>관측</main>" }));
  await page.goto("/login?next=/weather");
  const password = page.locator('input[name="password"]');
  await expect(password).toBeEnabled();
  const entries = await page.evaluate(() => history.length);
  await password.fill("local-fixture");
  await password.press("Enter");
  await expect(page.getByTestId("weather-common-login").getByRole("alert")).toHaveText("로그인 서비스를 사용할 수 없습니다. 잠시 후 다시 시도해 주세요.");
  await expect(page.getByText("서버 내부 원문")).toHaveCount(0);
  await expect(password).toHaveValue("");
  await password.fill("local-fixture");
  await password.press("Enter");
  await expect(page).toHaveURL("/weather");
  expect(attempts).toBe(2);
  expect(await page.evaluate(() => history.length)).toBe(entries);
});

const location = {
  location_id: "seoul",
  name: "서울",
  latitude: 37.5665,
  longitude: 126.978,
  nx: 60,
  ny: 127,
  enabled: true,
  region_code: null,
  metadata: {},
};

test("실패한 요청의 번호를 오류 문구 아래에 보인다", async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD);
  const requestId = "0198f7a2-4c1e-7b3a-9d25-6f0e8a1b2c3d";
  let attempts = 0;
  await page.route("**/api/weather/v1/admin/providers", route => {
    attempts++;
    return route.fulfill({
      status: 503,
      contentType: "application/problem+json",
      json: { detail: "시험 오류", request_id: requestId },
    });
  });
  await login(page, "/datasets");
  // 503은 두 번 재시도한다. 화면 이동 완료와 마지막 응답 도착을 구분한다.
  await expect.poll(() => attempts, { timeout: 15_000 }).toBe(3);
  const error = page.getByRole("alert").filter({ hasText: "시험 오류" });
  await expect(error).toBeVisible();
  const note = error.locator('[data-slot="request-id-note"]');
  await expect(note).toContainText(requestId);
  await expect(note.getByRole("button")).toBeVisible();
});

test("상세의 예보 오류와 행정 경계 오류는 요청 번호를 문구와 나눠 보인다", async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD);
  const requestId = "0198f7a2-4c1e-7b3a-9d25-6f0e8a1b2c3d";
  const boundaryId = "0198f7a2-5d2f-7c4b-8e36-7a1f9b2c3d4e";
  await page.route("**/api/weather/**", (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/admin/me")) return route.fulfill({ json: { data: { actor: "admin", roles: ["viewer", "operator", "admin"] }, meta: {} } });
    if (path.endsWith("/forecast")) return route.fulfill({
      status: 503,
      contentType: "application/problem+json",
      json: { detail: "시험 오류", request_id: requestId },
    });
    const data = path.endsWith("/locations") ? [location]
      : path.endsWith("/markers") ? [{ location_id: location.location_id, latest: [], forecast: [], alerts: [] }] : [];
    return route.fulfill({ json: { data, meta: {} } });
  });
  await page.route("**/api/region-boundary?*", (route) => route.fulfill({
    status: 502,
    json: { data: null, detail: "행정 경계 서버에 연결하지 못했습니다.", request_id: boundaryId },
  }));
  await login(page, "/weather");
  await page.getByRole("tab", { name: "목록", exact: true }).click();
  await page.locator(".location-list").getByRole("button", { name: /서울/ }).click();
  const boundary = page.locator(".weather-boundary-status");
  await expect(boundary).toContainText(boundaryId);
  const detail = page.locator(".weather-inspector");
  for (const [width, text] of [[1280, 100], [390, 100], [390, 200]] as const) {
    await page.setViewportSize({ width, height: 900 });
    await page.evaluate((size) => { document.documentElement.style.fontSize = `${size}%`; }, text);
    // 넓은 화면에서 연 상세는 좁아지면 펼친 시트가 된다. 접어서 지도를 본다.
    const collapse = detail.getByRole("button", { name: "상세 줄이기", exact: true });
    if (width === 390 && await collapse.isVisible()) await collapse.click();
    // 상세 카드나 시트가 문구와 복사 단추를 가리지 않는다.
    await expect.poll(async () => {
      const [card, status] = await Promise.all([detail.boundingBox(), boundary.boundingBox()]);
      return card && status ? Math.max(status.y - (card.y + card.height), card.y - (status.y + status.height)) : -1;
    }).toBeGreaterThanOrEqual(0);
    await boundary.getByRole("button").click();
  }
  await expect(detail.getByText("시험 오류", { exact: true })).toHaveCount(1);
  await expect(detail.getByText(requestId)).toHaveCount(1);
  await detail.getByRole("button", { name: "상세 크게 보기", exact: true }).click();
  await expect(detail.getByText(requestId)).toHaveCount(1);
  await expect(detail.locator(".forecast-section").locator('[data-slot="request-id-note"]').getByRole("button")).toBeVisible();
});

test("RHF·Zod 유효성 검사와 공통 위치 표·상태 변경", async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD);
  let created: Record<string, unknown> | undefined;
  let enabled = true;
  let posts = 0;
  let release!: () => void;
  const saving = new Promise<void>((resolve) => { release = resolve; });
  await page.route("**/api/weather/v1/admin/locations**", async (route) => {
    const request = route.request();
    if (request.method() === "POST") { posts += 1; created = request.postDataJSON(); await saving; }
    if (request.method() === "PATCH") enabled = request.postDataJSON().enabled;
    await route.fulfill({
      json: {
        data:
          request.method() === "GET"
            ? [{ ...location, enabled }, ...(created ? [created] : [])]
            : request.method() === "PATCH" ? { ...location, enabled } : created,
        meta: { page: { total: created ? 2 : 1 } },
      },
    });
  });
  await login(page, "/locations");
  const table = page.getByRole("table", { name: "등록된 위치 목록" });
  await expect(
    table.getByRole("columnheader", { name: "위치", exact: true }),
  ).toBeVisible();
  await expect(table).not.toContainText("<tr>");
  await table.getByRole("button", { name: "비활성화", exact: true }).click();
  await expect(table.getByText("사용 안 함", { exact: true })).toBeVisible();
  await page.getByLabel("위치 ID", { exact: true }).fill("new-seoul");
  await page.getByLabel("이름", { exact: true }).fill("새 서울");
  await page.getByLabel("위도", { exact: true }).fill("91");
  await page.getByRole("button", { name: "위치 추가", exact: true }).click();
  await expect(page.locator(".location-create-form").getByRole("alert")).toContainText("유효한 좌표");
  expect(created).toBeUndefined();
  await page.getByLabel("위도", { exact: true }).fill("37.5");
  const add = page.locator(".location-create-form").getByRole("button");
  await add.focus();
  await add.press("Enter");
  await expect.poll(() => created?.latitude).toBe(37.5);
  // 보내는 동안 단추가 초점을 지키고 다시 보내지 않는다.
  await expect(add).toHaveAttribute("aria-busy", "true");
  await expect(add).toBeFocused();
  await add.press("Enter");
  await page.getByLabel("이름", { exact: true }).press("Enter");
  release();
  expect(created?.enabled).toBe(true);
  await expect(page.getByLabel("위치 ID", { exact: true })).toHaveValue("");
  await expect(table.getByRole("row").filter({ hasText: "new-seoul" })).toHaveCount(1);
  await expect(table.getByText("새 서울", { exact: true })).toBeVisible();
  await expect(table.getByText("사용 안 함", { exact: true })).toBeVisible();
  expect(posts).toBe(1);
});

test("좁은 화면의 위치 등록은 경계 밖 좌표를 차단하고 저장 실패 후 값을 유지해 재시도한다", async ({ page, baseURL }) => {
  test.skip(!process.env.E2E_UI_PASSWORD || !baseURL || !["localhost", "127.0.0.1", "[::1]"].includes(new URL(baseURL).hostname));
  await page.setViewportSize({ width: 390, height: 844 });
  const bodies: Record<string, unknown>[] = [];
  const requestId = "0198f7a2-4c1e-7b3a-9d25-6f0e8a1b2c3e";
  let saved = false;
  await page.route("**/api/weather/v1/admin/locations**", async route => {
    const request = route.request();
    if (request.method() === "POST") {
      bodies.push(request.postDataJSON());
      if (bodies.length === 1) return route.fulfill({
        status: 409, contentType: "application/problem+json",
        json: { detail: "등록 충돌", request_id: requestId },
      });
      saved = true;
      return route.fulfill({ status: 201, json: { data: bodies[1], meta: {} } });
    }
    expect(request.method()).toBe("GET");
    const data = saved ? [bodies[1]] : [];
    return route.fulfill({ json: { data, meta: { page: { total: data.length } } } });
  });
  await login(page, "/locations");
  await expect(page.getByText("등록된 위치가 없습니다.")).toBeVisible();
  const form = page.locator(".location-create-form");
  const name = form.getByLabel("이름", { exact: true });
  const id = form.getByLabel("위치 ID", { exact: true });
  const latitude = form.getByLabel("위도", { exact: true });
  const longitude = form.getByLabel("경도", { exact: true });
  const save = form.getByRole("button", { name: "위치 추가" });
  await id.fill("  edge-point  ");
  await name.fill("경계 관측소");
  const baseline = await name.evaluate(el => el.clientHeight);
  await page.evaluate(() => { document.documentElement.style.fontSize = "200%"; });
  await expect.poll(() => name.evaluate(el => el.clientHeight)).toBeGreaterThan(baseline);
  for (const input of [id, name, latitude, longitude]) {
    await expect.poll(() => input.evaluate(el => {
      const css = getComputedStyle(el);
      const inner = el.clientHeight - parseFloat(css.paddingTop) - parseFloat(css.paddingBottom);
      const box = el.getBoundingClientRect();
      return inner >= parseFloat(css.lineHeight) - 1 && box.left >= -1 && box.right <= innerWidth + 1;
    })).toBe(true);
  }
  await latitude.fill("-90");
  await longitude.fill("180.01");
  await save.click();
  await expect(longitude).toHaveAttribute("aria-invalid", "true");
  await expect(latitude).toHaveAttribute("aria-invalid", "false");
  expect(bodies).toHaveLength(0);
  await longitude.fill("180");
  await save.click();
  const conflict = page.getByRole("alert").filter({ hasText: "등록 충돌" });
  await expect(conflict).toBeVisible();
  await expect(conflict.locator('[data-slot="request-id-note"]')).toContainText(requestId);
  await expect(name).toHaveValue("경계 관측소");
  await expect(longitude).toHaveValue("180");
  await expect(page.getByRole("table", { name: "등록된 위치 목록" })).toHaveCount(0);
  expect(bodies).toEqual([{ location_id: "edge-point", name: "경계 관측소", latitude: -90, longitude: 180, nx: 60, ny: 127, enabled: true }]);
  await save.click();
  const row = page.getByRole("table", { name: "등록된 위치 목록" }).getByRole("row").filter({ hasText: "edge-point" });
  await expect(row).toHaveCount(1);
  await expect(row).toContainText("경계 관측소");
  await expect(row).toContainText("사용 중");
  await expect(conflict).toHaveCount(0);
  await expect(page.getByText(requestId)).toHaveCount(0);
  await expect(id).toHaveValue("");
  await expect(name).toHaveValue("");
  await expect(latitude).toHaveValue("37.5665");
  expect(bodies).toEqual([bodies[0], bodies[0]]);
});

test("Zustand 실행 확장과 공통 원본 표는 해당 행 바로 아래 표시된다", async ({
  page,
}) => {
  test.skip(!process.env.E2E_UI_PASSWORD);
  const run = {
    run_id: "fixture-run-id",
    provider: "python-kma-api",
    dataset_key: "nowcast",
    status: "success",
    started_at: "2026-11-11T00:00:00Z",
    finished_at: null,
    heartbeat_at: null,
    error: null,
    values_loaded: 10,
    locations_total: 1,
    grids_fetched: 1,
    mid_groups_fetched: 0,
    requests_fetched: 1,
  };
  await page.route("**/api/weather/**", (route) => {
    const path = new URL(route.request().url()).pathname;
    const data = path.endsWith("/sources")
      ? [
          {
            source_record_key: "source-full-key",
            provider: run.provider,
            dataset_key: "nowcast",
            source_entity_id: "seoul",
            row_count: 10,
            fetched_at: run.started_at,
          },
        ]
      : path.endsWith("/providers")
        ? [
            {
              provider: run.provider,
              label: "기상청",
              datasets: [{ key: "nowcast", label: "실황" }],
            },
          ]
        : [run];
    return route.fulfill({ json: { data, meta: {} } });
  });
  await login(page, "/sync-runs");
  const table = page.getByRole("table", {
    name: "수집 실행 목록",
    exact: true,
  });
  const expand = table.getByRole("button", { name: /fixture-/ });
  await expand.click();
  await expect(expand).toHaveAttribute("aria-expanded", "true");
  const details = page.getByRole("region", { name: run.run_id, exact: true });
  await details.getByRole("button", { name: /원본 데이터/ }).click();
  await expect(
    details
      .getByRole("table", { name: "실행 원본 데이터" })
      .getByText("source-full-key"),
  ).toBeVisible();
  expect(
    await details.evaluate(
      (element) => element.closest("tr")?.previousElementSibling?.textContent,
    ),
  ).toContain("기상청");
  await expand.click();
  await expect(details).toHaveCount(0);
});


for (const [path, api, empty] of [
  ["/sync-runs", "sync-runs", "아직 수집 실행이 없습니다."],
  ["/locations", "admin/locations", "등록된 위치가 없습니다."],
] as const) test("읽는 중이거나 읽지 못했으면 없다고 하지 않는다 " + path, async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD);
  let release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  await page.route("**/api/weather/**", async (route) => {
    if (!new URL(route.request().url()).pathname.endsWith(api)) return route.fulfill({ json: { data: [], meta: {} } });
    await gate;
    return route.fulfill({ status: 500, json: { detail: "시험용 실패" } });
  });
  await login(page, path);
  await expect(page.locator('main [aria-busy="true"]').first()).toBeVisible();
  await expect(page.getByText(empty)).toHaveCount(0);
  release();
  await expect(page.getByText("시험용 실패")).toBeVisible();
  await expect(page.getByText(empty)).toHaveCount(0);
});

test("시간별 공통 표와 기온 그래프의 열 정렬·Pretendard 실제 로드", async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD);
  await page.setViewportSize({ width: 375, height: 812 });
  const now = new Date(); now.setUTCMinutes(0, 0, 0);
  const value = { value_id: "current", location_id: location.location_id, provider: "python-kma-api",
    dataset_key: "short", forecast_style: "short", metric_key: "TMP", metric_name: "기온", value_number: 0,
    value_text: null, unit: "deg_c", target_at: now.toISOString(), issued_at: now.toISOString(), collected_at: now.toISOString() };
  const forecast = Array.from({ length: 24 }, (_, index) => ({ ...value, value_id: `hour-${index}`,
    target_at: new Date(now.getTime() + index * 3600000).toISOString(), value_number: index - 2 }));
  await page.route("**/api/weather/**", route => {
    const path = new URL(route.request().url()).pathname;
    const data = path.endsWith("/locations") ? [location]
      : path.endsWith("/providers") ? [{ provider: value.provider, label: "기상청", datasets: [{ key: "short", label: "단기예보" }] }]
      : path.endsWith("/markers") ? [{ location_id: location.location_id, latest: [value], forecast, alerts: [] }]
      : path.endsWith("/forecast") ? forecast : [value];
    return route.fulfill({ json: { data, meta: {} } });
  });
  await login(page, "/weather");
  await page.getByRole("tab", { name: "목록", exact: true }).click();
  await page.locator(".location-list").getByRole("button", { name: /서울/ }).click();
  const detail = page.locator(".weather-inspector");
  await detail.getByRole("button", { name: "상세 크게 보기", exact: true }).click();
  const table = detail.getByRole("table", { name: "한국 시간 기준 기온과 강수·습도·바람 예보" });
  await expect(table.getByRole("columnheader")).toHaveCount(25);
  await table.scrollIntoViewIfNeeded();
  const alignment = await detail.evaluate(element => {
    const graph = element.querySelector<SVGSVGElement>(".weather-temperature-graph")!;
    const headers = [...element.querySelectorAll<HTMLTableCellElement>(".weather-hourly th")];
    const circles = [...graph.querySelectorAll("circle")];
    const bounds = graph.getBoundingClientRect();
    return circles.map((circle, index) => Math.abs(bounds.x + circle.cx.baseVal.value
      - (headers[index + 1].getBoundingClientRect().x + headers[index + 1].getBoundingClientRect().width / 2)));
  });
  expect(Math.max(...alignment)).toBeLessThanOrEqual(1);
  await expect.poll(() => page.evaluate(() => [...document.fonts].some(font => font.family.includes("Pretendard") && font.status === "loaded"))).toBe(true);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await page.screenshot({ path: "test-results/weather-common-hourly-375.png", fullPage: true });
});
