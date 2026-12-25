import { readFileSync } from "node:fs";
import ts from "typescript";
import { expectAdminDrawerLeft, expectAdminShellHeader } from "@kor-travel/ui/ops-browser-test";
import { expect, test, type Locator, type Page } from "@playwright/test";

// 공용 AdminShell(@kor-travel/ui 0.2.5) 채택 UI 시험. 메모리 fixture API만 쓰며 운영 API·타일과 무관하다.
const ADMIN_PAGES = [
  ["/", "홈"],
  ["/weather", "날씨 지도"],
  ["/locations", "위치 카탈로그"],
  ["/datasets", "데이터셋"],
  ["/sync-runs", "수집 실행"],
  ["/admin/ops", "운영 개요"],
  ["/admin/ops/dagster", "Dagster 카탈로그"],
  ["/admin/ops/schedules", "스케줄·센서"],
  ["/settings", "설정"],
  ["/api-test", "API 점검"],
  ["/settings/audit", "로그인·관리자 감사"],
  ["/settings/credentials", "비밀번호·키"],
] as const;

const SIDO = ["서울특별시", "부산광역시", "대구광역시", "인천광역시", "광주광역시", "대전광역시", "울산광역시", "경기도", "강원특별자치도", "충청북도", "충청남도", "전북특별자치도", "전라남도", "경상북도", "경상남도", "제주특별자치도"];
const SHELL_LOCATIONS = SIDO.map((sido, index) => ({ location_id: `shell-${index}`, name: `${sido} 시험 위치`, latitude: 34 + (index % 8) * 0.5, longitude: 126.5 + Math.floor(index / 8) * 1.5 + (index % 3) * 0.3, nx: null, ny: null, region_code: null, sido_name: sido, sigungu_name: null, enabled: true, metadata: {} }));

async function routeWeather(page: Page) {
  const stamp = new Date().toISOString();
  const locations = SHELL_LOCATIONS;
  const value = { value_id: "temperature", provider: "python-kma-api", dataset_key: "nowcast", weather_domain: "weather", forecast_style: "nowcast", metric_key: "T1H", metric_name: "기온", value_number: 20, value_text: null, unit: "°C", target_at: stamp, collected_at: stamp, source_record_key: "shell-fixture" };
  await page.route("**/api/weather/**", async (route) => {
    const url = new URL(route.request().url());
    const data = url.pathname.endsWith("/providers") ? [{ provider: "python-kma-api", label: "기상청", datasets: [{ key: "nowcast", label: "초단기실황" }] }]
      : url.pathname.endsWith("/locations") ? locations
      : url.pathname.endsWith("/markers") ? url.searchParams.getAll("location_id").map((id) => ({ location_id: id, latest: [{ ...value, location_id: id }], forecast: [], alerts: [], measurement_point: null }))
      : url.pathname.endsWith("/latest") ? [{ ...value, location_id: url.pathname.split("/").at(-2) }]
      : [];
    await route.fulfill({ json: { data, meta: {} } });
  });
}

async function routeAdminSettings(page: Page) {
  const settings = { writable: true, provider_keys: [
    { key: "python-kma-api", label: "기상청", env_var: "KOR_TRAVEL_WEATHER_KMA_API_KEY", env_visible: true, source: "db",
      status: { configured: true, hint: "1234", error: null }, updated_at: "2026-12-17T01:00:00Z", updated_by: "admin" },
    { key: "kakao", label: "카카오 로컬 REST API", env_var: "KOR_TRAVEL_WEATHER_KAKAO_REST_API_KEY", env_visible: true, source: "none",
      status: { configured: false, hint: null, error: null }, updated_at: null, updated_by: null },
  ] };
  const patches: unknown[] = [];
  await page.route("**/api/weather/v1/admin/me", (route) => route.fulfill({ json: { data: { actor: "admin", roles: ["viewer", "operator", "admin"] }, meta: {} } }));
  await page.route("**/api/weather/v1/admin/auth-events?*", (route) => route.fulfill({ json: { data: [
    { id: 1, at: "2026-12-17T01:00:00Z", type: "login", outcome: "success", username: "admin", reason: null, client: "127.0.0.1" },
  ], meta: {} } }));
  await page.route("**/api/weather/v1/admin/settings", async (route) => {
    if (route.request().method() === "PATCH") patches.push(route.request().postDataJSON());
    await route.fulfill({ json: { data: settings, meta: {} } });
  });
  return patches;
}

async function login(page: Page, destination: string) {
  await page.goto(`/login?next=${destination}`);
  await page.locator('input[name="username"]').fill("admin");
  await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD!);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  // `/login?next=/`도 "/"로 끝나므로 경로를 정확히 비교한다.
  await expect.poll(() => new URL(page.url()).pathname, { timeout: 30_000 }).toBe(destination);
}

// 카탈로그가 도착하면 지도는 기본 카메라(전국, zoom 6)에서 첫 위치로 한 번 자동 이동한다.
// 이동 전 전국 범위에 놓인 카드 중 새 범위 밖의 카드는 이동이 끝날 때 DOM에서 빠진다. 그 사이에
// 포커스한 카드는 포커스를 BODY로 잃고 Enter가 아무 위치도 고르지 않는다(느린 CI의 간헐 실패).
// 좌표 표시와 카드 범위는 같은 moveend 반영에서 함께 바뀌므로, 첫 위치 중심이 보이면 이동이 끝난 것이다.
function firstSelectionCenter() {
  const [first] = SHELL_LOCATIONS;
  return `center ${first.longitude.toFixed(4)}, ${first.latitude.toFixed(4)}`;
}

async function waitForFirstSelectionCamera(page: Page) {
  await expect(page.locator(".kt-map-coordinates")).toContainText(firstSelectionCenter(), { timeout: 20_000 });
}

type CameraSnapshot = { readout: string; cards: string[] };

// 모든 DOM 변경 직후의 (좌표 표시, 카드 위치 이름) 쌍을 바뀔 때만 기록한다. 시간 대기 없이 반영 단위로
// 보므로 CI 속도와 무관하게 결정적이다. 로그인 뒤 `/weather` 문서에서만 기록한다.
async function recordCameraSnapshots(page: Page) {
  await page.addInitScript(() => {
    if (location.pathname !== "/weather") return;
    const snapshots: CameraSnapshot[] = [];
    Object.assign(window, { __weatherCameraSnapshots: snapshots });
    new MutationObserver(() => {
      const readout = document.querySelector(".kt-map-coordinates")?.textContent ?? "";
      // aria-label은 "<위치 이름>: <상태> 날씨 보기"다. 날씨 요약 도착으로 바뀌는 상태는 빼고 위치만 본다.
      const cards = [...document.querySelectorAll(".weather-region-marker .vworld-weather-marker-button")]
        .map((card) => card.getAttribute("aria-label")?.split(":")[0] ?? "").sort();
      const last = snapshots.at(-1);
      if (!last || last.readout !== readout || last.cards.join("|") !== cards.join("|")) snapshots.push({ readout, cards });
    }).observe(document, { childList: true, subtree: true, characterData: true });
  });
}

async function readCameraSnapshots(page: Page) {
  const snapshots = await page.evaluate(() => (window as unknown as { __weatherCameraSnapshots: CameraSnapshot[] }).__weatherCameraSnapshots);
  // 좌표 표시가 첫 위치 중심을 처음 보인 반영이 자동 이동의 정착 시점이다.
  return { snapshots, settledAt: snapshots.findIndex((snapshot) => snapshot.readout.includes(firstSelectionCenter())) };
}

async function tabTo(page: Page, target: Locator) {
  await page.mouse.click(2, page.viewportSize()!.height - 2);
  for (let index = 0; index < 60; index += 1) {
    await page.keyboard.press("Tab");
    if (await target.evaluate((element) => element === document.activeElement)) return;
  }
  throw new Error("Tab으로 대상에 도달하지 못했다");
}

async function chrome(target: Locator) {
  return target.evaluate((element) => {
    const probe = document.createElement("span");
    probe.style.outlineColor = "var(--kt-focus)";
    document.body.append(probe);
    const focus = getComputedStyle(probe).outlineColor;
    probe.remove();
    const style = getComputedStyle(element);
    const box = element.getBoundingClientRect();
    return { focus, focusVisible: element.matches(":focus-visible"), outlineStyle: style.outlineStyle, outlineWidth: style.outlineWidth, outlineOffset: style.outlineOffset, outlineColor: style.outlineColor, borderWidth: style.borderTopWidth, borderColor: style.borderTopColor, boxShadow: style.boxShadow, transform: style.transform, y: box.y };
  });
}

for (const viewport of [{ width: 1280, height: 800 }, { width: 390, height: 844 }]) test.describe(`${viewport.width}px 관리자 셸`, () => {
  test.use({ viewport, hasTouch: viewport.width < 1024 });

  test("모든 관리자 화면의 한 줄 제목과 작은 설명", async ({ page }) => {
    test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
    // 화면 순회는 fixture 서버의 빈 응답으로 본다(날씨 전용 route는 위치 관리 화면 응답 모양과 다르다).
    // 주소 갱신 요약은 빈 응답 모양이 맞지 않으므로 조회 실패로 돌려 화면의 오류 안내 경로를 탄다.
    await page.route("**/api/address-refresh", (route) => route.fulfill({ status: 503, json: { detail: "fixture" } }));
    await login(page, "/");
    for (const [path, label] of ADMIN_PAGES) {
      await page.goto(path);
      const topBar = page.locator('[data-slot="admin-shell-header"]');
      await expect(topBar.getByRole("heading", { level: 1 })).toHaveText(`날씨 - ${label}`);
      await expect(page).toHaveTitle(`날씨 - ${label}`);
      await expect(page.getByRole("heading", { level: 1 })).toHaveCount(1);
      // 앱 설명 워드마크("Weather Scraper")는 없다.
      await expect(page.getByText(/Weather Scraper/i)).toHaveCount(0);
      const description = topBar.locator('[data-slot="admin-shell-description"]');
      await expect(description).toHaveCount(1);
      const size = await description.evaluate((element) => Number.parseFloat(getComputedStyle(element).fontSize));
      expect(size).toBeLessThanOrEqual(12);
      await expectAdminShellHeader(topBar);
      expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
    }
    await routeWeather(page);
    await page.goto("/weather");
    await expect(page.locator('[data-slot="admin-shell-description"]')).toHaveText(`활성 위치 카탈로그 ${SIDO.length}곳`);
    if (viewport.width >= 1024) {
      await expect(page.locator('[data-slot="admin-shell-rail"]')).toBeVisible();
      await expect(page.locator('[data-slot="admin-shell-menu-button"]')).toBeHidden();
      await expect(page.getByTestId("weather-common-menu").getByRole("link", { name: "날씨 지도" })).toHaveAttribute("aria-current", "page");
    }
  });

  test("Tab 포커스는 outline 2px 하나이고 누르면 테두리가 굵어지지 않는다", async ({ page }) => {
    test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
    await routeAdminSettings(page);
    await login(page, "/settings");
    const button = page.locator('[data-slot="admin-shell-actions"]').getByRole("button", { name: "새로고침" });
    await expect(button).toBeVisible();
    await expect(button).toBeEnabled();
    await page.mouse.move(1, viewport.height - 1);
    const rest = await chrome(button);
    await tabTo(page, button);
    const focus = await chrome(button);
    expect(focus.focusVisible).toBe(true);
    expect([focus.outlineStyle, focus.outlineWidth, focus.outlineOffset, focus.outlineColor]).toEqual(["solid", "2px", "2px", focus.focus]);
    // 테두리는 쉬는 상태와 같고(색·폭), ring(box-shadow)은 겹치지 않는다.
    expect([focus.borderWidth, focus.borderColor]).toEqual([rest.borderWidth, rest.borderColor]);
    expect(focus.boxShadow).toBe(rest.boxShadow);
    const box = (await button.boundingBox())!;
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
    await page.mouse.down();
    const pressed = await chrome(button);
    await page.mouse.up();
    expect([pressed.borderWidth, pressed.borderColor]).toEqual([rest.borderWidth, rest.borderColor]);
    // 공용 Button의 눌림 이동(translate-y-px, CSS `translate`, 전환 중) 1px까지만 허용한다. 전역 transform이 겹치면 2px가 된다.
    expect(pressed.transform).toBe("none");
    expect(Math.abs(pressed.y - rest.y)).toBeLessThanOrEqual(1);
    if (viewport.width < 1024) {
      const menu = page.locator('[data-slot="admin-shell-menu-button"]');
      await tabTo(page, menu);
      const menuFocus = await chrome(menu);
      expect([menuFocus.outlineStyle, menuFocus.outlineWidth, menuFocus.outlineOffset, menuFocus.outlineColor]).toEqual(["solid", "2px", "2px", menuFocus.focus]);
    }
  });

  test("지역 날씨 모두 보기 버튼과 목록이 없고 지도 마커는 키보드로 고른다", async ({ page }) => {
    test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
    await recordCameraSnapshots(page);
    await routeWeather(page);
    await login(page, "/weather");
    await waitForFirstSelectionCamera(page);
    // 첫 위치 자동 선택은 상세를 열지 않는다. 상세는 사용자가 위치를 고를 때만 열린다.
    const detail = page.getByRole("complementary", { name: "선택한 위치 상세" });
    await expect(detail).toHaveCount(0);
    const placed = page.locator('.weather-region-marker:not([aria-hidden="true"]) .vworld-weather-marker-button');
    await expect(placed.first()).toBeVisible({ timeout: 20_000 });
    await expect(page.getByRole("button", { name: /지역 날씨/ })).toHaveCount(0);
    await expect(page.getByRole("region", { name: "모든 지역 대표 날씨" })).toHaveCount(0);
    await expect(page.locator(".weather-region-access, .weather-region-access-list")).toHaveCount(0);
    // 자리가 없어 숨긴 카드는 키보드에서도 빠진다.
    for (const hidden of await page.locator('.weather-region-marker[aria-hidden="true"] .vworld-weather-marker-button').all()) {
      await expect(hidden).toHaveAttribute("tabindex", "-1");
    }
    const marker = placed.first();
    await expect(marker).toHaveAttribute("tabindex", "0");
    // 정착한 뒤 고르기 직전까지 놓인 카드가 DOM에서 빠지지 않아야 포커스한 카드가 Enter까지 남는다.
    // 빠졌다면 Enter 뒤 "상세 없음" 대신 어느 반영에서 어떤 카드가 빠졌는지로 실패한다.
    const { snapshots, settledAt } = await readCameraSnapshots(page);
    expect(settledAt).toBeGreaterThan(0);
    const settledCards = snapshots[settledAt].cards;
    for (const snapshot of snapshots.slice(settledAt + 1)) {
      expect(settledCards.every((name) => snapshot.cards.includes(name)), JSON.stringify({ settledCards, snapshot })).toBe(true);
    }
    await marker.focus();
    await page.keyboard.press("Enter");
    await expect(page.getByRole("complementary", { name: "선택한 위치 상세" })).toBeVisible();
  });

  test("첫 위치 자동 이동을 알리는 좌표 표시와 카드 범위는 같은 반영에서 바뀐다", async ({ page }) => {
    test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
    // waitForFirstSelectionCamera의 전제(좌표 표시가 정착을 보이면 카드 범위도 이미 바뀌었다)를 DOM 반영 단위로 확인한다.
    // 정착 뒤 고르기 전까지 카드가 빠지지 않는다는 다른 전제는 키보드 선택 시험이 고르기 직전에 본다.
    await recordCameraSnapshots(page);
    await routeWeather(page);
    await login(page, "/weather");
    await waitForFirstSelectionCamera(page);
    const { snapshots, settledAt } = await readCameraSnapshots(page);
    expect(settledAt).toBeGreaterThan(0);
    // 이동 전 기본 카메라(전국)에는 이 fixture의 시도 카드가 가장 많이 놓인다.
    const nationwide = snapshots.slice(0, settledAt).reduce<string[]>((most, snapshot) => snapshot.cards.length > most.length ? snapshot.cards : most, []);
    const settledCards = snapshots[settledAt].cards;
    // 좌표 표시가 첫 위치를 처음 보인 그 반영에서 새 범위 밖 카드는 이미 빠져 있다. 이 fixture의 첫 위치(남서쪽)
    // 범위에는 북쪽 시도가 들어가지 않으므로, 같은 수라면 좌표만 먼저 바뀌고 카드는 뒤늦게 빠지는 것이다.
    expect(settledCards.length).toBeGreaterThan(0);
    expect(settledCards.every((name) => nationwide.includes(name))).toBe(true);
    expect(settledCards.length, JSON.stringify({ nationwide, settledCards })).toBeLessThan(nationwide.length);
  });
});

// 관리 홈은 `/`다. geo처럼 `/admin`으로 들어온 운영자가 로그인 뒤 404를 보지 않게 한다.
// 안전한 로컬 next는 그대로 따르고, 외부·프로토콜 상대 next는 홈으로 막는다.
test("로그인 복귀: next 없음·/admin은 홈 /, 안전한 next는 그대로, 외부 next는 /", async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  const origin = new URL(test.info().project.use.baseURL!).origin;
  for (const [entry, expected] of [
    ["/admin", "/"],
    ["/login", "/"],
    ["/login?next=/admin", "/"],
    ["/login?next=/locations", "/locations"],
    ["/login?next=%2F%2Fevil.example%2Fadmin", "/"],
    ["/login?next=https%3A%2F%2Fevil.example%2Fadmin", "/"],
  ] as const) {
    await page.context().clearCookies();
    await page.goto(entry);
    await expect(page).toHaveURL(/\/login(\?|$)/);
    await page.locator('input[name="username"]').fill("admin");
    await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD!);
    await page.getByRole("button", { name: "로그인", exact: true }).click();
    await expect.poll(() => new URL(page.url()).pathname, { timeout: 30_000, message: entry }).toBe(expected);
    expect(new URL(page.url()).origin, entry).toBe(origin);
  }
});

test.describe("390px 메뉴 drawer", () => {
  // 위치 측정이 열림 애니메이션 시점에 좌우되지 않게 한다.
  test.use({ viewport: { width: 390, height: 844 }, hasTouch: true, contextOptions: { reducedMotion: "reduce" } });
  test("좌측 drawer로 메뉴를 열고 이동하면 닫힌다", async ({ page }) => {
    test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
    await routeWeather(page);
    await login(page, "/weather");
    await expect(page.locator('[data-slot="admin-shell-rail"]')).toBeHidden();
    const menuButton = page.locator('[data-slot="admin-shell-menu-button"]');
    await expect(menuButton).toBeVisible();
    // 열기 전에는 상단 바 한 줄 외에 메뉴가 화면을 차지하지 않는다.
    await expect(page.getByRole("dialog")).toHaveCount(0);
    await menuButton.click();
    const drawer = page.getByRole("dialog", { name: "메뉴" });
    await expect(drawer).toBeVisible();
    await expectAdminDrawerLeft(drawer);
    await expect(drawer.getByRole("link", { name: "날씨 지도" })).toHaveAttribute("aria-current", "page");
    await expect(drawer.getByRole("button", { name: "로그아웃" })).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(drawer).toBeHidden();
    await expect(menuButton).toBeFocused();
    await menuButton.click();
    await page.getByRole("dialog", { name: "메뉴" }).getByRole("link", { name: "수집 실행" }).click();
    await expect(page).toHaveURL(/\/sync-runs$/);
    await expect(page.getByRole("dialog")).toHaveCount(0);
    await expect(page.getByRole("heading", { level: 1 })).toHaveText("날씨 - 수집 실행");
  });

  test("움직임 줄이기에서도 처리 중 표시는 멈추지 않는다", async ({ page }) => {
    test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
    await routeWeather(page);
    // 답이 오지 않는 요청 하나로 홈을 "불러오는 중"에 둔다.
    await page.route("**/api/weather/v1/admin/sync-runs**", () => new Promise<void>(() => {}));
    await login(page, "/");
    const spinner = page.getByRole("button", { name: "새로고침", exact: true }).locator("svg");
    await expect(spinner).toHaveCSS("animation-name", "spin");
    await expect(spinner).toHaveCSS("animation-iteration-count", "infinite");
    await expect(spinner).toHaveCSS("animation-duration", "1.6s");
  });
});

// 복사한 포커스 분기 대신 실제 배치 effect/배치 함수와 앱 CSS를 Chromium에서 실행한다.
const markerSource = readFileSync("components/weather-map.tsx", "utf8");
const markerTree = ts.createSourceFile("weather-map.tsx", markerSource, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
let positionEffect: ts.Expression | undefined;
function findPositionEffect(node: ts.Node) {
  if (ts.isCallExpression(node) && node.expression.getText(markerTree) === "useEffect"
    && node.arguments[0]?.getText(markerTree).includes("const offsets = layoutWeatherRegionCards")) positionEffect = node.arguments[0];
  ts.forEachChild(node, findPositionEffect);
}
findPositionEffect(markerTree);
const layoutNode = markerTree.statements.find(node => ts.isFunctionDeclaration(node) && node.name?.text === "layoutWeatherRegionCards");
if (!positionEffect || !layoutNode) throw new Error("실제 지역 카드 배치 effect와 함수가 필요합니다.");
const positionCode = ts.transpileModule("const effect = " + positionEffect.getText(markerTree), { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
const layoutCode = ts.transpileModule(layoutNode.getText(markerTree).replace("export ", ""), { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
const overflowCSS = readFileSync("app/globals.css", "utf8")
  .match(/\.weather-region-marker\[data-region-overflow="true"\] \.vworld-weather-marker-button\s*\{[^}]+\}/)?.[0];
if (!overflowCSS) throw new Error("실제 숨김 CSS가 필요합니다.");

for (const cleanupBetween of [false, true]) for (const userMoved of [false, true]) test("390px 실제 지역 배치가 숨긴 포커스: " + (cleanupBetween ? "다음 frame 전 effect cleanup · " : "") + (userMoved ? "사용자의 다른 입력 유지" : "브라우저 BODY blur 복구"), async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.setContent('<style>#map {position:relative;width:200px;height:100px}.weather-region-marker {position:absolute;left:20px;top:20px}.vworld-weather-marker-button {width:150px;height:50px}' + overflowCSS + '</style><div id="map"><div class="weather-region-marker"><button id="visible" class="vworld-weather-marker-button">보이는 지역</button></div><div id="hidden-host" class="weather-region-marker"><button id="hidden" class="vworld-weather-marker-button">공간 부족 지역</button></div><canvas tabindex="0"></canvas></div><input id="user" aria-label="다른 입력"><output id="selected"></output>');
  const result = await page.evaluate(async ({ positionCode, layoutCode, userMoved, cleanupBetween }) => {
    const root = document.querySelector<HTMLElement>("#map")!;
    const host = document.querySelector<HTMLElement>("#hidden-host")!;
    const button = document.querySelector<HTMLButtonElement>("#hidden")!;
    const user = document.querySelector<HTMLInputElement>("#user")!;
    document.querySelector("#visible")!.addEventListener("click", () => {
      document.querySelector("#selected")!.textContent = "선택됨";
    });
    let browserBlurred = false;
    const setAttribute = host.setAttribute.bind(host);
    host.setAttribute = (name, value) => {
      setAttribute(name, value);
      if (name !== "aria-hidden" || value !== "true") return;
      // 실제 visibility 변경의 스타일 계산을 완료시킨다. focus/contains/document는 모의하지 않는다.
      button.getBoundingClientRect();
      browserBlurred ||= document.activeElement === document.body;
      if (userMoved) queueMicrotask(() => user.focus());
    };
    button.focus();
    const hadFocus = document.activeElement === button;
    const startEffect = () => new Function("map", "mapReady", "mode", "regionLevel", "markers",
      layoutCode + "\n" + positionCode + "\nreturn effect();")({
        current: { getContainer: () => root, getCanvas: () => root.querySelector("canvas"), on() {}, off() {} },
      }, true, "map", "sido", [1, 2]) as () => void;
    let cleanup = startEffect();
    try {
      // 같은 첫 frame에서 position 다음에 React cleanup→새 effect가 올 수 있다.
      await new Promise<void>(resolve => requestAnimationFrame(() => {
        if (cleanupBetween) {
          cleanup();
          cleanup = startEffect();
        }
        requestAnimationFrame(() => resolve());
      }));
      return { hadFocus, browserBlurred, active: document.activeElement?.id, overflow: host.dataset.regionOverflow, tabIndex: button.tabIndex };
    } finally { cleanup(); }
  }, { positionCode, layoutCode, userMoved, cleanupBetween });
  expect(result).toEqual({ hadFocus: true, browserBlurred: true, active: userMoved ? "user" : "visible", overflow: "true", tabIndex: -1 });
  if (!userMoved) {
    await page.keyboard.press("Enter");
    await expect(page.locator("#selected")).toHaveText("선택됨");
  }
});

test("설정 화면은 공용 설정 구역과 브랜드 rail·계정 표시를 쓴다", async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  await page.setViewportSize({ width: 1280, height: 800 });
  const patches = await routeAdminSettings(page);
  await login(page, "/settings");
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("날씨 - 설정");
  // rail: 브랜드 어두운 면, 하단 계정·권한 뒤 로그아웃.
  const rail = page.locator('[data-slot="admin-shell-rail"]');
  const identity = rail.locator('[data-slot="admin-identity"]');
  await expect(identity).toContainText("admin");
  await expect(identity).toContainText("관리자");
  const lightness = await rail.evaluate((element) => {
    const [r, g, b] = getComputedStyle(element).backgroundColor.match(/[\d.]+/g)!.map(Number);
    return (0.2126 * r + 0.7152 * g + 0.0722 * b) / 255;
  });
  expect(lightness).toBeLessThan(0.35);
  await expect(rail.getByRole("link", { name: "설정" })).toHaveAttribute("aria-current", "page");
  // 키 쓰기: 입력한 키만 보내고 저장 후 입력을 비운다.
  const form = page.locator('[data-slot="secret-settings-form"]');
  await expect(form.locator('[data-slot="secret-status-badge"]').first()).toContainText("1234");
  await form.getByLabel("카카오 로컬 REST API").fill("  kakao-key-0123456789  ");
  await form.getByRole("button", { name: "저장", exact: true }).click();
  await expect(form.getByText("저장했습니다.")).toBeVisible();
  expect(patches).toEqual([{ provider_keys: { kakao: "kakao-key-0123456789" } }]);
  await expect(form.getByLabel("카카오 로컬 REST API")).toHaveValue("");
  // 저장 키 삭제는 확인 후 null을 보낸다.
  await page.getByRole("button", { name: "기상청 저장한 값 지우기" }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "지우기" }).click();
  await expect.poll(() => patches.length).toBe(2);
  expect(patches[1]).toEqual({ provider_keys: { "python-kma-api": null } });
  await expect(page.locator('[data-slot="auth-event-row"]')).toHaveCount(1);
  // 복원 직전 열어 둔 확인 창은 폼과 함께 닫혀 이전 세대의 저장을 실행할 수 없다.
  await page.getByRole("button", { name: "기상청 저장한 값 지우기" }).click();
  let release!: () => void;
  const delayed = new Promise<void>(resolve => { release = resolve; });
  await page.route("**/api/weather/v1/admin/me", async route => {
    await delayed;
    await route.fulfill({ json: { data: { actor: "next", roles: ["viewer"] }, meta: {} } });
  });
  await page.evaluate(() => window.dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true })));
  await expect(page.locator('[data-slot="auth-event-row"]')).toHaveCount(0);
  await expect(form).toHaveCount(0);
  await expect(page.getByRole("alertdialog")).toHaveCount(0);
  release();
  await expect(rail.locator('[data-slot="admin-identity"]')).toContainText("next");
  await expect(page.locator('[data-slot="auth-event-row"]')).toHaveCount(0);
  await expect(form).toHaveAttribute("data-readonly", "true");
  expect(patches).toHaveLength(2);
  // 예전 경로는 설정 화면으로 옮긴다.
  await page.goto("/settings/providers");
  await expect.poll(() => new URL(page.url()).pathname).toBe("/settings");
});

test("계정이 없는 응답에서는 설정 새로고침을 비활성화한다", async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  await page.route("**/api/weather/v1/admin/me", (route) => route.fulfill({ json: { data: [], meta: {} } }));
  await login(page, "/settings");
  await expect(page.getByText("설정을 볼 권한이 없습니다.", { exact: true })).toBeVisible();
  await expect(page.locator('[data-slot="admin-shell-actions"]').getByRole("button", { name: "새로고침" })).toBeDisabled();
});

test("역할 없는 /me 응답은 최소 권한·권한 확인 불가·다시 시도 안내로 셸을 유지한다(AC-17)", async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  await page.setViewportSize({ width: 1280, height: 800 });
  let meCalls = 0;
  await page.route("**/api/weather/v1/admin/me", (route) => {
    meCalls += 1;
    return route.fulfill({ json: { data: { actor: "admin" }, meta: {} } });
  });
  await page.route("**/api/weather/v1/admin/settings", (route) => route.fulfill({ json: { data: {
    writable: true,
    provider_keys: [{
      key: "kakao", label: "카카오 로컬 REST API", env_var: "KOR_TRAVEL_WEATHER_KAKAO_REST_API_KEY", env_visible: true,
      source: "none", status: { configured: false, hint: null, error: null }, updated_at: null, updated_by: null,
    }],
  }, meta: {} } }));
  await login(page, "/settings");
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("날씨 - 설정");
  const notice = page.getByTestId("weather-admin-roles-notice");
  await expect(notice).toHaveAttribute("role", "alert");
  await expect(notice).toContainText("권한 정보를 받지 못했습니다");
  await expect(page.locator('[data-slot="admin-shell-rail"] [data-slot="admin-identity"]')).toContainText("권한 확인 불가");
  // 최소 권한: 관리자 쓰기는 잠긴다.
  await expect(page.getByText("관리자만 변경할 수 있습니다.")).toBeVisible();
  const before = meCalls;
  await notice.getByRole("button", { name: "다시 시도" }).click();
  await expect.poll(() => meCalls).toBeGreaterThan(before);
});

for (const event of ["active", "focus", "pageshow", "logout"]) {
  test(`비밀번호 제출 직전 세션 확인: ${event}`, async ({ page }) => {
    test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
    await routeAdminSettings(page);
    await page.route("**/api/auth/password", route => route.fulfill({ json: { version: 1 } }));
    await login(page, "/settings");
    const current = page.locator('input[name="current"]');
    await current.fill("fixture-current");
    const typed = await current.elementHandle();
    for (const name of ["next", "repeat"]) await page.locator(`input[name="${name}"]`).fill("fixture-replacement");
    await page.route("**/api/weather/v1/admin/me", route =>
      route.fulfill({ json: { data: { actor: "next", roles: ["viewer"] }, meta: {} } }));
    // 네트워크 도착 전 취소된 요청도 잡도록 같은 작업에서 fetch 호출 자체를 센다.
    const writes = await current.evaluate((element, cause) => {
      const form = (element as HTMLInputElement).form!;
      if (!form.checkValidity()) throw new Error("비밀번호 시험 입력 오류");
      const calls: string[] = [];
      const original = window.fetch;
      window.fetch = (input, init) => {
        if (init?.method === "POST" || init?.method === "PATCH") {
          calls.push(init.method);
          return Promise.resolve(Response.json({ version: 2 }));
        }
        return original(input, init);
      };
      try {
        if (cause === "logout") window.dispatchEvent(new Event("ktm:admin-logout"));
        if (cause === "focus") window.dispatchEvent(new Event("focus"));
        if (cause === "pageshow") window.dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
        if (form.isConnected) form.requestSubmit();
        return calls;
      } finally {
        window.fetch = original;
      }
    }, event);
    expect(writes).toEqual(event === "active" ? ["POST"] : []);
    if (event === "active") return;
    // 다시 확인한 뒤에는 새 계정의 빈 입력란이 나올 수 있다. 이전 계정이 적던 입력란은 버려져야 한다.
    await expect.poll(() => typed!.evaluate((element) => element.isConnected)).toBe(false);
    if (event === "logout") await expect(current).toHaveCount(0);
    else await expect(current).toHaveValue("");
  });
}
