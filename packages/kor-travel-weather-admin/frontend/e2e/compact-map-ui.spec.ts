import { expect, test } from "@playwright/test";

// 저장된 날씨 응답 fixture로 UI만 검증한다. 운영 API·실제 VWorld 타일 수용과 구분한다.
for (const width of [375, 1440]) test.describe(`${width}px 입력 환경`, () => {
  test.use({ hasTouch: width === 375 });
  test(`간결한 날씨 상세·출처 팝업·프로젝트 톤 ${width}px`, async ({ page }, testInfo) => {
  test.setTimeout(90_000);
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  await page.setViewportSize({ width, height: width === 375 ? 812 : 900 });
  const stamp = new Date(Date.now() - 3 * 60 * 60 * 1000).toISOString();
  const location = { location_id: "compact-map-fixture", name: "날씨 상세 시험 위치", latitude: 36.2, longitude: 127.8, nx: null, ny: null, region_code: null, enabled: true, metadata: {} };
  const sourceKey = "fixture-source-record-key-with-full-lineage-20261025";
  const value = { value_id: "temperature", location_id: location.location_id, provider: "python-kma-api", dataset_key: "nowcast", weather_domain: "weather", forecast_style: "nowcast", metric_key: "T1H", metric_name: "기온", value_number: 20, value_text: null, unit: "°C", target_at: stamp, collected_at: stamp, source_record_key: sourceKey };
  // 같은 원본 응답에서 파생한 여러 metric과 원본 키 미제공을 구분한다.
  const readings = [value, ...Array.from({ length: 31 }, (_, index) => ({ ...value, value_id: `extra-${index}`, metric_key: `fixture-${index}`, metric_name: `추가 시험값 ${index}`, source_record_key: index < 2 ? sourceKey : index === 2 ? "" : `${sourceKey}-${index}` }))];
  await page.route("**/api/weather/**", (route) => {
    const pathname = new URL(route.request().url()).pathname;
    const data = pathname.endsWith("/providers") ? [{ provider: "python-kma-api", label: "기상청", datasets: [{ key: "nowcast", label: "초단기실황" }] }]
      : pathname.endsWith("/markers") ? [{ location_id: location.location_id, latest: [value], forecast: [], alerts: [{ ...value, value_id: "alert", value_text: "호우주의보", metric_name: "기상특보", severity: "주의" }] }]
      : pathname.endsWith("/latest") ? readings
      : pathname.endsWith("/locations") ? [location] : [];
    return route.fulfill({ json: { data, meta: {} } });
  });
  await page.goto("/login?next=/weather");
  await page.locator('input[name="username"]').fill("admin");
  await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD!);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  await expect(page).toHaveURL(/\/weather$/, { timeout: 30_000 });
  // AdminShell help는 공용 HelpTip(`도움말: {title}`)을 쓴다: 24px 가시 버튼 + before:-inset-2 히트 영역.
  const pageInfo = page.getByRole("button", { name: "도움말: 날씨 지도", exact: true });
  await expect(pageInfo).toBeVisible();
  expect(await page.evaluate(() => matchMedia("(pointer: coarse)").matches)).toBe(width === 375);
  await expect(pageInfo).toHaveCSS("width", "24px");
  await expect(pageInfo.locator("svg")).toHaveAttribute("width", "24");
  // 공용 AdminShell(@kor-travel/ui 0.2.5) 상단 바: 한 줄(약 48px)에 "날씨 - 날씨 지도"와 작은 설명만 둔다.
  const topBar = page.locator('[data-slot="admin-shell-header"]');
  await expect(topBar).toHaveCSS("border-top-width", "0px");
  await expect(topBar.getByRole("heading", { level: 1 })).toHaveText("날씨 - 날씨 지도");
  await expect(topBar.locator('[data-slot="admin-shell-description"]')).toHaveText("활성 위치 카탈로그 1곳");
  expect((await topBar.boundingBox())!.height).toBeLessThanOrEqual(56);
  await pageInfo.focus();
  await page.keyboard.press("Enter");
  // Radix PopoverContent(role=dialog)는 접근성 이름이 없으므로 본문으로 찾는다.
  await expect(page.getByRole("dialog").filter({ hasText: "종류와 데이터 출처" })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(pageInfo).toBeFocused();

  await page.getByRole("tab", { name: "목록", exact: true }).click();
  await page.locator(".location-list").getByRole("button", { name: /날씨 상세 시험 위치/ }).click();
  const detail = page.locator(".weather-inspector");
  await expect(detail).toBeVisible();
  const narrow = width === 375;
  if (narrow) await detail.getByRole("button", { name: "상세 크게 보기", exact: true }).click();
  const refresh = detail.getByRole("button", { name: narrow ? "새로고침" : "날씨 새로고침", exact: true });
  const collected = detail.locator(narrow ? ".weather-sheet-time" : ".inspector-freshness");
  await expect(detail.getByRole("region", { name: "현재 날씨", exact: true }).getByText("20°", { exact: true })).toBeVisible();
  await expect(detail.getByText(narrow ? "오래된 자료 ·" : "오래됨", { exact: true })).toBeVisible();
  await expect(collected).toContainText("수집");
  await expect(detail.getByText("기상특보", { exact: true })).toBeVisible();
  await expect(detail.getByText("호우주의보 · 주의", { exact: true })).toBeVisible();
  await expect(detail.locator(".weather-source-details summary")).toHaveText("측정 자료 32개 · 출처 보기");
  await expect(detail.locator(narrow ? ".kt-detail-sheet-header" : ".inspector-heading")).not.toContainText(location.location_id);
  await expect(page.getByText(sourceKey, { exact: true })).toHaveCount(0);

  for (const theme of ["light", "dark"]) {
    await page.evaluate((dark) => document.documentElement.classList.toggle("dark", dark), theme === "dark");
    const info = detail.getByRole("button", { name: "도움말: 위치·데이터 출처", exact: true });
    await info.focus();
    await page.keyboard.press("Enter");
    const popup = page.getByRole("dialog").filter({ has: page.locator("dl.info-metadata") });
    await expect(popup).toBeVisible();
    await expect(popup).toContainText(location.location_id);
    await expect(popup).toContainText("36.2000, 127.8000");
    await expect(popup).toContainText("기상청 · 초단기실황");
    await popup.getByText("측정값별 원본 키", { exact: true }).click();
    const lineageRows = popup.locator("details .info-metadata > div");
    await expect(lineageRows).toHaveCount(32);
    for (const [index, metric] of ["기온", "추가 시험값 0", "추가 시험값 1"].entries()) {
      await expect(lineageRows.nth(index).locator("dt")).toHaveText(metric);
      await expect(lineageRows.nth(index).locator("dd")).toHaveText(sourceKey);
    }
    await expect(lineageRows.nth(3).locator("dd")).toHaveText("원본 키 없음");
    await expect(popup.getByText(sourceKey, { exact: true })).toHaveCount(3);
    await expect(popup.getByText(sourceKey, { exact: true }).first()).toBeVisible();
    const popupBox = await popup.boundingBox();
    expect(popupBox!.x).toBeGreaterThanOrEqual(0);
    expect(popupBox!.x + popupBox!.width).toBeLessThanOrEqual(width);
    const tone = await page.evaluate(() => {
      const probe = document.createElement("span");
      document.body.append(probe);
      const color = (variable: string) => { probe.style.color = `var(${variable})`; return getComputedStyle(probe).color; };
      const names = ["surface-card", "surface-subtle", "text-primary", "text-secondary", "brand", "brand-tint", "focus", "warning", "destructive"];
      const local = ["card", "surface-subtle", "text-primary", "text-secondary", "brand", "brand-tint", "focus", "warning", "destructive"];
      const colors = names.map((name, index) => [color(`--kt-${name}`), color(`--${local[index]}`)]);
      const matches = names.map((name, index) => color(`--kt-${name}`) === color(`--${local[index]}`));
      const popupEl = document.querySelector<HTMLElement>('[role="dialog"]:not([data-slot="detail-sheet"])')!;
      const popupBackground = getComputedStyle(popupEl).backgroundColor;
      const expectedPopup = color("--popover");
      const popupOverflow = getComputedStyle(popupEl).overflowY;
      probe.remove();
      return { colors, matches, popupBackground, expectedPopup, popupOverflow };
    });
    expect(tone.matches.every(Boolean), JSON.stringify(tone)).toBe(true);
    expect(tone.popupBackground).toBe(tone.expectedPopup);
    expect(tone.popupOverflow).toBe("auto");
    const scrollBefore = await page.evaluate(() => window.scrollY);
    expect(await popup.evaluate((element) => element.scrollHeight > element.clientHeight)).toBe(true);
    await popup.evaluate((element) => { element.scrollTop = element.scrollHeight; });
    expect(await page.evaluate(() => window.scrollY)).toBe(scrollBefore);
    await popup.evaluate((element) => { element.scrollTop = 0; });
    await testInfo.attach(`지도와 상세 치수 ${width}px ${theme}`, { body: JSON.stringify({ stage: await page.locator(".kt-map-stage:visible").boundingBox(), detail: await detail.boundingBox(), popup: popupBox, tone }), contentType: "application/json" });
    await page.screenshot({ path: `test-results/weather-compact-${testInfo.project.name}-${width}-${theme}-info.png`, fullPage: true });
    await page.keyboard.press("Escape");
    await expect(popup).toHaveCount(0);
    await expect(detail).toBeVisible();
    await expect(info).toBeFocused();
    await page.screenshot({ path: `test-results/weather-compact-${testInfo.project.name}-${width}-${theme}.png`, fullPage: true });
  }
  await page.route("**/api/weather/**/latest?**", (route) => route.fulfill({ json: { data: [], meta: {} } }));
  await refresh.click();
  await expect(detail.getByText("아직 수집된 최신 값이 없습니다.", { exact: true })).toBeVisible();
  if (narrow) await expect(collected).toHaveCount(0);
  else await expect(collected).toContainText("수집 시각 없음");
  await page.unroute("**/api/weather/**/latest?**");
  await page.route("**/api/weather/**/latest?**", (route) => route.fulfill({ status: 503, json: { detail: "시험 자료 조회 실패" } }));
  await refresh.click();
  await expect(detail.getByText("시험 자료 조회 실패", { exact: true })).toBeVisible();
  await detail.focus();
  // 펼친 시트는 한 번에 접고 다음에 닫는다.
  if (narrow) await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  await expect(detail).toHaveCount(0);
  if (width === 375) await expect(page.getByRole("button", { name: /^지도 필터/ })).toBeFocused();
  else await expect(page.getByRole("searchbox", { name: "위치 검색" })).toBeFocused();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  });
});
