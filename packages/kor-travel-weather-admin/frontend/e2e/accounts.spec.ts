// SPDX-License-Identifier: GPL-3.0-or-later
import { randomBytes } from "node:crypto";
import { expect, test, type Page } from "@playwright/test";

const roles = { admin: ["viewer", "operator", "admin"], operator: ["viewer", "operator"] };

/** 화면이 읽는 API. 로그인과 계정은 실제 서버의 것을 쓴다. */
async function mock(page: Page, actor: string, role: keyof typeof roles, records: object[] = []) {
  await page.route("**/api/weather/**", (route) => route.fulfill({ json: { data: [], meta: {} } }));
  await page.route("**/api/weather/v1/admin/me", (route) => route.fulfill({ json: { data: { actor, roles: roles[role] }, meta: {} } }));
  await page.route("**/api/weather/v1/admin/settings", (route) => route.fulfill({ json: { data: { writable: true, provider_keys: [] }, meta: {} } }));
  await page.route("**/api/weather/v1/admin/audit-events?*", (route) => route.fulfill({ json: { data: records, meta: {} } }));
}

async function login(page: Page, username: string, password: string, next: string) {
  await page.goto(`/login?next=${next}`);
  await page.locator('input[name="username"]').fill(username);
  await page.locator('input[name="password"]').fill(password);
  await page.getByRole("button", { name: "로그인", exact: true }).click();
}

const shoot = (page: Page, name: string) => page.screenshot({
  animations: "disabled", path: `test-results/accounts-${page.viewportSize()!.width}-${name}.png`,
});

for (const [width, height] of [[1440, 1000], [390, 844]] as const) {
  test(`계정을 더하고 임시 비밀번호로 로그인해 새 비밀번호를 정한다 ${width}px`, async ({ page, browser, baseURL }) => {
    test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
    const password = process.env.E2E_UI_PASSWORD!;
    const username = `reviewer-${width}`;
    await page.setViewportSize({ width, height });
    await mock(page, "admin", "admin", [
      { id: 2, at: "2026-12-24T01:00:00Z", actor: username, action: "location.disable", target: "seoul-1" },
      { id: 1, at: "2026-12-24T00:00:00Z", actor: "admin", action: "provider_key.set", target: "python-kma-api" },
    ]);
    await login(page, "admin", password, "/settings/credentials");
    const accounts = page.locator("[data-slot=admin-accounts]");
    await expect(accounts.getByRole("list", { name: "관리자 계정 목록" })).toContainText("admin");
    await expect(page.getByRole("heading", { name: "내 비밀번호" })).toHaveCount(1);
    await shoot(page, "1-list");

    await accounts.getByRole("button", { name: "계정 추가" }).click();
    const create = page.getByRole("dialog", { name: "계정 추가" });
    await create.getByLabel("아이디").fill(username);
    await expect(create.getByRole("checkbox", { name: "운영자" })).toBeChecked();
    await expect(create).toContainText("조회, 위치 추가와 수정, 수집과 작업 실행");
    await shoot(page, "2-create");
    await create.getByLabel("내 비밀번호").fill(password);
    await create.getByRole("button", { name: "계정 추가" }).click();
    const issued = page.getByRole("dialog", { name: `${username}의 임시 비밀번호` });
    const temporary = await issued.getByLabel("임시 비밀번호", { exact: true }).inputValue();
    // 다른 창에 다녀와 권한을 다시 읽어도 임시 비밀번호가 남아 있어야 한다.
    await page.evaluate(() => window.dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true })));
    await expect(issued.getByLabel("임시 비밀번호", { exact: true })).toHaveValue(temporary);
    await issued.getByRole("button", { name: "전달했습니다" }).click();
    await expect(accounts).toContainText("비밀번호 변경 대기");
    await shoot(page, "3-added");
    expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)).toBeLessThanOrEqual(0);

    const other = await browser.newContext({ viewport: { width, height }, baseURL, extraHTTPHeaders: { "x-forwarded-for": "127.0.0.2" } });
    try {
      const second = await other.newPage();
      await mock(second, username, "operator");
      const next = randomBytes(12).toString("hex");
      await login(second, username, temporary, "/locations");
      await expect(second.getByRole("heading", { name: "새 비밀번호를 정하세요" })).toBeVisible();
      // 로그인, 메뉴와 같은 이름과 색으로 이어진다.
      await expect(second.locator("[data-slot=admin-login-rail]")).toHaveAttribute("data-kt-service", "weather");
      await expect(second.locator("[data-slot=admin-login-rail]")).toHaveText("날씨");
      await shoot(second, "4-first-password");
      await second.goto("/locations");
      await expect(second).toHaveURL(/\/password$/);
      await second.getByLabel("임시 비밀번호", { exact: true }).fill(temporary);
      await second.getByLabel("새 비밀번호", { exact: true }).fill(next);
      await second.getByLabel("새 비밀번호 확인", { exact: true }).fill(next);
      await second.locator("[data-slot=admin-first-password] button[type=submit]").click();
      await expect.poll(() => new URL(second.url()).pathname).toBe("/");

      await second.goto("/settings/credentials");
      await expect(second.getByRole("heading", { name: "내 비밀번호" })).toBeVisible();
      await expect(second.locator("[data-slot=admin-accounts]")).toHaveCount(0);
      await shoot(second, "5-operator");
      await second.goto("/settings/audit");
      await expect(second.getByText("로그인과 작업 기록은 관리자만 볼 수 있습니다.")).toBeVisible();

      await accounts.getByRole("button", { name: `${username} 관리` }).click();
      await page.getByRole("dialog", { name: username }).getByRole("button", { name: "사용 중지" }).click();
      const confirm = page.getByRole("dialog", { name: `${username} 계정을 사용 중지할까요?` });
      await shoot(page, "6-disable");
      await confirm.getByLabel("내 비밀번호").fill(password);
      await confirm.getByRole("button", { name: "사용 중지" }).click();
      await expect(confirm).toHaveCount(0);
      await second.goto("/locations");
      await expect(second).toHaveURL(/\/login/);

      await page.goto("/settings/audit");
      const records = page.getByRole("list", { name: "작업 기록" }).getByRole("listitem");
      await expect(records).toHaveText([new RegExp(`${username}\\s*위치 사용 중지\\s*seoul-1`), /admin\s*키 저장\s*python-kma-api/]);
      await shoot(page, "7-records");
      expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)).toBeLessThanOrEqual(0);
    } finally {
      await other.close();
    }
  });
}

test("관리자가 서버와 브라우저 키를 발급하고 사용량을 확인한 뒤 폐기한다", async ({ page }) => {
  test.skip(!process.env.E2E_UI_PASSWORD, "전용 로컬 UI 암호 필요");
  await mock(page, "admin", "admin");
  const rows: Record<string, unknown>[] = [];
  const writes: string[] = [];
  await page.route("**/api/weather/v1/admin/public-api-keys**", async (route) => {
    const request = route.request();
    const method = request.method();
    const path = new URL(request.url()).pathname;
    const send = (data: unknown) => route.fulfill({ json: { data, meta: {} } });
    if (method === "GET") return send(path.endsWith("/usage") ? [] : rows);
    writes.push(method);
    if (method === "POST") {
      const input = request.postDataJSON();
      expect(input.scopes).toEqual(["public:read"]);
      expect(input.sites).toEqual(rows.length ? ["https://map.example"] : []);
      const item = {
        ...input, id: String(rows.length + 1), status: "active", key_hint: "demo",
        created_at: new Date().toISOString(), created_by: "admin", last_used_at: null,
        revoked_at: null, revoked_by: null, today_requests: 0, today_limited: 0,
      };
      rows.push(item);
      return send({ item, api_key: "fixture-only-once" });
    }
    const item = rows.find((row) => path.endsWith(`/${row.id}`))!;
    Object.assign(item, method === "DELETE" ? { status: "revoked" } : request.postDataJSON());
    return send(item);
  });
  await login(page, "admin", process.env.E2E_UI_PASSWORD!, "/settings/credentials");
  const button = (name: string) => page.getByRole("button", { name, exact: true });
  const modal = page.getByRole("dialog");
  for (const label of ["서버 시험", "지도 시험"]) {
    await button("키 발급").click();
    await modal.getByLabel("이름", { exact: true }).fill(label);
    const issue = modal.getByRole("button", { name: "발급", exact: true });
    if (label === "지도 시험") {
      await modal.getByRole("radio", { name: /브라우저 지도/ }).check();
      await expect(issue).toBeDisabled();
      await modal.getByLabel("쓸 수 있는 사이트").fill("https://map.example");
    } else {
      await expect(modal.getByRole("radio", { name: /서버나 앱/ })).toBeChecked();
    }
    await issue.click();
    await expect(modal.locator("[data-slot=external-key-value]")).toHaveText("fixture-only-once");
    await modal.getByRole("button", { name: "닫기", exact: true }).first().click();
    await expect(page.getByText("fixture-only-once")).toHaveCount(0);
  }
  await button("지도 시험 키 사용량").click();
  await button("목록으로").click();
  await button("지도 시험 키 바꾸기").click();
  await modal.getByLabel("쓸 수 있는 사이트").fill("https://new.example");
  await button("저장").click();
  await expect(modal).not.toBeVisible();
  expect(rows[1].sites).toEqual(["https://new.example"]);
  await button("서버 시험 키 폐기").click();
  await page.getByRole("alertdialog").getByRole("button", { name: "폐기", exact: true }).click();
  await expect(button("서버 시험 키 폐기")).toHaveCount(0);
  expect(writes).toEqual(["POST", "POST", "PATCH", "DELETE"]);
});
