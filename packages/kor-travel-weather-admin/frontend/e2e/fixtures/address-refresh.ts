import { expect, type Page } from "@playwright/test";

const base = process.env.E2E_BASE_URL ?? "http://localhost:24105";

async function login(page: Page) {
  await page.goto("/login?next=/admin/ops/dagster");
  await page.locator('input[name="username"]').fill(process.env.E2E_UI_USER ?? "admin");
  await page.locator('input[name="password"]').fill(process.env.E2E_UI_PASSWORD ?? "");
  await page.getByRole("button", { name: "로그인", exact: true }).click();
  await page.waitForURL("**/admin/ops/dagster");
  await expect(page.getByRole("heading", { name: "주소 갱신", exact: true })).toBeVisible();
}

export const addressRefresh = { base, login };
