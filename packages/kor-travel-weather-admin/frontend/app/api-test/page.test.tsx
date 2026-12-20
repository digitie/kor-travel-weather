// SPDX-License-Identifier: GPL-3.0-or-later
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it, vi } from "vitest";

import { adminIdentityKey } from "@/lib/admin-identity";
import ApiTestPage from "./page";

vi.mock("next/navigation", () => ({ usePathname: () => "/api-test" }));

function page(actor: string, roles: string[]) {
  const client = new QueryClient();
  client.setQueryData(adminIdentityKey, { actor, roles });
  return renderToStaticMarkup(<QueryClientProvider client={client}><ApiTestPage /></QueryClientProvider>);
}

it("API 요청은 계정이 있을 때만, 데이터베이스 점검은 관리자에게만 표시한다", () => {
  const viewer = page("ops", ["viewer"]);
  expect(viewer).toContain("빠른 요청");
  expect(viewer).not.toContain("날씨 데이터베이스");
  expect(page("ops", ["admin"])).toContain("날씨 데이터베이스");
  expect(page("", ["admin"])).not.toContain("빠른 요청");
});
