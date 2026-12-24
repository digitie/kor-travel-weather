// SPDX-License-Identifier: GPL-3.0-or-later
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, test, vi } from "vitest";

import PasswordPage from "@/app/password/page";
import { AdminShell } from "./admin-shell";
import { LoginForm } from "./login-form";

vi.mock("next/navigation", () => ({ usePathname: () => "/", useRouter: () => ({}) }));

test.each([
  ["로그인", <LoginForm key="login" nextPath="/" />],
  ["첫 비밀번호", <PasswordPage key="password" />],
  ["메뉴", <AdminShell key="shell" title="홈"><p>본문</p></AdminShell>],
])("%s 화면은 날씨의 색과 이름을 쓴다", (_, screen) => {
  const html = renderToStaticMarkup(<QueryClientProvider client={new QueryClient()}>{screen}</QueryClientProvider>);
  const services = [...html.matchAll(/data-kt-service="([^"]*)"/g)].map((match) => match[1]);
  expect(new Set(services)).toEqual(new Set(["weather"]));
  expect(html).toContain(">날씨<");
});
