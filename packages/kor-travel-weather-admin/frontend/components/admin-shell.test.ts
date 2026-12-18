// SPDX-License-Identifier: GPL-3.0-or-later
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { createElement, type ReactElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/locations" }));

import { AdminShell } from "./admin-shell";

function renderShell(shell: ReactElement, me?: unknown) {
  const client = new QueryClient();
  if (me !== undefined) client.setQueryData(["weather-admin", "me"], me);
  client.setQueryData(["weather-ops", "capabilities"], {
    data: { capabilities: ["overview", "dagster", "calls", "logs"], topics: [], actions: [] },
  });
  return renderToStaticMarkup(createElement(QueryClientProvider, { client }, shell));
}

describe("Weather 공통 AdminShell 연결", () => {
  it("역할 응답 형식이 틀리면 최소 권한으로 표시하고 다시 시도 안내를 둔다(AC-17)", () => {
    const shell = createElement(AdminShell, { title: "설정", children: createElement("p", null, "본문") });
    const broken = renderShell(shell, { actor: "admin" });
    expect(broken).toContain('data-testid="weather-admin-roles-notice"');
    expect(broken).toContain("권한 확인 불가");
    expect(broken).toContain("본문");
    const fine = renderShell(shell, { actor: "admin", roles: ["viewer", "operator", "admin"] });
    expect(fine).not.toContain('data-testid="weather-admin-roles-notice"');
    expect(fine).toContain('data-testid="weather-admin-identity"');
    // 응답 전에는 관리자로 미리 보이지 않는다.
    const pending = renderShell(shell);
    expect(pending).not.toContain('data-testid="weather-admin-identity"');
    expect(pending).not.toContain('data-testid="weather-admin-roles-notice"');
  });

  it("공통 셸의 한 상단 바와 기존 정본 메뉴·본문을 함께 렌더한다", () => {
    const html = renderShell(createElement(AdminShell, {
      title: "위치 카탈로그", description: "활성 2곳 · 승인 위치 조회",
      children: createElement("p", null, "시험 본문"),
    }));
    expect(html.match(/data-slot="admin-shell-header"/g)).toHaveLength(1);
    expect(html.match(/<h1/g)).toHaveLength(1);
    expect(html).toContain('data-slot="admin-shell-menu-button"');
    expect(html).toContain('data-slot="admin-shell-description" title="활성 2곳 · 승인 위치 조회"');
    expect(html).toContain('aria-current="page"');
    for (const href of ["/", "/weather", "/locations", "/datasets", "/admin/ops", "/sync-runs", "/settings", "/api-test"]) {
      expect(html).toContain(`href="${href}"`);
    }
    expect(html).toContain('aria-label="운영 개요"');
    // 공용 표준 순서: 홈 → 날씨 → 수집 파이프라인 → 모니터링 → 수집 도구(앱 확장) → 시스템(설정 → API 점검).
    const order = ["/", "/weather", "/datasets", "/admin/ops", "/admin/ops/logs", "/sync-runs", "/settings", "/api-test"];
    const positions = order.map((href) => html.indexOf('href="' + href + '"'));
    expect(positions).toEqual([...positions].sort((a, b) => a - b));
    expect(html).toContain('aria-label="API 점검"');
    expect(html).toContain('aria-label="설정"');
    expect(html).not.toContain("설정·도구");
    expect(html).toContain(">시스템<");
    expect(html).toContain('id="main-content"');
    expect(html).toContain("시험 본문");
    const brand = html.match(/<a\b[^>]*data-slot="admin-brand-link"[^>]*>/g);
    expect(brand).toHaveLength(1);
    expect(brand?.[0]).toContain('href="/"');
    expect(brand?.[0]).toContain('aria-label="날씨 홈"');
    const logout = html.match(/<button\b[^>]*data-slot="admin-logout-button"[^>]*>/g);
    expect(logout).toHaveLength(1);
    expect(logout?.[0]).toContain('type="button"');
    expect(logout?.[0]).toContain('aria-label="로그아웃"');
  });

  it("브랜드 rail과 rail 하단 계정·권한을 둔다", () => {
    const client = new QueryClient();
    client.setQueryData(["weather-ops", "capabilities"], { data: { capabilities: [], topics: [], actions: [] } });
    client.setQueryData(["weather-admin", "me"], { actor: "ops-user", roles: ["viewer", "operator"] });
    const html = renderToStaticMarkup(createElement(QueryClientProvider, { client },
      createElement(AdminShell, { title: "설정", children: "본문" })));
    expect(html).toContain("--_kt-rail-bg");
    const identity = html.indexOf('data-slot="admin-identity"');
    expect(identity).toBeGreaterThan(-1);
    expect(identity).toBeLessThan(html.indexOf('data-slot="admin-logout-button"'));
    expect(html).toContain("ops-user");
    expect(html).toContain("운영자");
    expect(html).not.toContain("text-text-primary no-underline");
  });

  it("공통 상단 바에 도움말과 페이지 action을 보존한다", () => {
    const html = renderShell(createElement(AdminShell, {
      title: "위치 카탈로그", help: "위치 도움말",
      actions: createElement("button", { type: "button" }, "목록 새로고침"), children: "본문",
    }));
    expect(html).toContain('aria-label="도움말: 위치 카탈로그"');
    expect(html).toContain("목록 새로고침");
    expect(html.match(/data-slot="admin-shell-header"/g)).toHaveLength(1);
  });
});
