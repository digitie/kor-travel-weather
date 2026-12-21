// SPDX-License-Identifier: GPL-3.0-or-later
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/settings" }));

import { ConfirmDialogProvider } from "@/components/confirm-dialog";
import type { AdminIdentity, AdminSettings, AuthEventRecord } from "@/lib/api";

import { AdminSettingsView } from "./admin-settings";

const settings: AdminSettings = {
  writable: true,
  provider_keys: {
    kma: {
      configured: true, hint: "***1234", label: "기상청", source: "db",
      env_var: "KOR_TRAVEL_WEATHER_KMA_API_KEY", updated_at: "2026-12-17T01:00:00Z", updated_by: "ops-user",
    },
    kakao: {
      configured: true, hint: "***5678", label: "카카오 로컬 REST API", source: "env",
      env_var: "KOR_TRAVEL_WEATHER_KAKAO_REST_API_KEY", updated_at: null, updated_by: null,
    },
  },
};
const events: AuthEventRecord[] = [
  { id: 3, at: "2026-12-17T01:00:00Z", type: "login", outcome: "failure", username: "admin", reason: "bad_password", client: "127.0.0.1" },
];

function render(identity: AdminIdentity, data: AdminSettings = settings, source = identity, view?: "audit" | "credentials") {
  const client = new QueryClient();
  client.setQueryData(["weather-ops", "capabilities"], { data: { capabilities: [], topics: [], actions: [] } });
  client.setQueryData(["weather-admin", "me"], identity);
  const sessionKey = JSON.stringify([source.actor, "ok", source.roles, 0]);
  client.setQueryData(["weather-admin", "settings", sessionKey], data);
  client.setQueryData(["weather-admin", "auth-events", sessionKey], { sessionKey, rows: events });
  return renderToStaticMarkup(
    <QueryClientProvider client={client}>
      <ConfirmDialogProvider><AdminSettingsView view={view} /></ConfirmDialogProvider>
    </QueryClientProvider>,
  );
}

const admin: AdminIdentity = { actor: "ops-user", roles: ["viewer", "operator", "admin"] };
const operator: AdminIdentity = { actor: "ops-user", roles: ["viewer", "operator"] };

describe("관리자 설정 화면", () => {
  it("관리자는 키 쓰기·저장 키 삭제·로그인 기록을 본다", () => {
    const html = render(admin);
    expect(html).toContain("관리자 비밀번호");
    expect(html.match(/data-section="[^"]+"/g)).toEqual([
      'data-section="providers"', 'data-section="credentials"', 'data-section="audit"',
    ]);
    expect(html.match(/data-slot="secret-status-badge"/g)).toHaveLength(2);
    expect(html).toContain('data-slot="secret-settings-form"');
    expect(html).not.toContain('data-readonly="true"');
    expect(html.match(/data-slot="secret-field"/g)?.length).toBeGreaterThanOrEqual(2);
    expect(html).toContain("····1234");
    expect(html).toContain('id="provider-key-kma"');
    // 환경 변수 키는 지울 수 없고 관리 화면에서 저장한 키만 삭제 버튼이 있다.
    expect(html.match(/저장한 키 삭제<\/button>|aria-label="[^"]* 저장한 키 삭제"/g)).toHaveLength(1);
    expect(html).toContain('aria-label="기상청 저장한 키 삭제"');
    expect(html).toContain('data-slot="auth-event-table"');
    expect(html).toContain('data-slot="auth-event-row"');
    expect(html).toContain("bad_password");
    // rail 하단 계정·권한과 브랜드 rail.
    expect(html).toContain('data-slot="admin-identity"');
    expect(html).toContain("관리자");
  });

  it("운영자는 키 상태만 읽고 로그인 기록을 보지 않는다", () => {
    const html = render(operator);
    expect(html).not.toContain("관리자 비밀번호");
    expect(html).toContain('data-readonly="true"');
    expect(html).toContain("관리자만 변경할 수 있습니다.");
    expect(html).not.toContain("저장한 키 삭제");
    expect(html.match(/data-section="[^"]+"/g)).toEqual(['data-section="providers"']);
    expect(html).not.toContain('data-slot="auth-event-table"');
    expect(html).not.toContain('type="password"');
  });

  it("암호화 키가 없으면 관리자도 읽기 전용이다", () => {
    const html = render(admin, { ...settings, writable: false });
    expect(html).toContain('data-readonly="true"');
    expect(html).toContain("환경 변수로만 관리합니다");
    expect(html).not.toContain("저장한 키 삭제");
    expect(html).toContain('data-slot="auth-event-table"');
  });
});

it("계정이나 권한이 바뀌면 이전 캐시의 로그인 기록과 설정을 표시하지 않는다", () => {
  for (const identity of [{ ...admin, actor: "other" }, operator]) {
    const html = render(identity, settings, admin);
    expect(html).not.toContain("bad_password");
    expect(html).not.toContain("····1234");
  }
});

it("감사 전용 화면은 조회 권한이 없으면 안내만 보이고 키 전용 화면은 기록을 마운트하지 않는다", () => {
  const denied = render(operator, settings, admin, "audit");
  expect(denied).toContain("로그인 기록은 관리자만 볼 수 있습니다.");
  expect(denied).not.toContain("bad_password");
  expect(denied).not.toContain('data-slot="secret-settings-form"');
  const credentials = render(admin, settings, admin, "credentials");
  expect(credentials).toContain("관리자 비밀번호");
  expect(credentials).not.toContain('data-slot="auth-event-row"');
});
