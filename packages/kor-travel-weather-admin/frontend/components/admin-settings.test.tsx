// SPDX-License-Identifier: GPL-3.0-or-later
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";

vi.mock("next/navigation", () => ({ usePathname: () => "/settings" }));

import { ConfirmDialogProvider } from "@/components/confirm-dialog";
import type { AdminIdentity, AdminSettings, AuditEventRecord, AuthEventRecord } from "@/lib/api";

import { AdminSettingsView } from "./admin-settings";

const settings: AdminSettings = {
  writable: true,
  provider_keys: [
    {
      key: "kma", label: "기상청", env_var: "KOR_TRAVEL_WEATHER_KMA_API_KEY", env_visible: true, source: "db",
      status: { configured: true, hint: "1234", error: null }, updated_at: "2026-12-17T01:00:00Z", updated_by: "ops-user",
    },
    {
      key: "kakao", label: "카카오 로컬 REST API", env_var: "KOR_TRAVEL_WEATHER_KAKAO_REST_API_KEY", env_visible: true, source: "env",
      status: { configured: true, hint: "5678", error: null }, updated_at: null, updated_by: null,
    },
  ],
};
const events: AuthEventRecord[] = [
  { id: 3, at: "2026-12-17T01:00:00Z", type: "login", outcome: "failure", username: "admin", reason: "bad_password", client: "127.0.0.1" },
];
const actions: AuditEventRecord[] = [
  { id: 2, at: "2026-12-17T02:00:00Z", actor: "second", action: "location.disable", target: "seoul-1" },
  { id: 1, at: "2026-12-17T01:00:00Z", actor: "ops-user", action: "new.action", target: "kma" },
];

function render(identity: AdminIdentity, data: AdminSettings = settings, source = identity, view?: "audit" | "credentials") {
  const client = new QueryClient();
  client.setQueryData(["weather-ops", "capabilities"], { data: { capabilities: [], topics: [], actions: [] } });
  client.setQueryData(["weather-admin", "me"], identity);
  const sessionKey = JSON.stringify([source.actor, "ok", source.roles, 0]);
  client.setQueryData(["weather-admin", "settings", sessionKey, "provider-keys"], data);
  client.setQueryData(["weather-admin", "settings", sessionKey, "auth-events"], { sessionKey, rows: events });
  client.setQueryData(["weather-admin", "settings", sessionKey, "audit-events"], actions);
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
    expect(html).toContain("내 비밀번호");
    expect(html.match(/data-section="[^"]+"/g)).toEqual([
      'data-section="providers"', 'data-section="credentials"', 'data-section="audit"',
    ]);
    expect(html.match(/data-slot="secret-status-badge"/g)).toHaveLength(2);
    expect(html).toContain('data-slot="secret-settings-form"');
    expect(html).not.toContain('data-readonly="true"');
    expect(html.match(/data-slot="secret-field"/g)?.length).toBeGreaterThanOrEqual(2);
    expect(html).toContain("····1234");
    // 데이터셋 화면이 이 anchor로 온다.
    expect(html).toContain('id="provider-keys"');
    expect(html).toContain("환경 변수 KOR_TRAVEL_WEATHER_KMA_API_KEY");
    // 환경 변수 키는 지울 수 없고 관리 화면에서 저장한 키만 지우기 버튼이 있다.
    expect(html.match(/data-slot="secret-field-clear"/g)).toHaveLength(1);
    expect(html).toContain('aria-label="기상청 저장한 값 지우기"');
    expect(html).toContain('data-slot="auth-event-table"');
    expect(html).toContain('data-slot="auth-event-row"');
    expect(html).toContain("bad_password");
    // 누가 무엇을 바꿨는지. 모르는 작업은 이름을 그대로 보인다.
    expect(html).toMatch(/second.*위치 사용 중지.*seoul-1.*ops-user.*new\.action/s);
    // rail 하단 계정·권한과 브랜드 rail.
    expect(html).toContain('data-slot="admin-identity"');
    expect(html).toContain("관리자");
  });

  it("운영자는 키 상태를 읽고 자기 비밀번호를 바꾸며 기록은 보지 않는다", () => {
    const html = render(operator);
    expect(html).toContain("내 비밀번호");
    expect(html).not.toContain("위치 사용 중지");
    expect(html).toContain('data-readonly="true"');
    expect(html).toContain("관리자만 변경할 수 있습니다.");
    expect(html).not.toContain("저장한 값 지우기");
    expect(html.match(/data-section="[^"]+"/g)).toEqual(['data-section="providers"', 'data-section="credentials"']);
    expect(html).not.toContain('data-slot="auth-event-table"');
  });

  it("암호화 키가 없으면 새 값은 저장할 수 없지만 저장한 값은 지울 수 있다", () => {
    const html = render(admin, { ...settings, writable: false });
    expect(html).toContain('data-readonly="true"');
    expect(html).toContain("새 값을 저장할 수 없습니다");
    expect(html).not.toContain('name="kma"');
    expect(html).toContain('aria-label="기상청 저장한 값 지우기"');
    expect(html).toContain('data-slot="auth-event-table"');
  });

  it("풀 수 없는 값은 이유를 보이고 입력 대신 지우기를 연다", () => {
    const broken = { ...settings.provider_keys[0], status: { configured: true, hint: null, error: "SECRET_DECRYPT_FAILED" as const } };
    const html = render(admin, { ...settings, provider_keys: [broken] });
    expect(html).toContain('data-state="error"');
    expect(html).toContain('aria-label="기상청 저장한 값 지우기"');
  });
});

it("계정이나 권한이 바뀌면 이전 캐시의 로그인 기록과 설정을 표시하지 않는다", () => {
  for (const identity of [{ ...admin, actor: "other" }, operator]) {
    const html = render(identity, settings, admin);
    expect(html).not.toContain("bad_password");
    expect(html).not.toContain("····1234");
  }
});

it("관리자도 외부 키는 비밀번호·키 화면에서만 보고 감사 화면에서는 기록만 본다", () => {
  expect(render(admin)).not.toContain('data-slot="external-keys"');
  const audit = render(admin, settings, admin, "audit");
  expect(audit).toContain('data-slot="auth-event-row"');
  expect(audit).not.toContain('data-slot="external-keys"');
  expect(audit).not.toContain('data-slot="secret-settings-form"');
  expect(audit).not.toContain("내 비밀번호");
});
it("감사 전용 화면은 조회 권한이 없으면 안내만 보이고 키 전용 화면은 기록을 마운트하지 않는다", () => {
  const denied = render(operator, settings, admin, "audit");
  expect(denied).toContain("로그인과 작업 기록은 관리자만 볼 수 있습니다.");
  expect(denied).not.toContain("bad_password");
  expect(denied).not.toContain('data-slot="secret-settings-form"');
  const credentials = render(admin, settings, admin, "credentials");
  // 관리자는 계정 구역에서 자기 비밀번호를 바꾼다. 같은 구역을 두 번 그리지 않는다.
  expect(credentials).toContain('data-slot="admin-accounts"');
  expect(credentials).not.toContain("내 비밀번호");
  expect(credentials).toContain('data-slot="external-keys"');
  const own = render(operator, settings, operator, "credentials");
  expect(own).not.toContain('data-slot="admin-accounts"');
  expect(own).toContain("내 비밀번호");
  expect(own).not.toContain('data-slot="external-keys"');
  expect(credentials).not.toContain('data-slot="auth-event-row"');
});
