// SPDX-License-Identifier: GPL-3.0-or-later
import { describe, expect, it, vi } from "vitest";

import { hasAdminRole, parseAdminIdentity } from "@kor-travel/ui/admin-identity";

import { getAdminIdentity, updateAdminSettings } from "./api";
import { identityActor, identityRoles, topAdminRole } from "./admin-identity";
import { providerKeyErrorMessage, providerKeyReadOnlyReason, toAuthEventRows } from "./admin-settings";
import type { AdminSettings } from "./api";

const settings: AdminSettings = { writable: true, provider_keys: [] };

describe("설정 API → 공용 설정 구역 어댑터", () => {
  it("관리자가 아니거나 암호화 키가 없으면 읽기 전용이다", () => {
    expect(providerKeyReadOnlyReason(settings, true)).toBeNull();
    expect(providerKeyReadOnlyReason(settings, false)).toBe("관리자만 변경할 수 있습니다.");
    expect(providerKeyReadOnlyReason({ ...settings, writable: false }, true)).toContain("새 값을 저장할 수 없습니다");
  });

  it("아는 오류 코드만 문구로 바꾸고 서버 원문은 넘기지 않는다", async () => {
    const fetcher = vi.fn();
    vi.stubGlobal("fetch", fetcher);
    try {
      const failure = async (body: object, status: number) => {
        fetcher.mockResolvedValueOnce(Response.json(body, { status }));
        return updateAdminSettings({ provider_keys: { kma: "x" } }).catch((error: unknown) => error);
      };
      expect(providerKeyErrorMessage(await failure({ detail: "원문", code: "INVALID_PROVIDER_KEY" }, 422)))
        .toContain("아무것도 바꾸지 않았습니다");
      expect(providerKeyErrorMessage(await failure({ detail: "원문", code: "SECRET_KEY_MISSING" }, 503)))
        .toContain("암호화 키가 없어");
      expect(providerKeyErrorMessage(await failure({ detail: "원문", code: "OTHER" }, 500))).toBeNull();
      expect(providerKeyErrorMessage(await failure({ detail: "원문" }, 500))).toBeNull();
      expect(providerKeyErrorMessage(new Error("원문"))).toBeNull();
      expect(providerKeyErrorMessage(await failure({ detail: "원문", code: "OTHER", request_id: "req-1" }, 500)))
        .toBe("키를 바꾸지 못했습니다. 다시 시도해 주세요. (요청 번호 req-1)");
      expect(providerKeyErrorMessage(await failure({ detail: "원문", code: "PROVIDER_KEYS_BUSY", request_id: "req-2" }, 409)))
        .toBe("다른 요청이 키를 바꾸는 중입니다. 잠시 후 다시 시도하세요. (요청 번호 req-2)");
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("로그인 기록 id를 문자열로 바꾸고 빈 값은 null로 둔다", () => {
    expect(toAuthEventRows([{ id: 7, at: "2026-12-17T01:00:00Z", type: "login", outcome: "failure", reason: "bad_password" }]))
      .toEqual([{ id: "7", at: "2026-12-17T01:00:00Z", type: "login", outcome: "failure", username: null, reason: "bad_password", client: null }]);
    expect(toAuthEventRows(undefined)).toEqual([]);
  });
});

describe("rail 계정 표시 역할", () => {
  it("펼친 역할 중 가장 높은 기준 역할 하나만 표시한다", () => {
    expect(topAdminRole(["viewer", "operator"])).toBe("operator");
    expect(topAdminRole([])).toBeNull();
    expect(identityRoles(parseAdminIdentity({ actor: "ops", roles: ["viewer", "operator", "admin"] })))
      .toEqual([{ key: "admin", label: "관리자" }]);
    expect(identityRoles({ roles: [], status: "pending", issues: [], dropped: 0 })).toEqual([]);
  });

  it("모양이 틀린 /me 응답은 최소 권한이고 모르는 역할은 버린다(AC-17)", () => {
    const missing = parseAdminIdentity({ actor: "ops" });
    expect(missing.status).toBe("malformed");
    expect(identityRoles(missing)).toEqual([]);
    expect(hasAdminRole(missing, "viewer")).toBe(false);
    expect(parseAdminIdentity([]).status).toBe("malformed");
    const partial = parseAdminIdentity({ actor: "ops", roles: ["viewer", "root"] });
    expect(partial.status).toBe("partial");
    expect(partial.roles).toEqual(["viewer"]);
    expect(identityActor({ actor: "ops" })).toBe("ops");
    expect(identityActor({ actor: 3 })).toBeNull();
    expect(identityActor(null)).toBeNull();
  });

  it("역할 판정 전이나 응답 본문을 그대로 넘기면 권한이 없다", () => {
    expect(hasAdminRole(undefined, "viewer")).toBe(false);
    expect(hasAdminRole(parseAdminIdentity({ actor: "ops", roles: ["viewer"] }), "admin")).toBe(false);
    expect(hasAdminRole(parseAdminIdentity({ actor: "ops", roles: ["admin"] }), "operator")).toBe(true);
    // 파서가 만들지 않은 객체(응답 본문)는 권한 없음이다.
    expect(hasAdminRole({ roles: ["viewer", "operator", "admin"] }, "admin")).toBe(false);
  });
});

it("identity의 2xx 형식 오류만 공용 파서로 넘기고 HTTP 오류와 구분한다", async () => {
  const fetcher = vi.fn();
  vi.stubGlobal("fetch", fetcher);
  try {
    for (const text of ["null", "{}", "<html>", "1"]) {
      fetcher.mockResolvedValueOnce(new Response(text));
      expect(parseAdminIdentity(await getAdminIdentity()).status).toBe("malformed");
    }
    fetcher.mockResolvedValueOnce(Response.json({ data: { roles: ["admin"] } }));
    expect(hasAdminRole(parseAdminIdentity(await getAdminIdentity()), "admin")).toBe(true);
    fetcher.mockResolvedValueOnce(new Response("", { status: 403 }));
    await expect(getAdminIdentity()).rejects.toThrow();
  } finally {
    vi.unstubAllGlobals();
  }
});
