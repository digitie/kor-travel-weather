// SPDX-License-Identifier: GPL-3.0-or-later
import { describe, expect, it, vi } from "vitest";

import { hasAdminRole, parseAdminIdentity } from "@kor-travel/ui/admin-identity";

import { getAdminIdentity } from "./api";
import { identityActor, identityRoles, topAdminRole } from "./admin-identity";
import {
  providerKeyAnchor,
  providerKeyEntries,
  providerKeyReadOnlyReason,
  secretFieldSpecs,
  toAuthEventRows,
  toSecretStatus,
} from "./admin-settings";
import type { AdminSettings } from "./api";

const settings: AdminSettings = {
  writable: true,
  provider_keys: {
    kma: {
      configured: true, hint: "***1234", label: "기상청", source: "db",
      env_var: "KOR_TRAVEL_WEATHER_KMA_API_KEY", updated_at: "2026-12-17T01:00:00Z", updated_by: "admin-token",
    },
    vworld: {
      configured: true, hint: "***", label: "VWorld 주소 API", source: "env",
      env_var: "KOR_TRAVEL_WEATHER_VWORLD_API_KEY", updated_at: null, updated_by: null,
    },
    kakao: {
      configured: false, hint: null, label: "카카오 로컬 REST API", source: "none",
      env_var: "KOR_TRAVEL_WEATHER_KAKAO_REST_API_KEY", updated_at: null, updated_by: null,
    },
  },
};

describe("설정 API → 공용 설정 구역 어댑터", () => {
  it("가림 hint를 공용 SecretStatus의 끝 4자로 바꾸고 짧은 키는 hint 없이 둔다", () => {
    expect(toSecretStatus({ configured: true, hint: "***1234" })).toEqual({ configured: true, hint: "1234" });
    expect(toSecretStatus({ configured: true, hint: "***" })).toEqual({ configured: true, hint: null });
    expect(toSecretStatus({ configured: false, hint: "***9999" })).toEqual({ configured: false, hint: null });
  });

  it("읽을 수 없는 저장 값은 공용 SecretStatus.error로 넘긴다", () => {
    expect(toSecretStatus({ configured: true, hint: "***1234", error: "SECRET_DECRYPT_FAILED" }))
      .toEqual({ configured: true, hint: "1234", error: "SECRET_DECRYPT_FAILED" });
    expect(toSecretStatus({ configured: true, hint: "***1234", error: null })).toEqual({ configured: true, hint: "1234" });
    expect(toSecretStatus({ configured: true, hint: "***1234", error: null })).not.toHaveProperty("error");
  });

  it("서버 순서를 유지해 입력 칸을 만들고 출처와 환경 변수를 설명에 남긴다", () => {
    const fields = secretFieldSpecs(providerKeyEntries(settings));
    expect(fields.map((field) => field.key)).toEqual(["kma", "vworld", "kakao"]);
    expect(fields[0].description).toBe("관리 화면에서 저장 · 환경 변수 KOR_TRAVEL_WEATHER_KMA_API_KEY");
    expect(fields[2].status).toEqual({ configured: false, hint: null });
    expect(providerKeyEntries(null)).toEqual([]);
  });

  it("관리자가 아니거나 암호화 키가 없으면 읽기 전용이다", () => {
    expect(providerKeyReadOnlyReason(settings, true)).toBeNull();
    expect(providerKeyReadOnlyReason(settings, false)).toBe("관리자만 변경할 수 있습니다.");
    expect(providerKeyReadOnlyReason({ ...settings, writable: false }, true)).toContain("환경 변수로만 관리합니다");
  });

  it("로그인 기록 id를 문자열로 바꾸고 빈 값은 null로 둔다", () => {
    expect(toAuthEventRows([{ id: 7, at: "2026-12-17T01:00:00Z", type: "login", outcome: "failure", reason: "bad_password" }]))
      .toEqual([{ id: "7", at: "2026-12-17T01:00:00Z", type: "login", outcome: "failure", username: null, reason: "bad_password", client: null }]);
    expect(toAuthEventRows(undefined)).toEqual([]);
  });

  it("데이터셋 화면이 쓰는 키 행 anchor", () => {
    expect(providerKeyAnchor("kma")).toBe("provider-key-kma");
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
