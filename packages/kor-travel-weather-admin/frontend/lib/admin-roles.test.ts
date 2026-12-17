import { describe, expect, it } from "vitest";

import { hasRole, sessionRoles, sessionRolesHeader } from "./admin-roles";

const env = (value?: string) => ({ KOR_TRAVEL_WEATHER_ADMIN_SESSION_ROLES: value });

describe("세션 역할", () => {
  it("설정이 없으면 기존 단일 관리자처럼 admin이다", () => {
    expect(sessionRoles(env())).toEqual(["viewer", "operator", "admin"]);
    expect(sessionRoles(env("  "))).toEqual(["viewer", "operator", "admin"]);
  });

  it.each([
    ["viewer", ["viewer"]],
    ["Operator", ["viewer", "operator"]],
    ["viewer, admin", ["viewer", "operator", "admin"]],
  ])("%s를 계층대로 펼친다", (raw, expected) => {
    expect(sessionRoles(env(raw))).toEqual(expected);
    expect(sessionRolesHeader(env(raw))).toBe(expected.join(","));
  });

  it.each(["root", "viewer,root", ","])("형식이 틀린 %s는 admin으로 올리지 않는다", (raw) => {
    expect(sessionRoles(env(raw))).toBeNull();
    expect(sessionRolesHeader(env(raw))).toBe("invalid");
    expect(hasRole("viewer", env(raw))).toBe(false);
  });

  it("역할 확인은 계층을 따른다", () => {
    expect(hasRole("operator", env("admin"))).toBe(true);
    expect(hasRole("operator", env("viewer"))).toBe(false);
    expect(hasRole("admin", env("operator"))).toBe(false);
  });
});
