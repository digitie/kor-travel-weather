import { ADMIN_BASELINE_ROLES, type AdminBaselineRole } from "@kor-travel/ui/admin-identity";

type Env = Record<string, string | undefined>;

/** 공용 기준 역할 계층(`@kor-travel/ui/admin-identity`). 뒤의 역할이 앞의 역할을 모두 포함한다(admin ⊇ operator ⊇ viewer). */
export const ADMIN_ROLE_ORDER = ADMIN_BASELINE_ROLES;
export type AdminRole = AdminBaselineRole;

/** 백엔드가 admin token과 함께만 믿는 세션 역할 header. */
export const ADMIN_ROLES_HEADER = "x-kor-travel-weather-roles";
export const ADMIN_SESSION_ROLES_ENV = "KOR_TRAVEL_WEATHER_ADMIN_SESSION_ROLES";
/** 형식이 틀린 설정은 이 값으로 보내 백엔드가 403으로 거부하게 한다(조용히 admin으로 올리지 않는다). */
const INVALID_ROLES = "invalid";

function parseRoles(raw: string): AdminRole[] | null {
  const parts = raw.split(",").map((part) => part.trim().toLowerCase()).filter(Boolean);
  if (parts.length === 0) return null;
  if (!parts.every((part): part is AdminRole => (ADMIN_ROLE_ORDER as readonly string[]).includes(part))) {
    return null;
  }
  const top = Math.max(...parts.map((part) => ADMIN_ROLE_ORDER.indexOf(part)));
  return [...ADMIN_ROLE_ORDER.slice(0, top + 1)];
}

/** 세션 역할. 설정이 없으면 기존 단일 관리자처럼 admin이고, 형식이 틀리면 null이다. */
export function sessionRoles(env: Env = process.env): AdminRole[] | null {
  const raw = env[ADMIN_SESSION_ROLES_ENV];
  return raw === undefined || raw.trim() === "" ? [...ADMIN_ROLE_ORDER] : parseRoles(raw);
}

/** 백엔드로 보낼 역할 header 값. */
export function sessionRolesHeader(env: Env = process.env): string {
  return sessionRoles(env)?.join(",") ?? INVALID_ROLES;
}

export function hasRole(required: AdminRole, env: Env = process.env): boolean {
  return sessionRoles(env)?.includes(required) ?? false;
}
