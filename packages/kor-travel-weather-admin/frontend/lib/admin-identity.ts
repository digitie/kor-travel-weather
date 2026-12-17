// SPDX-License-Identifier: GPL-3.0-or-later
import { ADMIN_BASELINE_ROLES, adminIdentityRoles, type AdminBaselineRole, type AdminIdentityRole } from "@kor-travel/ui/admin-identity";
import { useQuery } from "@tanstack/react-query";

import { getAdminIdentity, type AdminIdentity } from "@/lib/api";

export const adminIdentityKey = ["weather-admin", "me"] as const;

/** 현재 관리 세션의 actor와 실효 역할(`GET /v1/admin/me`). 역할은 백엔드가 계층을 펼친 낮은 순 목록이다. */
export function useAdminIdentity() {
  return useQuery({
    queryKey: adminIdentityKey,
    queryFn: async () => validIdentity((await getAdminIdentity()).data),
    retry: false,
    staleTime: 60_000,
    refetchOnWindowFocus: false,
  });
}

/** 모양이 맞지 않는 응답은 계정 정보가 없는 것으로 본다(권한을 추측하지 않는다). */
export function validIdentity(value: unknown): AdminIdentity | null {
  if (!value || typeof value !== "object") return null;
  const { actor, roles } = value as Partial<AdminIdentity>;
  if (typeof actor !== "string" || !Array.isArray(roles)) return null;
  return { actor, roles: roles.filter((role) => (ADMIN_BASELINE_ROLES as readonly unknown[]).includes(role)) };
}

/** 펼친 역할 중 가장 높은 기준 역할. 없으면 null이다. */
export function topAdminRole(roles: readonly string[] | null | undefined): AdminBaselineRole | null {
  const granted = new Set(roles ?? []);
  return [...ADMIN_BASELINE_ROLES].reverse().find((role) => granted.has(role)) ?? null;
}

/** rail 하단 표시용 역할. 계층이 포함 관계라 가장 높은 역할 하나만 보인다. */
export function identityRoles(identity: AdminIdentity | null | undefined): AdminIdentityRole[] {
  const top = topAdminRole(identity?.roles);
  return top ? adminIdentityRoles([top]) : [];
}

/** 펼친 역할 목록에 `required`가 있는지(백엔드 가드와 같은 계층). 판정 전이면 false다. */
export function identityHasRole(identity: AdminIdentity | null | undefined, required: AdminBaselineRole): boolean {
  return identity?.roles?.includes(required) ?? false;
}
