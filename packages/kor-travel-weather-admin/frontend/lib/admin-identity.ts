// SPDX-License-Identifier: GPL-3.0-or-later
import { ADMIN_BASELINE_ROLES, adminIdentityRoles, type AdminBaselineRole, type AdminIdentityRole } from "@kor-travel/ui/admin-identity";
import { useAdminRoles, type AdminRolesState } from "@kor-travel/ui/admin-roles-notice";
import { useQuery } from "@tanstack/react-query";

import { getAdminIdentity } from "@/lib/api";

export const adminIdentityKey = ["weather-admin", "me"] as const;

/**
 * 현재 관리 세션의 actor와 역할(`GET /v1/admin/me`). 역할은 common `useAdminRoles`가 응답 본문(봉투를 벗긴
 * `{actor, roles}`)에서 한 번 읽는다 — 형식이 틀리면 최소 권한(`malformed`)이고 셸은 `AdminRolesNotice`로 안내한다
 * (AC-17). 401·403·5xx는 이 훅이 아니라 기존 처리(로그인 이동·오류) 그대로다. Weather에는 앱 고유 역할이 없다.
 */
export function useWeatherAdminRoles(): {
  identity: ReturnType<typeof useAdminIdentityQuery>;
  roles: AdminRolesState;
  actor: string | null;
} {
  const identity = useAdminIdentityQuery();
  // 실패한 응답(4xx·5xx·연결 실패)은 역할 해석 대상이 아니다 — 대기 중처럼 권한 없음·안내 없음으로 둔다.
  const roles = useAdminRoles(identity.isError ? undefined : identity.data, {
    pending: identity.isPending || identity.isError,
  });
  return { identity, roles, actor: identityActor(identity.data) };
}

function useAdminIdentityQuery() {
  return useQuery({
    queryKey: adminIdentityKey,
    // 본문을 그대로(unknown) 둔다. 모양 판정은 common parser 한 곳에서 한다.
    queryFn: async (): Promise<unknown> => (await getAdminIdentity()).data,
    retry: false,
    staleTime: 60_000,
    refetchOnWindowFocus: false,
  });
}

/** 표시 이름. 문자열이 아니면 없음(공용 `AdminIdentity`가 "관리자 계정"으로 보인다). */
export function identityActor(body: unknown): string | null {
  if (!body || typeof body !== "object" || Array.isArray(body)) return null;
  const { actor } = body as { actor?: unknown };
  return typeof actor === "string" && actor.trim() ? actor : null;
}

/** 펼친 역할 중 가장 높은 기준 역할. 없으면 null이다. */
export function topAdminRole(roles: readonly string[] | null | undefined): AdminBaselineRole | null {
  const granted = new Set(roles ?? []);
  return [...ADMIN_BASELINE_ROLES].reverse().find((role) => granted.has(role)) ?? null;
}

/** rail 하단 표시용 역할. 계층이 포함 관계라 가장 높은 역할 하나만 보인다. 해석 전·형식 오류면 빈 목록이다. */
export function identityRoles(state: AdminRolesState): AdminIdentityRole[] {
  if (state.status === "pending" || state.status === "malformed") return [];
  const top = topAdminRole(state.roles);
  return top ? adminIdentityRoles([top]) : [];
}
