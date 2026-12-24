// SPDX-License-Identifier: GPL-3.0-or-later
"use client";

import { useAdminSettingsSession } from "@kor-travel/ui/settings";

import { useWeatherAdminRoles } from "@/lib/admin-identity";
import { subscribeOpsSession } from "@/lib/ops-client";

// 세션 폐기는 경로 전환과 별개로 처리한다. 이전 화면의 지연된 동작도 막는다.
export function useSettingsSession() {
  const { identity, roles, actor } = useWeatherAdminRoles();
  return useAdminSettingsSession({
    actor, roles, loading: identity.isPending || identity.fetchStatus !== "idle", failed: identity.isError,
    refetch: identity.refetch, subscribe: subscribeOpsSession,
  });
}
