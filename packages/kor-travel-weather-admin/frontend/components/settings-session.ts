// SPDX-License-Identifier: GPL-3.0-or-later
"use client";

import { hasAdminRole } from "@kor-travel/ui/admin-identity";
import { useSettingsSessionGuard, type SettingsState } from "@kor-travel/ui/settings";
import { useState } from "react";

import { useWeatherAdminRoles } from "@/lib/admin-identity";
import { subscribeOpsSession } from "@/lib/ops-client";

// 세션 폐기는 경로 전환과 별개로 처리한다. 이전 화면의 지연된 동작도 막는다.
export function useSettingsSession() {
  const { identity, roles, actor } = useWeatherAdminRoles();
  const [revision, setRevision] = useState(0);
  const failed = identity.isError;
  const status: SettingsState = failed ? "error"
    : identity.isPending || identity.fetchStatus !== "idle" ? "loading" : actor?.trim() ? "ready" : "denied";
  const readyKey = status === "ready" ? JSON.stringify([actor, roles.status, roles.roles, revision]) : null;
  const { expired, isCurrent, guardPasswordSubmit } = useSettingsSessionGuard({
    sessionKey: readyKey,
    subscribe: subscribeOpsSession,
    recheck: () => {
      void identity.refetch();
      setRevision(value => value + 1);
    },
  });
  const state: SettingsState = expired ? "denied" : status;
  const sessionKey = expired ? null : readyKey;
  return {
    sessionKey, state, retry: identity.refetch,
    isAdmin: sessionKey !== null && hasAdminRole(roles, "admin"),
    isCurrent, guardPasswordSubmit,
  };
}
