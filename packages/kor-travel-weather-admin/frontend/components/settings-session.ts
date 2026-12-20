// SPDX-License-Identifier: GPL-3.0-or-later
"use client";

import { hasAdminRole } from "@kor-travel/ui/admin-identity";
import type { SettingsState } from "@kor-travel/ui/settings";
import { useEffectEvent, useLayoutEffect, useMemo, useRef, useState } from "react";

import { useWeatherAdminRoles } from "@/lib/admin-identity";
import { subscribeOpsSession } from "@/lib/ops-client";

// 세션 폐기는 경로 전환과 별개로 처리한다. 이전 화면의 지연된 동작도 막는다.
export function useSettingsSession() {
  const { identity, roles, actor } = useWeatherAdminRoles();
  const [expired, setExpired] = useState(false);
  const failed = identity.isError;
  const state: SettingsState = expired ? "denied" : failed ? "error"
    : identity.isPending ? "loading" : actor?.trim() ? "ready" : "denied";
  const sessionKey = state === "ready" ? JSON.stringify([actor, roles.status, roles.roles]) : null;
  // 같은 계정으로 돌아와도 이전 화면의 콜백은 다시 유효해지지 않는다.
  const generation = useMemo(() => ({ sessionKey }), [sessionKey]);
  const current = useRef<typeof generation | null>(null);
  const recheck = useEffectEvent(() => {
    if (!expired && sessionKey) void identity.refetch();
  });
  useLayoutEffect(() => {
    current.current = generation;
    const focus = () => recheck();
    const restore = (event: PageTransitionEvent) => { if (event.persisted) recheck(); };
    window.addEventListener("focus", focus);
    window.addEventListener("pageshow", restore);
    const unsubscribe = subscribeOpsSession(() => {
      current.current = null;
      setExpired(true);
    });
    return () => {
      current.current = null;
      window.removeEventListener("focus", focus);
      window.removeEventListener("pageshow", restore);
      unsubscribe();
    };
  }, [generation]);
  return {
    sessionKey, state, retry: identity.refetch,
    isAdmin: sessionKey !== null && hasAdminRole(roles, "admin"),
    isCurrent: () => sessionKey !== null && current.current === generation,
  };
}
