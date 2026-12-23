import { buildAdminMenu, type AdminSystemMenuItem } from "@kor-travel/ui/admin-menu";
import type { AppMenuGroup, AppMenuItem, AppMenuLinkItem } from "@kor-travel/ui/app-menu";
import {
  activeOpsMenuId, opsMenuGroups, type OpsCapabilities, type OpsNavView,
} from "@kor-travel/ui/ops";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  ActivityIcon, BellIcon, CalendarClockIcon, CalendarCogIcon, ChartNoAxesCombinedIcon, CloudSunIcon, CodeIcon, DatabaseIcon,
  HeartPulseIcon, HomeIcon, KeyRoundIcon, LayoutDashboardIcon, ListTreeIcon, MapPinIcon, NetworkIcon, WorkflowIcon,
} from "lucide-react";
import { createElement, useEffect } from "react";

import { opsHref, readOps, subscribeOpsSession } from "@/lib/ops-client";

const routes = {
  overview: "/admin/ops",
  dagster: opsHref("dagster"),
  failures: opsHref("failures"),
  schedules: opsHref("schedules"),
  datasets: opsHref("datasets"),
  resources: opsHref("resources"),
  calls: opsHref("calls"),
  logs: opsHref("logs"),
} satisfies Record<OpsNavView, string>;

const icon = (Icon: typeof ActivityIcon) => createElement(Icon, { "aria-hidden": true, className: "size-4" });

export function weatherOpsGroups(capabilities: readonly string[]) {
  return opsMenuGroups({
    capabilities, routes,
    icons: {
      overview: icon(LayoutDashboardIcon), dagster: icon(WorkflowIcon), failures: icon(BellIcon),
      schedules: icon(CalendarClockIcon), datasets: icon(HeartPulseIcon),
      resources: icon(ChartNoAxesCombinedIcon), calls: icon(NetworkIcon), logs: icon(ListTreeIcon),
    },
    // 수집 실행은 운영 콘솔과 별개인 기존 관리자 업무다. 그룹 id는 공용 `ops-extensions` 그대로다.
    extensions: [
      ...(capabilities.includes("dagster")
        ? [{ id: "collections", href: opsHref("collections"), label: "수집 일정", icon: icon(CalendarCogIcon) }] : []),
      { id: "sync-runs", href: "/sync-runs", label: "수집 실행", icon: icon(ActivityIcon) },
    ],
    extensionsLabel: "수집 도구",
  });
}

const link = (href: string, label: string, Icon: typeof ActivityIcon): AppMenuLinkItem =>
  ({ id: href, href, label, icon: icon(Icon) });
const systemLink = (href: string, Icon: typeof ActivityIcon): AdminSystemMenuItem => ({ id: href, href, icon: icon(Icon) });

const home: AppMenuItem[] = [{ ...link("/", "홈", HomeIcon), exact: true }];
const weather: AppMenuGroup = {
  id: "weather", label: "날씨",
  items: [
    link("/weather", "날씨 지도", CloudSunIcon),
    link("/locations", "위치 카탈로그", MapPinIcon),
    link("/datasets", "데이터셋", DatabaseIcon),
  ],
};
const system = { settings: systemLink("/settings", KeyRoundIcon), apiCheck: systemLink("/api-test", CodeIcon) };

/** 공용 표준 순서(홈 → 날씨 → 수집 파이프라인 → 모니터링 → 수집 도구(앱 확장) → 시스템)의 주 메뉴. */
export function weatherAdminMenu(capabilities: readonly string[]): AppMenuGroup[] {
  return buildAdminMenu({ home, domains: [weather], ops: weatherOpsGroups(capabilities), system,
    security: {
      audit: systemLink("/settings/audit", ListTreeIcon),
      credentials: systemLink("/settings/credentials", KeyRoundIcon),
    },
  });
}

export function activeWeatherMenuId(groups: readonly AppMenuGroup[], pathname: string) {
  return activeOpsMenuId(groups, pathname, {
    overview: [opsHref("overview")], dagster: ["/admin/dagster"], logs: [opsHref("timeline")],
  });
}

const capabilitiesKey = ["weather-ops", "capabilities"] as const;

export function useWeatherOpsCapabilities() {
  const client = useQueryClient();
  const query = useQuery({
    queryKey: capabilitiesKey,
    queryFn: ({ signal }) => readOps<OpsCapabilities>("capabilities", signal),
    retry: false, staleTime: 30_000,
    refetchInterval: entry => entry.state.data === null ? false : 30_000,
    refetchOnReconnect: false,
  });
  const { refetch } = query;
  useEffect(() => {
    // 거절을 받은 탭은 이전 메뉴와 진행 중인 권한 조회까지 폐기한다.
    const unsubscribe = subscribeOpsSession(() => {
      void client.cancelQueries({ queryKey: capabilitiesKey });
      client.setQueryData(capabilitiesKey, null);
    });
    function checkAfterDenial() {
      if (client.getQueryData(capabilitiesKey) === null && document.visibilityState === "visible") {
        void refetch({ cancelRefetch: false });
      }
    }
    window.addEventListener("focus", checkAfterDenial);
    return () => {
      unsubscribe();
      window.removeEventListener("focus", checkAfterDenial);
    };
  }, [client, refetch]);
  const data = query.data?.data;
  const advertised = !query.isError && Array.isArray(data?.capabilities) ? data : undefined;
  return { query, advertised };
}
