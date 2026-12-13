import type { AppMenuGroup } from "@kor-travel/ui/app-menu";
import {
  activeOpsMenuId, opsMenuGroups, type OpsCapabilities, type OpsNavView,
} from "@kor-travel/ui/ops";
import { useQuery } from "@tanstack/react-query";
import {
  ActivityIcon, BellIcon, CalendarClockIcon, ChartNoAxesCombinedIcon, HeartPulseIcon,
  LayoutDashboardIcon, ListTreeIcon, NetworkIcon, WorkflowIcon,
} from "lucide-react";
import { createElement } from "react";

import { opsHref, readOps } from "@/lib/ops-client";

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
    // 수집 실행은 운영 콘솔과 별개인 기존 관리자 업무다.
    extensions: [{ id: "sync-runs", href: "/sync-runs", label: "수집 실행", icon: icon(ActivityIcon) }],
  });
}

export function activeWeatherMenuId(groups: readonly AppMenuGroup[], pathname: string) {
  return activeOpsMenuId(groups, pathname, {
    overview: [opsHref("overview")], dagster: ["/admin/dagster"], logs: [opsHref("timeline")],
  });
}

export function useWeatherOpsCapabilities() {
  const query = useQuery({
    queryKey: ["weather-ops", "capabilities"],
    queryFn: ({ signal }) => readOps<OpsCapabilities>("capabilities", signal),
    retry: false, staleTime: 30_000, refetchInterval: 30_000,
  });
  const data = query.data?.data;
  const advertised = !query.isError && Array.isArray(data?.capabilities) ? data : undefined;
  return { query, advertised };
}
