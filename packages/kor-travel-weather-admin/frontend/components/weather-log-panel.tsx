"use client";

import { OpsLogWorkspace } from "@kor-travel/ui/ops";
import Link from "next/link";

import { visibleLinks } from "@/components/weather-ops-explorers";
import { weatherConnection, type WeatherLive } from "@/components/weather-ops-live";
import { opsHref } from "@/lib/ops-client";
import { fetchWeatherSystemLogs, loadWeatherLogs, loadWeatherTimeline } from "@/lib/ops-log-adapter";

const columns = ["actor", "detail"] as const;

type Props = { live: WeatherLive; enabled: ReadonlySet<string> };

export function WeatherLogPanel({ live, enabled }: Props) {
  const canTail = live.enabled && live.topics.includes("log.tail");
  const { requestHref, runHref } = visibleLinks(enabled);
  return <OpsLogWorkspace loadLogs={loadWeatherLogs} loadTimeline={loadWeatherTimeline}
    include={columns}
    live={canTail ? { ...weatherConnection(live), fetchPage: fetchWeatherSystemLogs, requestHref, runHref } : undefined}
    actions={<Link className="text-kt-brand underline" href={opsHref("timeline")}>요청 ID 별도 조회</Link>}
    scopeNote="실행·감사·요청은 INFO 수준입니다. 요청 타임라인은 종류별로 최신 100건까지 표시합니다."
    requestNote="일반 조회 요청은 일부만 저장됩니다." />;
}
