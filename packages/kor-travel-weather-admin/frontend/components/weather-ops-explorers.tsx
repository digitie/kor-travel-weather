"use client";

import {
  CallExplorer, isValidRequestId, OpsRequestTimelineScreen, OpsScreenFallback,
  OpsSourcesStrip, OutboundCallTable, RequestExplorer, type OpsDependencyStatus,
} from "@kor-travel/ui/ops";
import { useQuery } from "@tanstack/react-query";
import { useRouter } from "next/navigation";

import { fetchCalls, fetchInbound, fetchOutbound, loadWeatherCall } from "@/lib/ops-call-adapter";
import { opsHref, readOps } from "@/lib/ops-client";
import { loadWeatherTimeline } from "@/lib/ops-log-adapter";
import type { WeatherItems } from "@/lib/ops-weather-view";

const links = {
  requestHref: (id: string) => opsHref("timeline", id),
  runHref: (id: string) => opsHref("dagster", "runs", id),
  callHref: (id: string) => opsHref("calls", id),
};

type Permissions = { enabled: ReadonlySet<string> };

export function visibleLinks(enabled: ReadonlySet<string>) {
  return {
    requestHref: enabled.has("logs") ? (id: string) => isValidRequestId(id) ? links.requestHref(id) : null : undefined,
    runHref: enabled.has("dagster") ? links.runHref : undefined,
    callHref: enabled.has("calls") && enabled.has("logs") ? links.callHref : undefined,
  };
}

function Detail({ id, enabled }: Permissions & { id: string }) {
  const call = useQuery({
    queryKey: ["weather-ops", "calls", id],
    queryFn: ({ signal }) => loadWeatherCall(id, signal),
    gcTime: 0,
    retry: false,
  });
  if (call.isError || !call.data) return <OpsScreenFallback slot="weather-ops-call" loading={call.isPending}
    error={call.isError ? "호출 정보를 읽지 못했습니다." : undefined} onRetry={() => { void call.refetch(); }} />;
  return <>
    <OpsSourcesStrip sources={call.data.sources} />
    <OutboundCallTable {...visibleLinks(enabled)} callHref={undefined} calls={[call.data.row]} />
  </>;
}

export function WeatherRequestSearch() {
  const router = useRouter();
  return <RequestExplorer onOpen={(id) => router.push(links.requestHref(id))} />;
}

function Calls({ enabled }: Permissions) {
  const router = useRouter();
  const canReadRecords = enabled.has("logs");
  const dependencies = useQuery({
    queryKey: ["weather-ops", "dependencies"],
    gcTime: 0,
    queryFn: ({ signal }) => readOps<WeatherItems<Omit<OpsDependencyStatus, "checked_at"> & { ended_at: string }>>("dependencies", signal),
    retry: false,
  });
  return <>
    {canReadRecords && <WeatherRequestSearch />}
    <p role="note" className="text-sm text-text-secondary">
      최근 24시간 동안 호출이 많은 상위 200개 대상을 집계합니다. 의존성은 대상명 순으로 최대 200개까지 표시합니다.
      {canReadRecords && " 인바운드 요청은 저장된 표본으로, 일반 조회 요청은 일부만 기록됩니다."}
    </p>
    {dependencies.isError && <OpsScreenFallback slot="weather-ops-dependencies" error="의존성 상태를 읽지 못했습니다."
      onRetry={() => { void dependencies.refetch(); }} />}
    {dependencies.data?.meta.sources?.some((source) => source.reason === "CALL_TARGET_LIMIT") &&
      <p role="note" className="text-sm text-kt-warning">의존성이 200개를 초과해 일부만 표시합니다.</p>}
    <CallExplorer {...visibleLinks(enabled)} fetchOutbound={fetchOutbound}
      fetchCalls={canReadRecords ? fetchCalls : undefined} fetchInbound={canReadRecords ? fetchInbound : undefined}
      dependencies={dependencies.data?.data.items.map((row) => ({ ...row, checked_at: row.ended_at }))}
      onOpenCall={canReadRecords ? (call) => router.push(links.callHref(call.call_id)) : undefined} />
  </>;
}

export function WeatherCalls({ callId, enabled }: Permissions & { callId?: string }) {
  if (!enabled.has("calls") || (callId && !enabled.has("logs"))) return null;
  return <div className="weather-calls grid min-w-0 gap-3">
    {callId ? <Detail id={callId} enabled={enabled} /> : <Calls enabled={enabled} />}
  </div>;
}

export function WeatherTimeline({ requestId, enabled }: Permissions & { requestId: string }) {
  const { callHref, runHref } = visibleLinks(enabled);
  return <OpsRequestTimelineScreen requestId={requestId} loadTimeline={loadWeatherTimeline}
    links={{ callHref, runHref }} />;
}
