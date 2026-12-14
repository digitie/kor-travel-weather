"use client";

import {
  CallExplorer, createOpsLogTailFeed, isValidRequestId, LogExplorer, logTailFilter, OpsLiveRejection, OpsScreenFallback,
  OpsSourcesStrip, OutboundCallTable, RequestExplorer, RequestTimeline, type LogExplorerProps,
  type OpsDependencyStatus, type OpsLiveResume, type OpsLogSnapshot,
} from "@kor-travel/ui/ops";
import { useQuery } from "@tanstack/react-query";
import { useRouter } from "next/navigation";
import { useRef, useState } from "react";

import { useWeatherLive, type WeatherLive } from "@/components/weather-ops-live";
import { fetchCalls, fetchInbound, fetchOutbound, loadWeatherCall } from "@/lib/ops-call-adapter";
import { opsHref, opsQuery, readOps } from "@/lib/ops-client";
import { loadWeatherTimeline } from "@/lib/ops-log-adapter";
import { logView, type WeatherItems } from "@/lib/ops-weather-view";

const links = {
  requestHref: (id: string) => opsHref("timeline", id),
  runHref: (id: string) => opsHref("dagster", "runs", id),
  callHref: (id: string) => opsHref("calls", id),
};

type Permissions = { enabled: ReadonlySet<string> };

function visibleLinks(enabled: ReadonlySet<string>) {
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
  const timeline = useQuery({
    queryKey: ["weather-ops", "timeline", requestId],
    queryFn: ({ signal }) => loadWeatherTimeline(requestId, signal),
    gcTime: 0,
    retry: false,
  });
  return <RequestTimeline data={timeline.data?.data ?? null}
    sources={timeline.data?.meta.sources} isLoading={timeline.isPending} isError={timeline.isError}
    onRetry={() => { void timeline.refetch(); }}
    refHref={(item) => item.kind === "call" && enabled.has("calls") ? links.callHref(item.ref)
      : item.kind === "run_event" && enabled.has("dagster") ? links.runHref(item.ref) : null} />;
}

const fetchLogs: LogExplorerProps["fetchPage"] = async ({ filters, cursor, pageSize }, signal) => {
  const { data, meta } = await readOps<WeatherItems<Parameters<typeof logView>[0]>>(
    opsQuery("logs", {
      source: filters.source, min_level: filters.source === "system" ? filters.min_level : undefined,
      q: filters.q, cursor, page_size: pageSize,
    }), signal,
  );
  return {
    items: data.items.map(logView), sources: meta.sources, nextCursor: meta.page?.next_cursor ?? null,
    liveCursor: meta.live_cursor, ledgerId: meta.ledger_id,
  };
};

function subscriptionName({ filters }: OpsLogSnapshot) {
  return "logs-" + filters.source + "-" + (filters.min_level ?? "all");
}

export function WeatherLogs({ live, enabled: capabilities }: Permissions & { live: WeatherLive }) {
  const [feed] = useState(createOpsLogTailFeed);
  const [snapshot, setSnapshot] = useState<OpsLogSnapshot | null>(null);
  const [rejection, setRejection] = useState<{ name: string; reason: string } | null>(null);
  const [refresh, setRefresh] = useState(0);
  const pending = useRef<{ name: string; resume: OpsLiveResume } | null>(null);
  const enabled = live.enabled && live.topics.includes("log.tail");
  const name = snapshot ? subscriptionName(snapshot) : "logs";
  const pipe = useWeatherLive(live, snapshot ? [{
    name, topic: "log.tail",
    filter: logTailFilter(snapshot.filters),
    since: snapshot.liveCursor, ledgerId: snapshot.ledgerId,
  }] : [], (_name, event) => feed.push(event), (name, reason, resume) => {
    if (reason.startsWith("error:")) {
      setRejection({ name, reason });
      return;
    }
    setRejection(null);
    pending.current = { name, resume };
    setRefresh((value) => value + 1);
  });
  return <>
    <OpsLiveRejection reason={rejection?.name === name ? rejection.reason : null} />
    <LogExplorer {...visibleLinks(capabilities)} fetchPage={fetchLogs} refreshKey={refresh} live={enabled ? feed : undefined}
      liveState={enabled ? pipe.state : undefined} lastEventAt={pipe.lastEventAt}
      onSnapshot={(value) => {
        if (pending.current?.name === subscriptionName(value) && value.liveCursor) {
          pending.current.resume(value.liveCursor, value.ledgerId);
        }
        pending.current = null;
        setSnapshot(value);
      }} />
  </>;
}
