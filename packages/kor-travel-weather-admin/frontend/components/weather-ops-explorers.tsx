"use client";

import {
  CallExplorer, createOpsLogTailFeed, LogExplorer, logTailFilter, OpsJsonButton, OpsScreenFallback,
  OutboundCallTable, RequestExplorer, RequestTimeline, type CallExplorerProps, type LogExplorerProps,
  type OpsCallRecord, type OpsDependencyStatus, type OpsLiveResume, type OpsLogSnapshot,
  type OpsOutboundTargetStats, type OpsTimelineData,
} from "@kor-travel/ui/ops";
import { useQuery } from "@tanstack/react-query";
import { useRouter } from "next/navigation";
import { useRef, useState } from "react";

import { useWeatherLive, type WeatherLive } from "@/components/weather-ops-live";
import { opsHref, opsPath, opsQuery, readOps } from "@/lib/ops-client";
import { logView, type WeatherItems } from "@/lib/ops-weather-view";

const links = {
  requestHref: (id: string) => opsHref("timeline", id),
  runHref: (id: string) => opsHref("dagster", "runs", id),
  callHref: (id: string) => opsHref("calls", id),
};

type Permissions = { enabled: ReadonlySet<string> };

function visibleLinks(enabled: ReadonlySet<string>) {
  return {
    requestHref: enabled.has("logs") ? links.requestHref : undefined,
    runHref: enabled.has("dagster") ? links.runHref : undefined,
    callHref: enabled.has("calls") ? links.callHref : undefined,
  };
}

const fetchOutbound: CallExplorerProps["fetchOutbound"] = async (signal) => {
  const { data, meta } = await readOps<WeatherItems<OpsOutboundTargetStats>>("calls/outbound", signal);
  const end = meta.generated_at ?? new Date().toISOString();
  return {
    sources: meta.sources,
    data: { targets: data.items, window_to: end, window_from: new Date(Date.parse(end) - 86_400_000).toISOString() },
  };
};

const fetchCalls: NonNullable<CallExplorerProps["fetchCalls"]> = async ({ filters, cursor, pageSize }, signal) => {
  const { data, meta } = await readOps<WeatherItems<OpsCallRecord>>(
    opsQuery("calls", { target: filters.target, cursor, page_size: pageSize }), signal,
  );
  return { items: data.items, meta, nextCursor: meta.page?.next_cursor ?? null };
};

const fetchInbound: NonNullable<CallExplorerProps["fetchInbound"]> = async ({ cursor, pageSize }, signal) => {
  const { data, meta } = await readOps<WeatherItems<import("@kor-travel/ui/ops").OpsInboundRequestRecord>>(
    opsQuery("calls/inbound", { cursor, page_size: pageSize }), signal,
  );
  return { items: data.items, meta, nextCursor: meta.page?.next_cursor ?? null };
};

function Detail({ id, enabled }: Permissions & { id: string }) {
  const call = useQuery({
    queryKey: ["weather-ops", "calls", id],
    queryFn: ({ signal }) => readOps<OpsCallRecord>(opsPath("calls", id), signal),
    retry: false,
  });
  if (!call.data) return <OpsScreenFallback slot="weather-ops-call" loading={call.isPending}
    error={call.isError ? "호출 정보를 읽지 못했습니다." : undefined} onRetry={() => { void call.refetch(); }} />;
  return <>
    <OutboundCallTable {...visibleLinks(enabled)} calls={[call.data.data]} />
    <OpsJsonButton value={call.data.data} />
  </>;
}

export function WeatherRequestSearch() {
  const router = useRouter();
  return <RequestExplorer onOpen={(id) => router.push(links.requestHref(id))} />;
}

function Calls({ enabled }: Permissions) {
  const router = useRouter();
  const dependencies = useQuery({
    queryKey: ["weather-ops", "dependencies"],
    queryFn: ({ signal }) => readOps<WeatherItems<Omit<OpsDependencyStatus, "checked_at"> & { ended_at: string }>>("dependencies", signal),
    retry: false,
  });
  return <>
    {enabled.has("logs") && <WeatherRequestSearch />}
    <CallExplorer {...visibleLinks(enabled)} fetchOutbound={fetchOutbound} fetchCalls={fetchCalls} fetchInbound={fetchInbound}
      defaultTab="outbound" dependencies={dependencies.data?.data.items.map((row) => ({ ...row, checked_at: row.ended_at }))}
      onOpenCall={(call) => router.push(links.callHref(call.call_id))} />
  </>;
}

export function WeatherCalls({ callId, enabled }: Permissions & { callId?: string }) {
  return callId ? <Detail id={callId} enabled={enabled} /> : <Calls enabled={enabled} />;
}

export function WeatherTimeline({ requestId, enabled }: Permissions & { requestId: string }) {
  const timeline = useQuery({
    queryKey: ["weather-ops", "timeline", requestId],
    queryFn: ({ signal }) => readOps<Pick<OpsTimelineData, "items">>(opsPath("timeline", requestId), signal),
    retry: false,
  });
  return <RequestTimeline data={timeline.data ? { ...timeline.data.data, request_id: requestId } : null}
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
    items: data.items.map(logView), meta, nextCursor: meta.page?.next_cursor ?? null,
    liveCursor: meta.live_cursor, ledgerId: meta.ledger_id,
  };
};

function subscriptionName({ filters }: OpsLogSnapshot) {
  return "logs-" + filters.source + "-" + (filters.min_level ?? "all");
}

export function WeatherLogs({ live, enabled: capabilities }: Permissions & { live: WeatherLive }) {
  const [feed] = useState(createOpsLogTailFeed);
  const [snapshot, setSnapshot] = useState<OpsLogSnapshot | null>(null);
  const [refresh, setRefresh] = useState(0);
  const pending = useRef<{ name: string; resume: OpsLiveResume } | null>(null);
  const enabled = live.enabled && live.topics.includes("log.tail");
  const name = snapshot ? subscriptionName(snapshot) : "logs";
  const pipe = useWeatherLive(live, snapshot ? [{
    name, topic: "log.tail",
    filter: logTailFilter(snapshot.filters),
    since: snapshot.liveCursor, ledgerId: snapshot.ledgerId,
  }] : [], (_name, event) => feed.push(event), (name, reason, resume) => {
    if (reason.startsWith("error:")) return;
    pending.current = { name, resume };
    setRefresh((value) => value + 1);
  });
  return <LogExplorer {...visibleLinks(capabilities)} fetchPage={fetchLogs} refreshKey={refresh} live={enabled ? feed : undefined}
    liveState={enabled ? pipe.state : undefined} lastEventAt={pipe.lastEventAt}
    onSnapshot={(value) => {
      if (pending.current?.name === subscriptionName(value) && value.liveCursor) {
        pending.current.resume(value.liveCursor, value.ledgerId);
      }
      pending.current = null;
      setSnapshot(value);
    }} />;
}
