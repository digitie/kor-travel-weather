"use client";

import {
  createOpsActionStateStore, DagsterCatalog, DatasetFreshness, FailureInbox, FailureSignatureDetail,
  JobDetail, OPS_NAV_ITEMS, OpsLiveBadge, OpsLiveRejection, opsNavLabel, OpsScreenFallback,
  OpsSessionBoundary, OpsStatusProvider, OpsResourceScreen, RunDetail, ScheduleBoard,
  type FailureInboxFilters, type OpsActionHandlers, type OpsCapabilities,
  isOpsAccessDenied, projectOpsRunDetail, useOpsRunEvents, useOpsScreenLive,
  type OpsGet, type OpsLiveSubscription, type OpsNavView, type OpsResources, type OpsStallEstimate,
} from "@kor-travel/ui/ops";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import Link from "next/link";
import { useCallback, useState } from "react";

import { AddressRefresh } from "@/components/address-refresh";
import { AdminShell } from "@/components/admin-shell";
import { WeatherDashboard } from "@/components/weather-dashboard";
import { useWeatherOpsCapabilities } from "@/lib/ops-menu";
import { WeatherLogPanel } from "@/components/weather-log-panel";
import { WeatherCalls, WeatherRequestSearch, WeatherTimeline } from "@/components/weather-ops-explorers";
import { weatherConnection, type WeatherLive } from "@/components/weather-ops-live";
import { checkOpsAction, opsHref, opsPath, opsQuery, readOps, submitOpsAction, subscribeOpsSession } from "@/lib/ops-client";
import {
  catalogView, datasetView, eventView, failureView, jobView,
  type WeatherOverview, runListItem, runView, scheduleView, type WeatherItems, weatherStatusRegistry,
} from "@/lib/ops-weather-view";

const descriptions: Record<OpsNavView, string> = {
  overview: "활성 실행, 실패, 데이터셋 신선도와 최근 운영 동작",
  dagster: "날씨 수집 작업과 주소 갱신",
  failures: "실패 서명별 발생 내역과 대응 상태",
  schedules: "날씨 수집 스케줄과 센서의 실행 주기 및 상태",
  datasets: "최근 수집 성공 시각과 수집 주기",
  resources: "호스트와 컨테이너 사용량, PostgreSQL 상태와 Dagster 실행 대기열",
  calls: "제공처별 호출과 인바운드 요청",
  logs: "시스템, 실행, 감사와 요청 기록",
};
const DAGSTER = ["dagster"];
const POSTGRES = ["postgres"];
function detailLinks(enabled: ReadonlySet<string>) {
  return {
    job: enabled.has("dagster") ? (id: string) => opsHref("dagster", "jobs", id) : undefined,
    run: enabled.has("dagster") ? (id: string) => opsHref("dagster", "runs", id) : undefined,
    signature: enabled.has("failures") ? (id: string) => opsHref("failures", id) : undefined,
    call: enabled.has("calls") && enabled.has("logs") ? (id: string) => opsHref("calls", id) : undefined,
  };
}

function useSnapshot<T>(path: string) {
  return useQuery({
    queryKey: ["weather-ops", path],
    queryFn: ({ signal }) => readOps<T>(path, signal),
    retry: false,
    refetchInterval: 30_000,
  });
}

function screenProps<T>(snapshot: ReturnType<typeof useSnapshot<T>>) {
  return {
    meta: snapshot.data?.meta,
    loading: snapshot.isPending,
    error: snapshot.isError ? "운영 정보를 읽지 못했습니다." : undefined,
    onRetry: () => { void snapshot.refetch(); },
  };
}

type Watch = Pick<OpsLiveSubscription, "topic" | "filter">;

function useWeatherLive<T>(path: string, query: ReturnType<typeof useSnapshot<T>>, live: WeatherLive, watches: Watch[], refresh?: () => void) {
  const client = useQueryClient();
  const topics = watches.filter(watch => live.topics.includes(watch.topic)).map(watch => ({ ...watch, name: watch.topic }));
  return useOpsScreenLive(weatherConnection(live), {
    enabled: live.enabled && topics.length > 0 && !isOpsAccessDenied(query.error),
    topics, meta: query.data?.meta,
    async refetch() {
      refresh?.();
      // 작업의 실행 목록과 정체 추정 등 같은 화면에서 읽은 보조 쿼리도 갱신한다.
      void client.invalidateQueries({ queryKey: ["weather-ops"], predicate: entry =>
        entry.queryKey[1] !== "capabilities" && entry.queryKey[1] !== path },
      { cancelRefetch: false });
      const next = await query.refetch({ cancelRefetch: true });
      return next.isSuccess ? next.data.meta : null;
    },
  });
}

function useLiveSnapshot<T>(path: string, live: WeatherLive, watches: Watch[]) {
  const query = useSnapshot<T>(path);
  return { query, state: useWeatherLive(path, query, live, watches) };
}

function LiveState({ live, state }: { live: WeatherLive; state: ReturnType<typeof useWeatherLive> }) {
  return live.enabled ? <>
    <OpsLiveBadge state={state.state} lastUpdatedAt={state.lastEventAt} />
    <OpsLiveRejection reason={state.rejected} retry={state.retry} />
  </> : null;
}

function useOpsActions(enabled: boolean) {
  const client = useQueryClient();
  const [store] = useState(createOpsActionStateStore);
  const handlers: OpsActionHandlers = {
    run: submitOpsAction, checkStatus: checkOpsAction,
    onResult: (response) => {
      if (response.result === "accepted") void client.invalidateQueries({ queryKey: ["weather-ops"] });
    },
  };
  return { actions: enabled ? handlers : undefined, actionStore: store };
}

type ViewProps = { live: WeatherLive; actionsEnabled: boolean; enabled: ReadonlySet<string> };

function Overview({ live, enabled }: ViewProps) {
  const { query, state } = useLiveSnapshot<WeatherOverview>("overview", live,
    [
      ...(enabled.has("dagster") ? [{ topic: "dagster.run" }] : []),
      ...(enabled.has("failures") ? [{ topic: "failure.signature" }] : []),
      ...(enabled.has("datasets") ? [{ topic: "x.weather.sync" }] : []),
      { topic: "action" },
    ]);
  if (query.isError || !query.data) return <OpsScreenFallback {...screenProps(query)} slot="weather-overview" />;
  return <>
    <OpsLiveRejection reason={state.rejected} retry={state.retry} />
    <WeatherDashboard overview={query.data} enabled={enabled} live={state.state === "idle" ? "polling" : state.state} />
  </>;
}

function Catalog({ live, enabled }: ViewProps) {
  const { query, state } = useLiveSnapshot<Parameters<typeof catalogView>[0]>("dagster/catalog", live, [{ topic: "dagster.run" }]);
  return <>
    <LiveState live={live} state={state} />
    <AddressRefresh />
    <DagsterCatalog {...screenProps(query)} data={query.data ? catalogView(query.data.data) : null}
      listSources={DAGSTER} links={detailLinks(enabled)} />
  </>;
}

function Schedules({ live, actionsEnabled, enabled }: ViewProps) {
  const { query, state } = useLiveSnapshot<WeatherItems<Parameters<typeof scheduleView>[0]>>(
    "dagster/schedules", live, [{ topic: "dagster.run" }, { topic: "dagster.schedule" }, { topic: "dagster.sensor" }],
  );
  const actions = useOpsActions(actionsEnabled);
  return <>
    <LiveState live={live} state={state} />
    <ScheduleBoard {...screenProps(query)} {...actions}
      items={query.data?.data.items.map(scheduleView) ?? null} listSources={DAGSTER} links={detailLinks(enabled)} />
  </>;
}

function Datasets({ live }: ViewProps) {
  const { query, state } = useLiveSnapshot<WeatherItems<Parameters<typeof datasetView>[0]>>("datasets", live, [{ topic: "x.weather.sync" }]);
  return <>
    <LiveState live={live} state={state} />
    <DatasetFreshness {...screenProps(query)} items={query.data?.data.items.map(datasetView) ?? null} listSources={POSTGRES} />
  </>;
}

function Resources() {
  return <OpsResourceScreen loadResources={signal => readOps<OpsResources>("resources", signal)} />;
}

function useCursor() {
  const [cursor, setCursor] = useState<string | null>(null);
  const [pageSize, setPageSize] = useState(50);
  const onFirst = () => setCursor(null);
  return {
    cursor, pageSize, hasPrev: cursor !== null, onFirst, onNext: setCursor,
    onPageSize: (size: number) => { setPageSize(size); onFirst(); },
  };
}

function Failures({ live, actionsEnabled, enabled }: ViewProps) {
  const [filters, setFilters] = useState<FailureInboxFilters>({});
  const { cursor, ...page } = useCursor();
  const path = opsQuery("failures", { ...filters, cursor, page_size: page.pageSize });
  const { query, state } = useLiveSnapshot<WeatherItems<Parameters<typeof failureView>[0]>>(path, live, [{ topic: "failure.signature" }]);
  const actions = useOpsActions(actionsEnabled);
  return <>
    <LiveState live={live} state={state} />
    <FailureInbox {...screenProps(query)} {...actions} {...page} items={query.data?.data.items.map(failureView) ?? null}
      listSources={POSTGRES} filters={filters} onFiltersChange={(value) => { setFilters(value); page.onFirst(); }} links={detailLinks(enabled)} />
  </>;
}

function Failure({ id, live, actionsEnabled, enabled }: ViewProps & { id: string }) {
  const links = detailLinks(enabled);
  type Detail = { signature: Parameters<typeof failureView>[0]; occurrences: { run_id: string; job_key: string }[] };
  const { query, state } = useLiveSnapshot<Detail>(opsPath("failures", id), live, [{ topic: "failure.signature" }]);
  const actions = useOpsActions(actionsEnabled);
  return <>
    <LiveState live={live} state={state} />
    <FailureSignatureDetail {...screenProps(query)} {...actions}
      data={query.data ? failureView(query.data.data.signature) : null} links={links}>
      <ul>{query.data?.data.occurrences.map((item) => <li key={item.run_id}>
        {links.run ? <Link href={links.run(item.run_id)}>{item.job_key}</Link> : item.job_key}
      </li>)}</ul>
    </FailureSignatureDetail>
  </>;
}

function Job({ id, live, actionsEnabled, enabled }: ViewProps & { id: string }) {
  const { query, state } = useLiveSnapshot<Parameters<typeof jobView>[0]>(opsPath("dagster", "jobs", id), live, [{ topic: "dagster.run" }]);
  const { cursor, ...page } = useCursor();
  const runs = useSnapshot<WeatherItems<Parameters<typeof runListItem>[0]>>(
    opsQuery("dagster/runs", { job_key: id, cursor, page_size: page.pageSize }),
  );
  const actions = useOpsActions(actionsEnabled);
  return <>
    <LiveState live={live} state={state} />
    <JobDetail {...screenProps(query)} {...actions} data={query.data ? jobView(query.data.data) : null}
      links={detailLinks(enabled)} runs={{
        ...screenProps(runs), ...page, items: runs.data?.data.items.map(runListItem) ?? [],
        nextCursor: runs.data?.meta.page?.next_cursor,
      }} />
  </>;
}

async function readRunEvents(path: string, params: Parameters<OpsGet>[1], signal?: AbortSignal) {
  const { data, meta } = await readOps<WeatherItems<Parameters<typeof eventView>[0]>>(opsQuery(path.slice(1), params), signal);
  const cursor = typeof params?.cursor === "string" ? params.cursor : null;
  return { data: { items: data.items.flatMap((row, index) => eventView(row, index, cursor)) }, meta };
}

function Run({ id, live, actionsEnabled, enabled }: ViewProps & { id: string }) {
  const base = opsPath("dagster", "runs", id);
  const query = useSnapshot<Parameters<typeof runView>[0]>(base);
  const [revoked, setRevoked] = useState(false);
  const allowed = enabled.has("logs") && !revoked && !isOpsAccessDenied(query.error);
  const { events, denied, refresh } = useOpsRunEvents({
    get: readRunEvents as OpsGet, runId: id, initialPageSize: 50, status: query.data?.data.run.status, allowed,
  });
  if (denied && !revoked) setRevoked(true);
  const state = useWeatherLive(base, query, live,
    [{ topic: "dagster.run", filter: { run_id: id } }, { topic: "dagster.step", filter: { run_id: id } }], refresh);
  const stall = useSnapshot<OpsStallEstimate>(base + "/stall");
  const actions = useOpsActions(actionsEnabled);
  const detail = query.data && !isOpsAccessDenied(query.error) ? runView(query.data.data) : undefined;
  return <>
    <LiveState live={live} state={state} />
    <RunDetail {...screenProps(query)} {...actions} data={projectOpsRunDetail(detail, allowed && !denied) ?? null} links={detailLinks(enabled)}
      stall={{ ...screenProps(stall), estimate: stall.data?.data ?? null, onRefresh: screenProps(stall).onRetry }}
      events={events} />
  </>;
}

function view(route: string[], props: ViewProps) {
  const [screen = "overview", kind, id] = route;
  if (screen === "dagster" && kind === "jobs" && id && route.length === 3) return <Job key={id} {...props} id={id} />;
  if (screen === "dagster" && kind === "runs" && id && route.length === 3) return <Run key={id} {...props} id={id} />;
  if (route.length === 2 && screen === "failures") return <Failure key={kind} {...props} id={kind} />;
  if (route.length === 2 && screen === "calls") return <WeatherCalls enabled={props.enabled} key={kind} callId={kind} />;
  if (route.length === 2 && screen === "timeline") return <WeatherTimeline enabled={props.enabled} key={kind} requestId={kind} />;
  if (route.length > 1) return <p>운영 화면을 찾을 수 없습니다.</p>;
  switch (screen) {
    case "overview": return <Overview {...props} />;
    case "dagster": return <Catalog {...props} />;
    case "failures": return <Failures {...props} />;
    case "schedules": return <Schedules {...props} />;
    case "datasets": return <Datasets {...props} />;
    case "resources": return <Resources />;
    case "calls": return <WeatherCalls enabled={props.enabled} />;
    case "timeline": return <WeatherRequestSearch />;
    case "logs": return <WeatherLogPanel live={props.live} enabled={props.enabled} />;
    default: return <p>운영 화면을 찾을 수 없습니다.</p>;
  }
}

function screenInfo(screen: string, detail?: string) {
  if (screen === "timeline") {
    return {
      capability: "logs",
      title: detail ? "요청 타임라인" : opsNavLabel("logs"),
      description: "같은 요청에서 발생한 호출, 로그와 운영 동작",
    };
  }
  const item = OPS_NAV_ITEMS.find(({ view }) => view === screen);
  if (!item) return { capability: null, title: "운영 콘솔" };
  return { capability: item.capability, title: opsNavLabel(item.view), description: descriptions[item.view] };
}

// 순서가 바뀌어도 같은 권한이면 현재 필터와 구독을 유지한다.
function sessionScope(data: OpsCapabilities | undefined) {
  return JSON.stringify([[...(data?.capabilities ?? [])].sort(), [...(data?.topics ?? [])].sort()]);
}

export function WeatherOpsConsole({ route, websocketUrl }: { route: string[]; websocketUrl: string | null }) {
  const { query: capabilities, advertised } = useWeatherOpsCapabilities();
  const { refetch } = capabilities;
  const enabled = new Set(advertised?.capabilities);
  const [screen = "overview", detail] = route;
  const { capability, title, description } = screenInfo(screen, detail);
  const allowed = capability !== null && enabled.has(capability)
    && (screen !== "calls" || !detail || enabled.has("logs"));
  const protectedView = capability === "logs" || capability === "calls" || capability === "resources";
  const scope = sessionScope(advertised);
  const verify = useCallback(async (signal: AbortSignal) => {
    const result = await refetch({ cancelRefetch: true });
    if (signal.aborted || !result.isSuccess || sessionScope(result.data.data) !== scope) return null;
    return scope;
  }, [refetch, scope]);
  const content = !advertised ? <OpsScreenFallback {...screenProps(capabilities)} slot="weather-ops" />
    : allowed ? view(route, {
      enabled, live: { enabled: enabled.has("live"), topics: advertised.topics ?? [], url: websocketUrl },
      actionsEnabled: (advertised.actions?.length ?? 0) > 0,
    }) : <p>이 환경에서 제공하지 않는 운영 화면입니다.</p>;
  return <OpsStatusProvider registry={weatherStatusRegistry}><AdminShell title={title} description={description}>
    <div className="grid min-w-0 gap-5">
      {protectedView && allowed
        ? <OpsSessionBoundary scopeKey={scope} verify={verify} subscribe={subscribeOpsSession}>{content}</OpsSessionBoundary>
        : content}
    </div>
  </AdminShell></OpsStatusProvider>;
}
