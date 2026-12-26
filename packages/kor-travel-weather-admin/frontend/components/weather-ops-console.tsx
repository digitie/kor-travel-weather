"use client";

import {
  createOpsActionStateStore, DagsterCatalog, DatasetFreshness, FailureInbox, FailureSignatureDetail, formatKst,
  JobDetail, OPS_COLLECTIONS_LABEL, OPS_NAV_ITEMS, OpsLiveBadge, OpsLiveRejection, opsNavLabel, OpsScreenFallback,
  OpsSessionBoundary, OpsStatusProvider, OpsResourceScreen, RunDetail, ScheduleBoard,
  type OpsActionHandlers, type OpsAllowedAction, opsCapabilitiesKey,
  isOpsAccessDenied, projectOpsRunDetail, useOpsRunEvents, useOpsScreenLive,
  type OpsGet, type OpsLiveSubscription, type OpsNavView, type OpsResources, type OpsStallEstimate,
} from "@kor-travel/ui/ops";
import { useOpsFailurePaging } from "@kor-travel/ui/ops-failure-paging";
import { RefreshButton } from "@kor-travel/ui/refresh-button";
import { useMediaQuery } from "@kor-travel/ui/use-media-query";
import { QueryClient, QueryClientProvider, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dynamic from "next/dynamic";
import Link from "next/link";
import { useCallback, useEffect, useState, type ReactNode } from "react";

import { AddressRefresh } from "@/components/address-refresh";
import { AdminShell } from "@/components/admin-shell";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { WeatherDashboard } from "@/components/weather-dashboard";
import { failureText } from "@/lib/error-text";
import { useWeatherOpsCapabilities } from "@/lib/ops-menu";
import { WeatherLogPanel } from "@/components/weather-log-panel";
import { WeatherCalls, WeatherRequestSearch, WeatherTimeline } from "@/components/weather-ops-explorers";
import { weatherConnection, type WeatherLive } from "@/components/weather-ops-live";
import {
  checkOpsAction, opsHref, opsPath, opsQuery, readOps, submitOpsAction, subscribeOpsSession, weatherReaders,
} from "@/lib/ops-client";
import {
  catalogView, countingLocations, datasetView, eventView, failureView, jobView, locationChecks, locationCountText, locationStateHelp, locationStateLabels, shrunkDatasets,
  type WeatherDatasets, type WeatherOverview, runListItem, runView, scheduleView, type WeatherItems, weatherStatusRegistry,
} from "@/lib/ops-weather-view";

const descriptions: Record<OpsNavView, string> = {
  overview: "활성 실행, 실패, 데이터셋 신선도와 최근 동작",
  dagster: "날씨 수집 작업과 주소 갱신",
  failures: "실패 서명별 발생 내역과 대응 상태",
  schedules: "날씨 수집 스케줄과 센서의 실행 주기 및 상태",
  datasets: "최근 수집 성공 시각과 수집 주기",
  resources: "호스트와 컨테이너 사용량, PostgreSQL 상태와 Dagster 실행 대기열",
  calls: "제공처별 호출과 인바운드 요청",
  logs: "시스템, 실행, 감사와 요청 기록",
};
// 부하 화면의 차트가 크므로 수집 화면을 열 때만 받는다.
const OpsCollectionsScreen = dynamic(
  () => import("@kor-travel/ui/ops-collections").then(module => module.OpsCollectionsScreen),
  { ssr: false, loading: () => <OpsScreenFallback loading slot="weather-collections" /> },
);
const COLLECTIONS = {
  list: opsHref("collections"), load: opsHref("collections", "load"),
  detail: (schedule: string) => opsHref("collections", schedule),
};
const collectionActions = { run: submitOpsAction, checkStatus: checkOpsAction };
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

function useSnapshot<T>(path: string, soon?: (data: T) => boolean) {
  return useQuery({
    queryKey: ["weather-ops", path],
    queryFn: ({ signal }) => readOps<T>(path, signal),
    retry: false,
    refetchInterval: ({ state }) => state.data && soon?.(state.data.data) ? 2_000 : 30_000,
  });
}

function screenProps<T>(snapshot: ReturnType<typeof useSnapshot<T>>) {
  return {
    meta: snapshot.data?.meta,
    loading: snapshot.isPending,
    error: snapshot.isError ? failureText("운영 정보를 읽지 못했습니다.", snapshot.error) : undefined,
    onRetry: () => { void snapshot.refetch(); },
  };
}

type Watch = Pick<OpsLiveSubscription, "topic" | "filter">;

function useWeatherLive<T>(path: string, query: ReturnType<typeof useSnapshot<T>>, live: WeatherLive, watches: Watch[], refresh?: () => void) {
  const client = useQueryClient();
  const topics = watches.filter(watch => live.topics.has(watch.topic)).map(watch => ({ ...watch, name: watch.topic }));
  const connection = weatherConnection(live);
  return useOpsScreenLive(connection, {
    onDenied: connection.onDenied,
    enabled: live.enabled && topics.length > 0 && !isOpsAccessDenied(query.error),
    topics, meta: query.data?.meta,
    async refetch() {
      refresh?.();
      // 작업의 실행 목록과 정체 추정 등 같은 화면에서 읽은 보조 쿼리도 갱신한다.
      void client.invalidateQueries({ queryKey: ["weather-ops"], predicate: entry =>
        entry.queryKey[1] !== path },
      { cancelRefetch: false });
      const next = await query.refetch({ cancelRefetch: true });
      return next.isSuccess ? next.data.meta : null;
    },
  });
}

function useLiveSnapshot<T>(path: string, live: WeatherLive, watches: Watch[], soon?: (data: T) => boolean) {
  const query = useSnapshot<T>(path, soon);
  return { query, state: useWeatherLive(path, query, live, watches) };
}

function LiveState({ live, state }: { live: WeatherLive; state: ReturnType<typeof useWeatherLive> }) {
  return live.enabled ? <>
    <OpsLiveBadge state={state.state} lastUpdatedAt={state.lastEventAt} />
    <OpsLiveRejection reason={state.rejected} retry={state.retry} />
  </> : null;
}

function useOpsActions(grants: ReadonlySet<string>) {
  const client = useQueryClient();
  const [store] = useState(createOpsActionStateStore);
  const handlers: OpsActionHandlers = {
    run: intent => grants.has(intent.action)
      ? submitOpsAction(intent)
      : Promise.resolve({ result: "rejected", httpStatus: 403, reason_code: "FORBIDDEN" }),
    checkStatus: checkOpsAction,
    onResult: (response) => {
      if (response.result === "accepted" || response.result === "unchanged") {
        void client.invalidateQueries({ queryKey: ["weather-ops"] });
      }
    },
  };
  return { actions: grants.size ? handlers : undefined, actionStore: store };
}

type ViewProps = { live: WeatherLive; grants: ReadonlySet<string>; enabled: ReadonlySet<string> };

function permitted<T extends { allowed_actions: OpsAllowedAction[] }>(item: T, grants: ReadonlySet<string>): T {
  return { ...item, allowed_actions: (item.allowed_actions ?? []).filter(entry => grants.has(entry.action)) };
}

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

function Schedules({ live, grants, enabled }: ViewProps) {
  const { query, state } = useLiveSnapshot<WeatherItems<Parameters<typeof scheduleView>[0]>>(
    "dagster/schedules", live, [{ topic: "dagster.run" }, { topic: "dagster.schedule" }, { topic: "dagster.sensor" }],
  );
  const actions = useOpsActions(grants);
  return <>
    <LiveState live={live} state={state} />
    <ScheduleBoard {...screenProps(query)} {...actions}
      items={query.data?.data.items.map(item => permitted(scheduleView(item), grants)) ?? null} listSources={DAGSTER} links={detailLinks(enabled)} />
  </>;
}

function Datasets({ live }: ViewProps) {
  const { query, state } = useLiveSnapshot<WeatherDatasets>("datasets", live, [{ topic: "x.weather.sync" }], countingLocations);
  const client = useQueryClient();
  const recount = useMutation({
    mutationFn: () => readOps<WeatherDatasets>(opsQuery("datasets", { refresh: true })),
    onSuccess: async (snapshot) => {
      // 먼저 떠난 조회가 앞서 센 값으로 덮지 않게 한다.
      await client.cancelQueries({ queryKey: ["weather-ops", "datasets"], exact: true });
      client.setQueryData(["weather-ops", "datasets"], snapshot);
    },
  });
  const counted = query.data ? locationCountText(query.data.data) : null;
  const wide = useMediaQuery("(min-width: 640px)");
  const items = query.data?.data.items ?? [];
  const shrunk = shrunkDatasets(items);
  const checks = locationChecks(items);
  return <>
    <LiveState live={live} state={state} />
    {wide && <p className="text-sm text-muted-foreground">
      상태는 데이터셋을 마지막으로 수집한 시각으로, 지연 지점은 지점마다 받은 시각으로 판단합니다. {locationStateHelp}
    </p>}
    {counted && <div className="flex flex-wrap items-center gap-2 text-sm">
      <p role="status">{counted}</p>
      <RefreshButton busy={recount.isPending} onClick={() => recount.mutate()} />
      {recount.isError && <p role="alert">{failureText("지점 수를 다시 세지 못했습니다.", recount.error)}</p>}
    </div>}
    {shrunk.length > 0 && <Alert variant="warning">
      <AlertTitle>받은 지점이 크게 줄었습니다</AlertTitle>
      <AlertDescription>
        <ul>{shrunk.map((text) => <li key={text}>{text}</li>)}</ul>
        <p>상태가 신선이면 원천 응답에서 빠진 지점을, SLA 초과나 실패면 수집 실행을 먼저 확인하세요. 어느 지점인지는 표 아래에 있습니다.</p>
      </AlertDescription>
    </Alert>}
    <DatasetFreshness {...screenProps(query)} items={query.data?.data.items.map(item => datasetView(item, wide)) ?? null} listSources={POSTGRES} />
    {checks.length > 0 && <section aria-labelledby="location-checks" className="flex flex-col gap-2">
      <h2 id="location-checks" className="text-base font-semibold">제때 받지 못한 지점</h2>
      {!wide && <p className="text-sm text-muted-foreground">{locationStateHelp}</p>}
      {checks.map((dataset) => <details key={dataset.key} className="rounded-md border px-3 py-2 text-sm">
        <summary className="cursor-pointer"><strong>{dataset.label}</strong> {dataset.summary}</summary>
        {dataset.groups.map((group) => <div key={group.state} className="mt-3">
          <h3 className="font-medium">
            {locationStateLabels[group.state]} {group.count.toLocaleString("ko-KR")}곳
            {group.count > group.locations.length && ` 가운데 오래된 ${group.locations.length}곳`}
          </h3>
          <ul className="mt-1 divide-y">
            {group.locations.map((location) => <li key={location.location_id} className="flex flex-wrap justify-between gap-x-4 py-1">
              <span>{location.name}</span>
              <span className="text-muted-foreground">마지막 수신 {formatKst(location.collected_at)}</span>
            </li>)}
          </ul>
        </div>)}
      </details>)}
    </section>}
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

function Failures({ live, grants, enabled }: ViewProps) {
  const { cursor, ...page } = useOpsFailurePaging();
  const path = opsQuery("failures", { ...page.filters, cursor, page_size: page.pageSize });
  const { query, state } = useLiveSnapshot<WeatherItems<Parameters<typeof failureView>[0]>>(path, live, [{ topic: "failure.signature" }]);
  const actions = useOpsActions(grants);
  return <>
    <LiveState live={live} state={state} />
    <FailureInbox {...screenProps(query)} {...actions} {...page} items={query.data?.data.items.map(item => permitted(failureView(item), grants)) ?? null}
      listSources={POSTGRES} links={detailLinks(enabled)} />
  </>;
}

function Failure({ id, live, grants, enabled }: ViewProps & { id: string }) {
  const links = detailLinks(enabled);
  type Detail = { signature: Parameters<typeof failureView>[0]; occurrences: { run_id: string; job_key: string }[] };
  const { query, state } = useLiveSnapshot<Detail>(opsPath("failures", id), live, [{ topic: "failure.signature" }]);
  const actions = useOpsActions(grants);
  return <>
    <LiveState live={live} state={state} />
    <FailureSignatureDetail {...screenProps(query)} {...actions}
      data={query.data ? permitted(failureView(query.data.data.signature), grants) : null} links={links}>
      <ul>{query.data?.data.occurrences.map((item) => <li key={item.run_id}>
        {links.run ? <Link href={links.run(item.run_id)}>{item.job_key}</Link> : item.job_key}
      </li>)}</ul>
    </FailureSignatureDetail>
  </>;
}

function Job({ id, live, grants, enabled }: ViewProps & { id: string }) {
  const { query, state } = useLiveSnapshot<Parameters<typeof jobView>[0]>(opsPath("dagster", "jobs", id), live, [{ topic: "dagster.run" }]);
  const { cursor, ...page } = useCursor();
  const runs = useSnapshot<WeatherItems<Parameters<typeof runListItem>[0]>>(
    opsQuery("dagster/runs", { job_key: id, cursor, page_size: page.pageSize }),
  );
  const actions = useOpsActions(grants);
  return <>
    <LiveState live={live} state={state} />
    <JobDetail {...screenProps(query)} {...actions} data={query.data ? permitted(jobView(query.data.data), grants) : null}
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

function Run({ id, live, grants, enabled }: ViewProps & { id: string }) {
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
  const actions = useOpsActions(grants);
  const detail = query.data && !isOpsAccessDenied(query.error) ? permitted(runView(query.data.data), grants) : undefined;
  return <>
    <LiveState live={live} state={state} />
    <RunDetail {...screenProps(query)} {...actions} data={projectOpsRunDetail(detail, allowed && !denied) ?? null} links={detailLinks(enabled)}
      stall={{ ...screenProps(stall), estimate: stall.data?.data ?? null, onRefresh: screenProps(stall).onRetry }}
      events={events} />
  </>;
}

function Collections({ schedule, grants }: { schedule?: string; grants: ReadonlySet<string> }) {
  return <OpsCollectionsScreen read={weatherReaders.read} links={COLLECTIONS}
    actions={grants.has("schedule.set_cron") ? collectionActions : undefined}
    view={schedule === undefined ? { name: "list" } : schedule === "load" ? { name: "load" } : { name: "detail", schedule }} />;
}

function view(route: string[], props: ViewProps) {
  const [screen = "overview", kind, id] = route;
  if (screen === "collections" && route.length <= 2) return <Collections key={kind} schedule={kind} grants={props.grants} />;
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
  if (screen === "collections") {
    return { capability: "dagster", title: OPS_COLLECTIONS_LABEL, description: "수집마다 받는 것과 주기, 서버에 준 부하" };
  }
  const item = OPS_NAV_ITEMS.find(({ view }) => view === screen);
  if (!item) return { capability: null, title: "운영 콘솔" };
  return { capability: item.capability, title: opsNavLabel(item.view), description: descriptions[item.view] };
}

// 검증된 세션마다 독립된 캐시를 둔다. 같은 경로·권한으로 돌아와도 이전 조회를 재사용하지 않는다.
function SessionSnapshots({ children }: { children: ReactNode }) {
  const [client] = useState(() => new QueryClient({
    defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false, gcTime: 0 } },
  }));
  useEffect(() => () => client.clear(), [client]);
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>;
}

export function WeatherOpsConsole({ route, websocketUrl }: { route: string[]; websocketUrl: string | null }) {
  const { query: capabilities, advertised } = useWeatherOpsCapabilities();
  const { refetch, error: capabilityError } = capabilities;
  const enabled = new Set(advertised?.capabilities);
  const [screen = "overview", detail] = route;
  const { capability, title, description } = screenInfo(screen, detail);
  const allowed = capability !== null && enabled.has(capability)
    && (screen !== "calls" || !detail || enabled.has("logs"));
  const scope = opsCapabilitiesKey(advertised);
  const verify = useCallback(async (signal: AbortSignal) => {
    const result = await refetch({ cancelRefetch: true });
    if (signal.aborted || !result.isSuccess || !result.data || opsCapabilitiesKey(result.data.data) !== scope) return null;
    return scope;
  }, [refetch, scope]);
  const content = capabilities.data === null
    ? <OpsScreenFallback slot="weather-ops" error={failureText("세션 또는 권한을 확인할 수 없습니다.", capabilityError)} onRetry={() => void refetch()} />
    : !advertised ? <OpsScreenFallback {...screenProps(capabilities)} slot="weather-ops" />
    : allowed ? view(route, {
      enabled, live: { enabled: enabled.has("live"), topics: new Set(advertised.topics), url: websocketUrl },
      grants: new Set(advertised.actions),
    }) : <p>이 환경에서 제공하지 않는 운영 화면입니다.</p>;
  return <OpsStatusProvider registry={weatherStatusRegistry}><AdminShell title={title} description={description}>
    <div className="grid min-w-0 gap-5">
      {allowed
        ? <OpsSessionBoundary scopeKey={scope} verify={verify} subscribe={subscribeOpsSession}>
          <SessionSnapshots>{content}</SessionSnapshots>
        </OpsSessionBoundary>
        : content}
    </div>
  </AdminShell></OpsStatusProvider>;
}
