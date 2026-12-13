"use client";

import {
  createOpsActionStateStore, DagsterCatalog, DatasetFreshness, FailureInbox, FailureSignatureDetail,
  JobDetail, OPS_NAV_ITEMS, OpsLiveBadge, OpsNavigation, opsNavLabel, OpsOverview, OpsScreenFallback,
  OpsStatusProvider, opsStatusRegistry, ResourceBoard, RunDetail, ScheduleBoard,
  type FailureInboxFilters, type OpsActionHandlers, type OpsCapabilities,
  type OpsLiveResume, type OpsLiveSubscription, type OpsNavView, type OpsResources, type OpsStallEstimate, type OpsStatusRegistry,
} from "@kor-travel/ui/ops";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import Link from "next/link";
import { useEffect, useRef, useState } from "react";

import { AddressRefresh } from "@/components/address-refresh";
import { AdminShell } from "@/components/admin-shell";
import { WeatherCalls, WeatherLogs, WeatherRequestSearch, WeatherTimeline } from "@/components/weather-ops-explorers";
import { useWeatherLive, type WeatherLive } from "@/components/weather-ops-live";
import { checkOpsAction, opsHref, opsPath, opsQuery, readOps, submitOpsAction } from "@/lib/ops-client";
import {
  catalogView, datasetView, eventView, failureView, jobView,
  overviewView, runListItem, runView, scheduleView, type WeatherItems,
} from "@/lib/ops-weather-view";

const descriptions: Record<OpsNavView, string> = {
  overview: "정체 실행, 미확인 실패와 최근 운영 동작",
  dagster: "날씨 수집 작업과 주소 갱신",
  failures: "실패 서명별 발생 내역과 대응 상태",
  schedules: "날씨 수집 스케줄과 센서의 실행 주기 및 상태",
  datasets: "최근 수집 성공 시각과 수집 주기",
  resources: "호스트와 컨테이너 사용량, PostgreSQL 상태와 Dagster 실행 대기열",
  calls: "제공처별 호출과 인바운드 요청",
  logs: "시스템, 실행, 감사와 요청 기록",
};
const REQUEST_TRACE = "요청 추적";
const statusRegistry: OpsStatusRegistry = {
  ...opsStatusRegistry,
  get(domain, value) {
    const registered = value && Object.hasOwn(opsStatusRegistry.table[domain], value);
    return opsStatusRegistry.get(domain, registered ? value : null);
  },
};
const DAGSTER = ["dagster"];
const POSTGRES = ["postgres"];
const OVERVIEW_SOURCES = {
  open_signatures: POSTGRES, running_runs: DAGSTER, stalled_runs: DAGSTER,
  sla_exceeded_datasets: POSTGRES, recent_actions: POSTGRES,
};
const detailLinks = {
  job: (id: string) => opsHref("dagster", "jobs", id),
  run: (id: string) => opsHref("dagster", "runs", id),
  signature: (id: string) => opsHref("failures", id),
  call: (id: string) => opsHref("calls", id),
};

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

function useLiveSnapshot<T>(path: string, live: WeatherLive, watches: Watch[]) {
  const query = useSnapshot<T>(path);
  const client = useQueryClient();
  const meta = query.data?.meta;
  const subs = watches.map((watch) => ({
    ...watch, name: watch.topic, since: meta?.live_cursor, ledgerId: meta?.ledger_id,
  }));
  const pending = useRef(new Map<string, { path: string; resume: OpsLiveResume }>());
  const refreshTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => {
    if (refreshTimer.current !== null) clearTimeout(refreshTimer.current);
  }, []);
  useEffect(() => {
    if (!meta?.live_cursor) return;
    for (const [name, recovery] of pending.current) {
      if (recovery.path === path) recovery.resume(meta.live_cursor, meta.ledger_id);
      pending.current.delete(name);
    }
  }, [meta, path, query.dataUpdatedAt]);
  const state = useWeatherLive(live, subs, () => {
    if (refreshTimer.current !== null) return;
    refreshTimer.current = setTimeout(() => {
      refreshTimer.current = null;
      void client.invalidateQueries({ queryKey: ["weather-ops"], predicate: (entry) => entry.queryKey[1] !== "capabilities" },
        { cancelRefetch: false });
    }, 1000);
  }, (name, reason, resume) => {
    if (reason.startsWith("error:") && reason !== "error:UNAVAILABLE") return;
    pending.current.set(name, { path, resume });
    void query.refetch({ cancelRefetch: false });
  });
  return { query, state };
}

function LiveState({ live, state }: { live: WeatherLive; state: ReturnType<typeof useWeatherLive> }) {
  return live.enabled ? <OpsLiveBadge state={state.state} lastUpdatedAt={state.lastEventAt} /> : null;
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

type ViewProps = { live: WeatherLive; actionsEnabled: boolean };

function Overview({ live }: ViewProps) {
  const { query, state } = useLiveSnapshot<Parameters<typeof overviewView>[0]>("overview", live,
    [{ topic: "dagster.run" }, { topic: "failure.signature" }, { topic: "x.weather.sync" }, { topic: "action" }]);
  return <>
    <LiveState live={live} state={state} />
    <OpsOverview {...screenProps(query)} data={query.data ? overviewView(query.data.data) : null}
      cardSources={OVERVIEW_SOURCES} links={{
        ...detailLinks, failures: () => opsHref("failures"), datasets: () => opsHref("datasets"),
      }} />
  </>;
}

function Catalog({ live }: ViewProps) {
  const { query, state } = useLiveSnapshot<Parameters<typeof catalogView>[0]>("dagster/catalog", live, [{ topic: "dagster.run" }]);
  return <>
    <LiveState live={live} state={state} />
    <AddressRefresh />
    <DagsterCatalog {...screenProps(query)} data={query.data ? catalogView(query.data.data) : null}
      listSources={DAGSTER} links={detailLinks} />
  </>;
}

function Schedules({ live, actionsEnabled }: ViewProps) {
  const { query, state } = useLiveSnapshot<WeatherItems<Parameters<typeof scheduleView>[0]>>(
    "dagster/schedules", live, [{ topic: "dagster.run" }, { topic: "dagster.schedule" }, { topic: "dagster.sensor" }],
  );
  const actions = useOpsActions(actionsEnabled);
  return <>
    <LiveState live={live} state={state} />
    <ScheduleBoard {...screenProps(query)} {...actions}
      items={query.data?.data.items.map(scheduleView) ?? null} listSources={DAGSTER} links={detailLinks} />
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
  const query = useSnapshot<OpsResources>("resources");
  return <ResourceBoard {...screenProps(query)} data={query.data?.data} />;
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

function Failures({ live, actionsEnabled }: ViewProps) {
  const [filters, setFilters] = useState<FailureInboxFilters>({});
  const { cursor, ...page } = useCursor();
  const path = opsQuery("failures", { ...filters, cursor, page_size: page.pageSize });
  const { query, state } = useLiveSnapshot<WeatherItems<Parameters<typeof failureView>[0]>>(path, live, [{ topic: "failure.signature" }]);
  const actions = useOpsActions(actionsEnabled);
  return <>
    <LiveState live={live} state={state} />
    <FailureInbox {...screenProps(query)} {...actions} {...page} items={query.data?.data.items.map(failureView) ?? null}
      listSources={POSTGRES} filters={filters} onFiltersChange={(value) => { setFilters(value); page.onFirst(); }} links={detailLinks} />
  </>;
}

function Failure({ id, live, actionsEnabled }: ViewProps & { id: string }) {
  type Detail = { signature: Parameters<typeof failureView>[0]; occurrences: { run_id: string; job_key: string }[] };
  const { query, state } = useLiveSnapshot<Detail>(opsPath("failures", id), live, [{ topic: "failure.signature" }]);
  const actions = useOpsActions(actionsEnabled);
  return <>
    <LiveState live={live} state={state} />
    <FailureSignatureDetail {...screenProps(query)} {...actions}
      data={query.data ? failureView(query.data.data.signature) : null} links={detailLinks}>
      <ul>{query.data?.data.occurrences.map((item) => <li key={item.run_id}><Link href={detailLinks.run(item.run_id)}>{item.job_key}</Link></li>)}</ul>
    </FailureSignatureDetail>
  </>;
}

function Job({ id, live, actionsEnabled }: ViewProps & { id: string }) {
  const { query, state } = useLiveSnapshot<Parameters<typeof jobView>[0]>(opsPath("dagster", "jobs", id), live, [{ topic: "dagster.run" }]);
  const { cursor, ...page } = useCursor();
  const runs = useSnapshot<WeatherItems<Parameters<typeof runListItem>[0]>>(
    opsQuery("dagster/runs", { job_key: id, cursor, page_size: page.pageSize }),
  );
  const actions = useOpsActions(actionsEnabled);
  return <>
    <LiveState live={live} state={state} />
    <JobDetail {...screenProps(query)} {...actions} data={query.data ? jobView(query.data.data) : null}
      links={detailLinks} runs={{
        ...screenProps(runs), ...page, items: runs.data?.data.items.map(runListItem) ?? [],
        nextCursor: runs.data?.meta.page?.next_cursor,
      }} />
  </>;
}

function Run({ id, live, actionsEnabled }: ViewProps & { id: string }) {
  const base = opsPath("dagster", "runs", id);
  const { cursor, ...page } = useCursor();
  const [errorsOnly, setErrorsOnly] = useState(false);
  const [stepKey, setStepKey] = useState<string | null>(null);
  const { query, state } = useLiveSnapshot<Parameters<typeof runView>[0]>(base, live,
    [{ topic: "dagster.run", filter: { run_id: id } }, { topic: "dagster.step", filter: { run_id: id } }]);
  const events = useSnapshot<WeatherItems<Parameters<typeof eventView>[0]>>(
    opsQuery(base + "/events", { cursor, errors_only: errorsOnly, step_key: stepKey, page_size: page.pageSize }),
  );
  const stall = useSnapshot<OpsStallEstimate>(base + "/stall");
  const actions = useOpsActions(actionsEnabled);
  return <>
    <LiveState live={live} state={state} />
    <RunDetail {...screenProps(query)} {...actions} data={query.data ? runView(query.data.data) : null} links={detailLinks}
      stall={{ ...screenProps(stall), estimate: stall.data?.data ?? null, onRefresh: screenProps(stall).onRetry }}
      events={{
        ...screenProps(events), ...page,
        items: events.data?.data.items.flatMap((row, index) => eventView(row, index, cursor)) ?? [],
        nextCursor: events.data?.meta.page?.next_cursor,
        errorsOnly, onErrorsOnlyChange: (value) => { setErrorsOnly(value); page.onFirst(); },
        stepKey, onStepKeyChange: (value) => { setStepKey(value); page.onFirst(); },
      }} />
  </>;
}

function view(route: string[], props: ViewProps) {
  const [screen = "overview", kind, id] = route;
  if (screen === "dagster" && kind === "jobs" && id && route.length === 3) return <Job key={id} {...props} id={id} />;
  if (screen === "dagster" && kind === "runs" && id && route.length === 3) return <Run key={id} {...props} id={id} />;
  if (route.length === 2 && screen === "failures") return <Failure key={kind} {...props} id={kind} />;
  if (route.length === 2 && screen === "calls") return <WeatherCalls key={kind} callId={kind} />;
  if (route.length === 2 && screen === "timeline") return <WeatherTimeline key={kind} requestId={kind} />;
  if (route.length > 1) return <p>운영 화면을 찾을 수 없습니다.</p>;
  switch (screen) {
    case "overview": return <Overview {...props} />;
    case "dagster": return <Catalog {...props} />;
    case "failures": return <Failures {...props} />;
    case "schedules": return <Schedules {...props} />;
    case "datasets": return <Datasets {...props} />;
    case "resources": return <Resources />;
    case "calls": return <WeatherCalls />;
    case "timeline": return <WeatherRequestSearch />;
    case "logs": return <WeatherLogs live={props.live} />;
    default: return <p>운영 화면을 찾을 수 없습니다.</p>;
  }
}

function screenInfo(screen: string, detail?: string) {
  if (screen === "timeline") {
    return {
      capability: "calls",
      title: detail ? "요청 타임라인" : REQUEST_TRACE,
      description: "같은 요청에서 발생한 호출, 로그와 운영 동작",
    };
  }
  const item = OPS_NAV_ITEMS.find(({ view }) => view === screen);
  if (!item) return { capability: null, title: "운영 콘솔" };
  return { capability: item.capability, title: opsNavLabel(item.view), description: descriptions[item.view] };
}

export function WeatherOpsConsole({ route, websocketUrl }: { route: string[]; websocketUrl: string | null }) {
  const capabilities = useSnapshot<OpsCapabilities>("capabilities");
  const advertised = capabilities.data?.data;
  const enabled = new Set(advertised?.capabilities);
  const [screen = "overview", detail] = route;
  const { capability, title, description } = screenInfo(screen, detail);
  const allowed = capability !== null && enabled.has(capability);
  return <OpsStatusProvider registry={statusRegistry}><AdminShell title={title} description={description}>
    {advertised && <OpsNavigation
      capabilities={advertised.capabilities}
      hrefFor={(view) => opsHref(view)}
      active={screen}
      extensions={enabled.has("calls") ? [
        { href: opsHref("timeline"), label: REQUEST_TRACE, active: screen === "timeline" },
      ] : []}
      linkComponent={Link}
    />}
    <div className="grid min-w-0 gap-5">
      {!advertised ? <OpsScreenFallback {...screenProps(capabilities)} slot="weather-ops" />
        : allowed ? view(route, {
          live: { enabled: enabled.has("live"), topics: advertised.topics, url: websocketUrl },
          actionsEnabled: advertised.actions.length > 0,
        }) : <p>이 환경에서 제공하지 않는 운영 화면입니다.</p>}
    </div>
  </AdminShell></OpsStatusProvider>;
}
