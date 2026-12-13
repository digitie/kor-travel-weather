import {
  formatKst, redactText, toKstDate,
  type OpsDashboardProps, type OpsEnvelope, type OpsMeta, type OpsSourceStatus,
} from "@kor-travel/ui/ops";

import { opsHref } from "@/lib/ops-client";
import { weatherStatusRegistry } from "@/lib/ops-weather-view";
import type {
  RunItem, WeatherCatalog, WeatherDataset, WeatherFailure, WeatherItems, WeatherOverview,
} from "@/lib/ops-weather-view";

type Snapshot<T> = OpsEnvelope<T> | null;
export type DashboardData = {
  overview: OpsEnvelope<WeatherOverview>;
  // 권한이 있으면 카탈로그 응답을 기다리지 않고 개요의 실행 자료를 표시한다.
  dagster?: { catalog: Snapshot<WeatherCatalog> | undefined };
  failures?: Snapshot<WeatherItems<WeatherFailure>>;
  datasets?: Snapshot<WeatherItems<WeatherDataset>>;
};

export function sourceAvailable(meta: OpsMeta, name: string) {
  const source = meta.sources?.find((source) => source.name === name);
  return source?.status === "ok" || source?.status === "stale";
}

// 같은 DB라도 개요·실패·신선도 조회는 각각 실패할 수 있다.
function scopedSource(meta: OpsMeta | undefined, name: string, label: string): OpsSourceStatus[] {
  const source = meta?.sources?.find((item) => item.name === name);
  return source ? [{ ...source, name: label }] : [];
}

function count(value: number | undefined) {
  return value !== undefined && Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function runRow(run: RunItem, at: number | undefined, stalled: boolean) {
  const start = toKstDate(run.started_at)?.getTime();
  return {
    id: run.run_id, job: run.job_key, at: run.started_at,
    href: opsHref("dagster", "runs", run.run_id),
    elapsedMs: at != null && start != null && start <= at ? at - start : null,
    status: weatherStatusRegistry.get("run", stalled ? "STALLED" : run.status),
  };
}

function activity({ data, meta }: OpsEnvelope<WeatherOverview>, search: string) {
  const available = sourceAvailable(meta, "dagster");
  const rows = available ? data.active_runs : undefined;
  const total = available ? count(data.running_runs) : null;
  const complete = total !== null && rows?.length === total;
  const stalled = new Set(data.stalled_run_items?.map((item) => item.run_id));
  const query = search.trim().toLowerCase();
  const at = toKstDate(meta.generated_at)?.getTime();
  const runs = rows?.filter((row) => [row.job_key, row.run_id].some((v) => v.toLowerCase().includes(query)))
    .map((row) => runRow(row, at, stalled.has(row.run_id))) ?? null;
  const scope = complete ? "활성 실행 " + total + "건"
    : "활성 실행 표본 " + (rows?.length ?? 0) + "건 / 전체 " + (total === null ? "미확인" : total + "건");
  const capped = meta.sources?.some((item) => item.name === "dagster" && item.reason === "DAGSTER_ACTIVE_LIMIT");
  function metric(status: "STARTED" | "QUEUED") {
    const n = rows?.filter((row) => row.status === status).length;
    return {
      value: complete ? n ?? null : n ? "최소 " + n : null,
      note: (status === "STARTED" ? "진행 중" : "대기 중") + (complete ? " · 날씨" : " · 표본 기준, 전체 미확인"),
    };
  }
  return {
    runs: !complete && !rows?.length ? null : runs,
    runLabel: capped ? "활성 실행 · 조회 한도 초과로 전체 미확인"
      : rows ? scope + (query ? " · 검색 결과" : "") : "활성 실행",
    refreshLabel: "30초마다 조회",
    summary: { running: metric("STARTED"), queued: metric("QUEUED") },
  };
}

function failureSummary(snapshot: Snapshot<WeatherItems<WeatherFailure>>) {
  const rows = snapshot && sourceAvailable(snapshot.meta, "postgres") ? snapshot.data.items : undefined;
  // 원인별 최근 24시간 발생 수는 상태와 무관하다. 다음 페이지가 남으면 하한만 표시한다.
  const page = snapshot?.meta.page;
  const complete = page != null && !page.next_cursor;
  const total = rows?.every((row) => count(row.count_24h) !== null)
    ? rows.reduce((sum, row) => sum + row.count_24h, 0) : null;
  const value = complete ? total : total ? "최소 " + total : null;
  return {
    failed24h: {
      value, href: opsHref("failures"), warning: total !== null && total > 0,
      note: total === null ? "확인 불가" : complete ? "원인별 발생 합계 · 수동 취소 제외"
        : "원인 " + rows?.length + "개 표본 · 수동 취소 제외, 전체 미확인",
    },
    failureLabel: "최근 실패 원인 · 최대 10개",
    failuresHref: opsHref("failures"),
    failures: rows?.slice(0, 10).map((row) => ({
      id: row.signature, at: row.last_seen_at,
      job: row.job_keys.join(", ") || "작업 미확인", href: opsHref("failures", row.signature),
      reason: row.sample_message ? redactText(row.sample_message) : null,
      repeats: count(row.count_24h) === null ? undefined : row.count_24h + "회 / 24시간",
      status: weatherStatusRegistry.get("alert", row.state),
    })) ?? null,
  };
}

function datasetNotices(snapshot: Snapshot<WeatherItems<WeatherDataset>>) {
  if (!snapshot || !sourceAvailable(snapshot.meta, "postgres") || !Array.isArray(snapshot.data.items)) return undefined;
  const warnings = snapshot.data.items.filter((item) =>
    item.flags.partial || (item.actual.latest_status === "success" && item.state === "stale"),
  );
  const notices = warnings.slice(0, 5).map((item) => {
    const update = formatKst(item.actual.last_update_at);
    const success = formatKst(item.actual.last_success_at);
    return item.label + (item.flags.partial ? " 부분 수집" : " 수집 성공 후 신선도 위반")
      + " · 최근 갱신 " + (update ? update + " KST" : "미확인")
      + " · 전체 성공 " + (success ? success + " KST" : "미확인");
  });
  const rest = warnings.length - notices.length;
  if (rest > 0) notices.push("경고 " + warnings.length + "건 중 5건 표시 · 나머지 " + rest + "건은 데이터셋 신선도에서 확인");
  return notices;
}

function appStatus(snapshot: Snapshot<WeatherCatalog>) {
  if (!snapshot || !sourceAvailable(snapshot.meta, "dagster")) return null;
  const location = snapshot.data.locations?.[0];
  if (!location) return null;
  return {
    name: "날씨 · Dagster 코드 위치", location: location.name,
    status: weatherStatusRegistry.get("location", location.load_status),
    schedules: location.schedule_count?.toString(), sensors: location.sensor_count?.toString(),
    jobs: location.jobs?.length, href: opsHref("dagster"),
  };
}

export function weatherDashboard(data: DashboardData, search: string): OpsDashboardProps {
  const { overview, dagster, failures, datasets } = data;
  const catalog = dagster?.catalog;
  const props: OpsDashboardProps = {
    meta: {
      ...overview.meta,
      sources: [
        ...(overview.meta.sources ?? []),
        ...scopedSource(catalog?.meta, "dagster", "카탈로그"),
        ...scopedSource(failures?.meta, "postgres", "실패 알림"),
        ...scopedSource(datasets?.meta, "postgres", "데이터셋"),
      ],
    },
    sources: {
      running: ["dagster"], queued: ["dagster"], runs: ["dagster"], app: ["카탈로그"],
      failed24h: ["실패 알림"], failures: ["실패 알림"], stale: ["postgres"], notices: ["데이터셋"],
    },
    ...(dagster ? activity(overview, search) : { summary: {} }),
    app: catalog === undefined ? undefined : appStatus(catalog),
  };
  if (failures !== undefined) {
    const { failed24h, ...table } = failureSummary(failures);
    props.summary.failed24h = failed24h;
    Object.assign(props, table);
  }
  if (datasets !== undefined) {
    const stale = sourceAvailable(overview.meta, "postgres") ? count(overview.data.stale_datasets) : null;
    props.notices = datasetNotices(datasets);
    // 개요 집계가 0이어도 상세 조회가 실패하면 부분 수집 여부는 알 수 없다.
    const missing = props.notices === undefined;
    props.summary.stale = {
      value: missing && stale === 0 ? null : stale,
      note: missing ? "데이터셋 상세 조회 불가 · 부분 수집 여부 미확인"
        : stale === null ? "집계 확인 불가" : "기한 초과와 수집 실패 포함",
      warning: missing || (stale !== null && stale > 0), href: opsHref("datasets"),
    };
  }
  return props;
}
