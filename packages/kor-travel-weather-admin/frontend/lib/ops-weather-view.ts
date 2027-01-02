import { formatKst, opsStatusRegistry } from "@kor-travel/ui/ops";
import type {
  OpsActionOutcome, OpsAllowedAction, OpsCatalogJob, OpsDagsterCatalog, OpsDatasetItem,
  OpsFailureSignature, OpsJobDetail, OpsLogRecord, OpsRunDetail,
  OpsRunEvent, OpsRunListItem, OpsScheduleItem, OpsStatusRegistry, OpsStep,
} from "@kor-travel/ui/ops";

export const weatherStatusRegistry: OpsStatusRegistry = {
  ...opsStatusRegistry,
  get(domain, value) {
    // ui 1.6.0부터 앱 domain(`app:<이름>`)은 표에 없을 수 있다 — 없으면 미등록 값으로 본다.
    const entries = opsStatusRegistry.table[domain];
    const registered = value && entries !== undefined && Object.hasOwn(entries, value);
    return opsStatusRegistry.get(domain, registered ? value : null);
  },
};

export type WeatherItems<T> = { items: T[] };

export type RunItem = Omit<OpsRunListItem, "trigger" | "signature"> & {
  trigger_kind: string | null;
  trigger_name: string | null;
};

export function runListItem(item: RunItem): OpsRunListItem {
  return {
    ...item, signature: null,
    trigger: item.trigger_kind ? { kind: item.trigger_kind, name: item.trigger_name } : null,
  };
}

export type WeatherOverview = {
  open_signatures: number;
  running_runs: number;
  stalled_runs: number;
  stale_datasets: number;
  active_runs: RunItem[];
  stalled_run_items: RunItem[];
  recent_actions_scope: "all" | "own";
  recent_actions: Array<{
    action_id: string | null; actor: string; action: string;
    target_kind: string; target_id: string; at: string; result: OpsActionOutcome["result"] | null;
  }>;
};

export type WeatherCatalog = {
  locations: Array<Omit<OpsDagsterCatalog["locations"][number], "assets_stale" | "error_code" | "updated_at">>;
};

export function catalogView(value: WeatherCatalog): OpsDagsterCatalog {
  return { locations: value.locations.map((row) => ({ ...row, assets_stale: null, error_code: null, updated_at: null })) };
}

type WeatherJob = {
  job: OpsCatalogJob & { allowed_actions: OpsAllowedAction[] };
  trigger_counts_30d: Record<string, number>;
  signature_counts_30d: Record<string, number>;
  recent_runs: RunItem[];
  schedules: OpsJobDetail["policy"]["schedules"];
};

export function jobView(value: WeatherJob): OpsJobDetail {
  const { job } = value;
  return {
    job_key: job.job_key, name: job.name, location: job.job_key.split(":")[0],
    stats_7d: job.stats_7d, allowed_actions: job.allowed_actions, assets: [],
    policy: {
      concurrency_key: null, max_runtime_ms: null, retry: null, tags: {},
      schedules: value.schedules,
    },
    failure_causes: Object.entries(value.signature_counts_30d).map(([signature, count]) => ({ signature, count })),
    duration_trend: [...value.recent_runs].reverse(),
    trigger_distribution: Object.entries(value.trigger_counts_30d).map(([kind, count]) => ({ kind, count })),
  };
}

type WeatherRun = {
  run: RunItem;
  parent_run_id: string | null;
  tags: Record<string, string>;
  failure_reason: string | null;
  failure_message: string | null;
  steps: Array<Omit<OpsStep, "status" | "attempts"> & { status: string; attempts: number }>;
  signature: string | null;
  same_signature_count_30d: number | null;
  allowed_actions: OpsAllowedAction[];
};
const DAGSTER_STEP: Record<string, OpsStep["status"]> = {
  SUCCESS: "SUCCEEDED", FAILURE: "FAILED", IN_PROGRESS: "RUNNING",
};

export function runView(value: WeatherRun): OpsRunDetail {
  const { run } = value;
  return {
    run: {
      ...runListItem(run), tags: value.tags, parent_run_id: value.parent_run_id,
      created_at: null, root_run_id: null, process: null, attempt: null, max_runtime_ms: null,
      elapsed_ms: run.duration_ms ?? (run.started_at ? Math.max(0, Date.now() - Date.parse(run.started_at)) : null),
    },
    signature: value.signature, same_signature_count_30d: value.same_signature_count_30d,
    event_cursor: null, stall: null, allowed_actions: value.allowed_actions,
    steps: value.steps.map((step) => ({
      ...step, status: DAGSTER_STEP[step.status] ?? step.status as OpsStep["status"], attempts: [],
    })),
    failure: value.failure_reason ? {
      reason: value.failure_reason,
      chain: [
        { level: "run", code: value.failure_reason, at: run.ended_at },
        ...(value.failure_message ? [{ level: "exception" as const, class: "확인 불가", message: value.failure_message }] : []),
      ],
    } : null,
  };
}

type WeatherRunEvent = Pick<OpsRunEvent, "step_key" | "message" | "level"> & { at: string | null; event_type: string | null };

export function eventView(row: WeatherRunEvent, index: number, page: string | null): OpsRunEvent[] {
  if (!row.at) return [];
  return [{ ...row, at: row.at, event: row.event_type ?? "", log_id: (page ?? "first") + ":" + index }];
}

type WeatherSchedule = Omit<OpsScheduleItem, "holds" | "src_ver" | "last_tick"> & {
  last_tick: Omit<NonNullable<OpsScheduleItem["last_tick"]>, "error_code"> | null;
};
export function scheduleView(row: WeatherSchedule): OpsScheduleItem {
  return { ...row, holds: [], src_ver: "", last_tick: row.last_tick ? { ...row.last_tick, error_code: null } : null };
}

export type WeatherFailure = Omit<OpsFailureSignature, "reason" | "upstream"> & { reason: string | null };
export function failureView(row: WeatherFailure): OpsFailureSignature {
  return { ...row, upstream: null, reason: row.reason ?? "" };
}

export type WeatherLocationGroup = {
  state: "lost" | "delayed" | "dropped" | "unsupplied"; count: number;
  locations: { location_id: string; name: string; collected_at: string | null }[];
};
export type WeatherDataset = Omit<OpsDatasetItem, "actual" | "policy" | "flags" | "cooldown_until" | "quota" | "completeness"> & {
  policy: Omit<OpsDatasetItem["policy"], "revision">;
  flags: { partial: boolean; skipped: boolean };
  actual: Omit<OpsDatasetItem["actual"], "observed_interval_p50_ms"> & {
    last_update_at: string | null;
    latest_status: string | null;
  };
  /** 지점마다 받은 시각으로 센 지연. 지점별로 세지 않는 자료는 null이고, 이전 API에는 없다. */
  locations?: {
    status: "ok" | "counting" | "unknown"; total: number | null; delayed: number | null; lost: number | null;
    /** 아래 셋은 이전 API에는 없다. 없거나 null이면 모름이다. */
    unsupplied?: number | null; received?: number | null; shrunk?: boolean | null;
    groups?: WeatherLocationGroup[];
  } | null;
};

export type WeatherDatasets = WeatherItems<WeatherDataset> & {
  /** 보이는 지점 수 가운데 가장 먼저 센 때. 자료마다 따로 세고 경보와 같은 값이다. 이전 API에는 없다. */
  locations_counted_at?: string | null;
};

const countStatuses = ({ items }: WeatherDatasets) => new Set(items.flatMap(({ locations }) => locations ? [locations.status] : []));
/** 센 값이 아직 없는 자료를 서버가 세는 중인가. */
export const countingLocations = (data: WeatherDatasets) => countStatuses(data).has("counting");

/** 지점 수가 언제 센 값인지. 세지 못했거나 세는 중이면 그것을 먼저 말한다. 이전 API면 null이다. */
export function locationCountText(data: WeatherDatasets): string | null {
  const statuses = countStatuses(data);
  if (statuses.size === 0 || data.locations_counted_at === undefined) return null;
  const at = formatKst(data.locations_counted_at);
  if (statuses.has("ok") && !statuses.has("counting")) {
    return at && `지점 수는 ${at} 이후에 센 값입니다.` + (statuses.has("unknown") ? " \"모름\"인 자료는 최근에 세지 못했습니다." : "");
  }
  return (statuses.has("counting") ? "지점 수를 세는 중입니다." : "지점 수를 세지 못했습니다.")
    + (at ? ` 마지막으로 센 때는 ${at}입니다.` : "");
}

const count = (value: number) => value.toLocaleString("ko-KR");

/** "지연 3 · 끊김 100 / 1,000곳 · 원천 미제공 5". 크게 줄었으면 지금 받은 수도 붙인다. 끊긴 곳과 원천이 주지 않는 곳은 있을 때만 붙인다. 세지 않는 자료는 null("—"), 아직 센 값이 없으면 "세는 중", 읽지 못했으면 "모름"이다. */
export function delayedLocations({ locations }: Pick<WeatherDataset, "locations">): string | null {
  if (locations === null) return null;
  if (locations?.status === "counting") return "세는 중";
  if (locations === undefined || locations.total === null || locations.delayed === null || locations.lost === null) return "모름";
  const unsupplied = locations.unsupplied ? " · 원천\u00a0미제공\u00a0" + count(locations.unsupplied) : "";
  if (locations.total === 0) return "받은 곳 없음" + unsupplied;
  const lost = locations.lost > 0 ? " · 끊김\u00a0" + count(locations.lost) : "";
  return "지연\u00a0" + count(locations.delayed) + lost + "\u00a0/\u00a0" + count(locations.total) + "곳" + unsupplied
    + (locations.shrunk && locations.received != null ? " · 지금\u00a0받은\u00a0곳\u00a0" + count(locations.received) : "");
}

export const locationStateLabels: Record<WeatherLocationGroup["state"], string> = {
  lost: "끊김", delayed: "지연", dropped: "최근 회차에 없음", unsupplied: "원천 미제공",
};
/** 세 낱말의 뜻. 표를 읽는 사람이 다른 문서를 찾지 않게 한 줄로 적는다. */
export const locationStateHelp =
  "지연은 늦었지만 값이 있는 곳, 끊김은 만료해 값이 없는 곳, 원천 미제공은 원천이 주지 않거나 결측만 주는 곳과 만료 시간의 세 배 넘게 받지 못한 곳입니다. 최근 회차에 없음은 아직 늦지 않았지만 마지막 회차에서 빠진 곳입니다.";

/** 제때 받지 못한 지점이 있는 데이터셋. */
export function locationChecks(items: readonly WeatherDataset[]) {
  return items.flatMap(({ dataset_key, label, locations }) => locations?.groups?.length ? [{
    key: dataset_key, label, groups: locations.groups,
    summary: locations.groups.map(({ state, count: n }) => locationStateLabels[state] + "\u00a0" + count(n)).join(" · "),
  }] : []);
}

/** 실행은 성공했어도 받은 지점이 크게 줄어든 데이터셋. 폭과 상관없이 표 위에 알린다. */
export function shrunkDatasets(items: readonly Pick<WeatherDataset, "label" | "locations">[]): string[] {
  return items.flatMap(({ label, locations }) => {
    if (!locations?.shrunk || locations.total === null || locations.received == null) return [];
    const expected = locations.total + (locations.unsupplied ?? 0);
    return [`${label}: 받은 적 있는 ${count(expected)}곳 가운데 지금 ${count(locations.received)}곳`];
  });
}

/** 공용 표는 앱이 더한 열을 상태 앞에 둔다. 좁은 폭에서는 상태가 가려지므로 넓을 때만 더한다. */
export function datasetView({ locations, ...row }: WeatherDataset, wide: boolean): OpsDatasetItem {
  return {
    ...row, policy: { ...row.policy, revision: 0 },
    dimensions: wide ? [{ key: "delayed_locations", label: "지연 지점", value: delayedLocations({ locations }) }] : [],
    actual: { ...row.actual, observed_interval_p50_ms: null },
    flags: { cooldown: false, quarantined: false, quota_exhausted: false },
    cooldown_until: null, quota: null, completeness: null,
  };
}

type WeatherLog = Omit<OpsLogRecord, "message" | "level"> & {
  message?: string; level?: OpsLogRecord["level"]; kind?: string;
  method?: string; route?: string; status?: number; action?: string; result?: string;
};
export function logView(row: WeatherLog): OpsLogRecord {
  const summary = [row.action, row.result, row.method, row.route, row.status, row.kind].filter(Boolean).join(" ");
  return { ...row, message: row.message ?? summary, level: row.level ?? "INFO" };
}
