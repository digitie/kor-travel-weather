import type {
  OpsActionOutcome, OpsAllowedAction, OpsCatalogJob, OpsDagsterCatalog, OpsDatasetItem,
  OpsFailureSignature, OpsJobDetail, OpsLogRecord, OpsOverviewData, OpsRunDetail,
  OpsRunEvent, OpsRunListItem, OpsScheduleItem, OpsStep,
} from "@kor-travel/ui/ops";

export type WeatherItems<T> = { items: T[] };

type RunItem = Omit<OpsRunListItem, "trigger" | "signature"> & {
  trigger_kind: string | null;
  trigger_name: string | null;
};

export function runListItem(item: RunItem): OpsRunListItem {
  return {
    ...item, signature: null,
    trigger: item.trigger_kind ? { kind: item.trigger_kind, name: item.trigger_name } : null,
  };
}

type WeatherOverview = {
  open_signatures: number;
  running_runs: number;
  stalled_runs: number;
  stale_datasets: number;
  active_runs: RunItem[];
  stalled_run_items: RunItem[];
  recent_actions: Array<{
    action_id: string | null; actor: string; action: string;
    target_kind: string; target_id: string; at: string; result: OpsActionOutcome["result"] | null;
  }>;
};

export function overviewView(value: WeatherOverview): OpsOverviewData {
  const run = (row: RunItem) => ({
    ...row,
    elapsed_ms: row.started_at ? Math.max(0, Date.now() - Date.parse(row.started_at)) : null,
  });
  return {
    provided: ["open_signatures", "running_runs", "stalled_runs", "sla_exceeded_datasets", "recent_actions"],
    open_signatures: { count: value.open_signatures, items: [] },
    running_runs: { count: value.running_runs, items: value.active_runs.map(run) },
    stalled_runs: { count: value.stalled_runs, items: value.stalled_run_items.map(run) },
    sla_exceeded_datasets: { count: value.stale_datasets, items: [] },
    recent_actions: value.recent_actions.flatMap((row) => row.action_id && row.result ? [{
      ...row, action_id: row.action_id, result: row.result, target: { kind: row.target_kind, id: row.target_id },
    }] : []),
  };
}

type WeatherCatalog = {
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

type WeatherFailure = Omit<OpsFailureSignature, "reason" | "upstream"> & { reason: string | null };
export function failureView(row: WeatherFailure): OpsFailureSignature {
  return { ...row, upstream: null, reason: row.reason ?? "" };
}

type WeatherDataset = Omit<OpsDatasetItem, "actual" | "policy" | "flags" | "cooldown_until" | "quota" | "completeness"> & {
  policy: Omit<OpsDatasetItem["policy"], "revision">;
  actual: Omit<OpsDatasetItem["actual"], "observed_interval_p50_ms">;
};
export function datasetView(row: WeatherDataset): OpsDatasetItem {
  return {
    ...row, policy: { ...row.policy, revision: 0 },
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
