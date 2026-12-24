"use client";

import {
  formatKst, opsActionLabel, OpsDashboard, OpsStatusBadge, redactText,
  type OpsEnvelope, type OpsLiveState,
} from "@kor-travel/ui/ops";
import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useState } from "react";

import { opsHref, readOps } from "@/lib/ops-client";
import { sourceAvailable, weatherDashboard } from "@/lib/ops-dashboard";
import type {
  WeatherCatalog, WeatherDataset, WeatherFailure, WeatherItems, WeatherOverview,
} from "@/lib/ops-weather-view";

type Props = {
  overview: OpsEnvelope<WeatherOverview>;
  enabled: ReadonlySet<string>;
  live: OpsLiveState;
};

function useSection<T>(path: string, enabled: boolean) {
  const query = useQuery({
    queryKey: ["weather-ops", path],
    queryFn: ({ signal }) => readOps<T>(path, signal),
    retry: false, refetchInterval: 30_000, enabled,
  });
  // 권한 회수 후에도 QueryClient에 남아 있는 자료를 전달하지 않는다.
  if (!enabled || query.isPending) return undefined;
  return query.isSuccess ? query.data : null;
}

const card = "min-w-0 rounded-xl border border-kt-border bg-kt-surface-card p-4 [overflow-wrap:anywhere]";
const link = "text-kt-brand hover:underline focus-visible:outline-2 focus-visible:outline-kt-focus pointer-coarse:inline-flex pointer-coarse:min-h-11 pointer-coarse:items-center";

function ActionResult({ result }: { result: WeatherOverview["recent_actions"][number]["result"] }) {
  if (result === null) return <span className="font-semibold">처리 중</span>;
  if (result === "unknown") return <span className="font-semibold">결과 미확정</span>;
  return <OpsStatusBadge domain="action_result" value={result} />;
}

/** 누구의 동작까지 주는지는 서버가 정한다. 남의 동작은 번호가 비어 있다. */
function RecentActions({ data, available }: { data: WeatherOverview; available: boolean }) {
  const everyone = data.recent_actions_scope === "all";
  const actions = available
    ? data.recent_actions?.map((row, index) => ({ ...row, key: row.action_id ?? row.at + ":" + index })) : undefined;
  return <section className={card + " md:col-span-2"}>
    <h2 className="font-semibold">{everyone ? "최근 동작" : "내 최근 동작"}</h2>
    {!actions && <p>확인 불가</p>}
    {actions?.length === 0 && <p>{everyone ? "최근 동작이 없습니다." : "최근 내 동작이 없습니다."}</p>}
    {!!actions?.length && <ul className="grid gap-2">{actions.map((row) =>
      <li className="flex flex-wrap items-center gap-2 text-xs" key={row.key}>
        <ActionResult result={row.result} />
        {opsActionLabel(row.action)} · {redactText(row.target_id)} · {redactText(row.actor)} · {formatKst(row.at)} KST
      </li>)}</ul>}
  </section>;
}

function WeatherActivity({ overview, enabled }: Omit<Props, "live">) {
  const { data, meta } = overview;
  const postgres = sourceAvailable(meta, "postgres");
  const dagster = sourceAvailable(meta, "dagster");
  return <div className="grid min-w-0 grid-cols-1 gap-3 md:grid-cols-2">
    {enabled.has("failures") && <section className={card}>
      <h2 className="font-semibold"><Link className={link} href={opsHref("failures")}>미해결 원인</Link></h2>
      <p>{postgres && data.open_signatures != null ? data.open_signatures + "개" : "확인 불가"}</p>
      <p className="text-xs text-text-secondary">현재 열린 원인 묶음 · 음소거와 수동 취소 제외</p>
    </section>}
    {enabled.has("dagster") && <section className={card}>
      <h2 className="font-semibold">정체 의심 실행</h2>
      <p>{dagster && data.stalled_runs != null ? data.stalled_runs + "건" : "확인 불가"}</p>
      {dagster && data.stalled_runs > data.stalled_run_items?.length &&
        <p>전체 중 {data.stalled_run_items.length}건 표시</p>}
      {dagster && <ul>{data.stalled_run_items?.map((run) =>
        <li key={run.run_id}><Link className={link} href={opsHref("dagster", "runs", run.run_id)}>
          {run.job_key} · {run.run_id}
        </Link></li>)}</ul>}
    </section>}
    <RecentActions data={data} available={postgres} />
  </div>;
}

export function WeatherDashboard({ overview, enabled, live }: Props) {
  const [search, setSearch] = useState("");
  const canReadDagster = enabled.has("dagster");
  const catalog = useSection<WeatherCatalog>("dagster/catalog", canReadDagster);
  const failures = useSection<WeatherItems<WeatherFailure>>("failures?page_size=50", enabled.has("failures"));
  const datasets = useSection<WeatherItems<WeatherDataset>>("datasets", enabled.has("datasets"));
  const props = weatherDashboard({
    overview, dagster: canReadDagster ? { catalog } : undefined, failures, datasets,
  }, search);
  return <>
    <OpsDashboard {...props} live={live}
      search={canReadDagster ? { label: "활성 실행 표본에서 job · run ID 검색", submit: setSearch } : undefined}
    />
    {enabled.has("datasets") && datasets === undefined && <p role="status">데이터셋 상세 조회 중…</p>}
    <WeatherActivity overview={overview} enabled={enabled} />
  </>;
}
