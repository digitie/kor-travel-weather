import { kst } from "./weather-detail-model";
import type { AlertContext, Location, WeatherMarkerAlert, WeatherMarkerCompact, WeatherKind } from "./api";

export type WeatherNotice = {
  id: string;
  tone: "active" | "partial" | "late" | "uncertain" | "marine";
  title: string;
  legacySeverity?: string;
  status: string;
  description: string;
  issued: string;
};

function time(value?: string | null) {
  if (!value || !Number.isFinite(Date.parse(value))) return "";
  return kst(value).slice(5, 16).replace("-", ".").replace("T", " ");
}

function freshness(context?: AlertContext | null) {
  if (!context || context.collection_status === "fresh") return "";
  const last = time(context.last_success_at);
  return last ? `마지막 수집은 ${last}입니다. 이후 변경은 확인되지 않았습니다.` : "최근 수집 시각을 확인할 수 없습니다.";
}

function state(row: WeatherMarkerAlert, context?: AlertContext | null): Pick<WeatherNotice, "tone" | "status" | "description"> {
  const partial = row.scope === "partial";
  const area = row.area_name?.trim();
  const delay = freshness(context);
  if (row.alert_state === "expiry_unconfirmed") {
    return { tone: "uncertain", status: "해제 확인 못 함", description: "마지막 발표 후 7일이 지나 현재 발효 여부를 알 수 없습니다." };
  }
  if (row.alert_state === "scheduled") {
    const start = time(row.valid_from);
    return { tone: partial ? "partial" : "uncertain", status: partial ? "일부 지역 발효 예정" : "발효 예정",
      description: start ? `${start}부터 발효 예정입니다.` : "아직 발효 시각이 되지 않았습니다." };
  }
  if (row.alert_state !== "active" || !row.scope) {
    return { tone: "uncertain", status: "확인 필요", description: "이 지점의 발효 여부를 확인할 수 없습니다." };
  }
  if (delay) {
    return { tone: "late", status: context?.collection_status === "delayed" ? "늦음" : "수집 확인 불가",
      description: partial ? "마지막 확인 때 일부 지역에 발효 중이었습니다." : "마지막 확인 때는 발효 중이었습니다." };
  }
  if (partial) {
    return { tone: "partial", status: "일부 지역 발효", description: "이 시군의 일부 지역에 발효 중입니다. 이 지점이 포함되는지는 확인되지 않았습니다." };
  }
  return { tone: "active", status: "발효", description: `${area || "이 지점"}에 발효 중입니다.` };
}

function announcement(row: WeatherMarkerAlert, context?: AlertContext | null): WeatherNotice {
  const current = state(row, context);
  // compact에는 제공처가 없다. 발효 시각이나 수집 시각으로 발표 시각을 대신하지 않는다.
  const issued = time(row.issued_at);
  const partial = row.scope === "partial" && current.tone !== "partial";
  const lag = freshness(context);
  const status = lag && current.tone !== "late"
    ? `${current.status} · ${context?.collection_status === "delayed" ? "늦음" : "수집 확인 불가"}`
    : current.status;
  const name = row.value_text || row.metric_name || "기상특보";
  return {
    id: row.event_id || row.value_id,
    tone: current.tone,
    title: name,
    legacySeverity: !row.alert_state && row.severity && !name.endsWith(row.severity) ? row.severity : undefined,
    status: partial ? `일부 지역 · ${status}` : status,
    description: [row.scope === "partial" && row.area_name, current.description, lag].filter(Boolean).join(" "),
    issued: issued ? `발표 시각 · ${issued}` : "발표 시각 미확인",
  };
}

// 발표 시각과 수집 상태는 서버가 따로 판단한다. 빈 목록은 해제 근거가 아니다.
export function weatherNotices(summary: WeatherMarkerCompact | undefined, location: Pick<Location, "name">, kinds?: WeatherKind[]): WeatherNotice[] {
  if (!summary || (kinds && !kinds.includes("alert"))) return [];
  const context = summary.alert_context;
  const notices = summary.alerts.map(row => announcement(row, context));
  if (!notices.length && (context?.mapping_status === "unknown" || (!context && summary.alert_scope_unverified) || freshness(context))) {
    notices.push({
      id: "coverage", title: "특보 확인 불가", tone: "uncertain", issued: "",
      status: context?.collection_status === "delayed" ? "늦음" : "",
      description: freshness(context) || "이 지점에 해당하는 특보구역을 확인할 수 없습니다.",
    });
  }
  if (context?.marine_coverage === "not_checked" && /해수욕장|해변|해안|방파제|선착장|여객선터미널|마리나|해상|바다낚시/.test(location.name)) {
    notices.push({ id: "marine", title: "해상 특보는 확인하지 않음", tone: "marine", status: "", issued: "",
      description: "이 지점에서는 육상 특보만 확인합니다." });
  }
  return notices;
}
