import type { OpsActionOutcome, OpsActionRunResponse, OpsEnvelope, OpsLivePollData, OpsScreenActionRequest } from "@kor-travel/ui/ops";

import { subscribeAdminLogout } from "@/lib/admin-auth-events";

// 조회 거부는 현재 화면만 잠근다. 다른 탭에 로그아웃을 전파하지 않는다.
const denied = new EventTarget();

export function subscribeOpsSession(invalidate: () => void) {
  const unsubscribe = subscribeAdminLogout(invalidate);
  denied.addEventListener("denied", invalidate);
  return () => {
    denied.removeEventListener("denied", invalidate);
    unsubscribe();
  };
}

type Params = Record<string, string | number | boolean | null | undefined>;

export const opsPath = (...parts: string[]) => parts.map(encodeURIComponent).join("/");
export const opsHref = (...parts: string[]) => "/admin/ops/" + opsPath(...parts);

export function opsQuery(path: string, params: Params = {}) {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== null && value !== undefined && value !== "") query.set(key, String(value));
  }
  const search = query.toString();
  return path + (search ? "?" + search : "");
}

function notifyIfDenied(response: Response, signal?: AbortSignal) {
  if (!signal?.aborted && (response.status === 401 || response.status === 403)) {
    denied.dispatchEvent(new Event("denied"));
  }
}

export async function readOps<T>(path: string, signal?: AbortSignal): Promise<OpsEnvelope<T>> {
  const response = await fetch("/api/ops/" + path, { signal, cache: "no-store" });
  notifyIfDenied(response, signal);
  if (!response.ok) throw new Error("운영 정보를 읽지 못했습니다.");
  return response.json();
}

const RESULTS = new Set(["accepted", "unchanged", "blocked", "unknown", "rejected"]);

async function action(path: string, init?: RequestInit): Promise<OpsActionRunResponse> {
  const response = await fetch("/api/ops/" + path, { ...init, cache: "no-store" });
  if (response.ok) return actionResult(response);
  if ([400, 401, 403, 404, 409, 413, 415, 422].includes(response.status)) {
    return actionResult(response);
  }
  throw new Error("동작 결과를 확인하지 못했습니다.");
}

/** 차단·거부도 API가 돌려주는 확정 결과다. */
async function actionResult(response: Response): Promise<OpsActionRunResponse> {
  const result: { data?: OpsActionOutcome; result?: OpsActionRunResponse["result"]; code?: string } =
    await response.json().catch(() => ({}));
  if (result.data && RESULTS.has(result.data.result)) {
    return { ...result.data, httpStatus: response.status };
  }
  if (result.result && RESULTS.has(result.result)) {
    return { result: result.result, reason_code: result.code, httpStatus: response.status };
  }
  if ([400, 401, 403, 404, 413, 415, 422].includes(response.status)) {
    return { result: "rejected", reason_code: result.code, httpStatus: response.status };
  }
  // 연결 오류·처리 중 응답은 같은 의도와 키를 유지한다.
  throw new Error("동작 결과를 확인하지 못했습니다.");
}

export function submitOpsAction({ actionId, ...body }: OpsScreenActionRequest) {
  return action("actions", {
    method: "POST",
    headers: { "content-type": "application/json", "idempotency-key": actionId },
    body: JSON.stringify(body),
  });
}

export function checkOpsAction(id: string) {
  return action(opsPath("actions", id));
}

export async function getOpsTicket() {
  const response = await fetch("/api/ops/live/ticket", { method: "POST", cache: "no-store" });
  notifyIfDenied(response);
  if (!response.ok) throw new Error("실시간 사용 권한을 확인하지 못했습니다.");
  const { ticket } = await response.json() as { ticket: string };
  return ticket;
}

export async function pollOps(subs: string): Promise<OpsLivePollData> {
  return (await readOps<OpsLivePollData>(opsQuery("live/events", { subs }))).data;
}
