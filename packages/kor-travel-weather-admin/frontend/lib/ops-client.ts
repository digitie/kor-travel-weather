import {
  createOpsActionAdapter, createOpsReaders, createOpsSessionEvents, isOpsAccessDenied,
  type OpsActionRunResponse, type OpsEnvelope, type OpsLivePollData, type OpsScreenActionRequest,
} from "@kor-travel/ui/ops";

import { subscribeAdminLogout } from "@/lib/admin-auth-events";
import { readRequestId } from "@kor-travel/ui/request-id";

// 조회 거부는 현재 화면만 잠근다. 다른 탭에 로그아웃을 전파하지 않는다.
const denied = createOpsSessionEvents("ktm:weather-ops-denied");

export const invalidateOpsSession = denied.invalidate;

export function subscribeOpsSession(invalidate: () => void) {
  const unsubscribe = subscribeAdminLogout(invalidate);
  const unsubscribeDenied = denied.subscribe(invalidate);
  return () => {
    unsubscribeDenied();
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

async function get<T>(path: string, params?: Params, signal?: AbortSignal): Promise<OpsEnvelope<T>> {
  const response = await fetch(opsQuery("/api/ops" + path, params), { signal, cache: "no-store" });
  if (!response.ok) throw Object.assign(new Error("운영 정보를 읽지 못했습니다."), { status: response.status, requestId: readRequestId(null, response.headers) });
  return response.json();
}

export const weatherReaders = createOpsReaders(get, denied.invalidate);

export function readOps<T>(path: string, signal = new AbortController().signal): Promise<OpsEnvelope<T>> {
  return weatherReaders.read<T>(signal, "/" + path);
}

const actions = createOpsActionAdapter({
  failureTargetKind: "signature",
  async request(path, init) {
    const response = await fetch("/api/ops" + path, init);
    if (isOpsAccessDenied(response)) invalidateOpsSession();
    if (!response.ok && ![400, 401, 403, 404, 409, 413, 415, 422].includes(response.status)) {
      throw Object.assign(new Error("동작 결과를 확인하지 못했습니다."),
        { requestId: readRequestId(null, response.headers) });
    }
    return response;
  },
  createError: (status, code, requestId) => Object.assign(new Error("동작 결과를 확인하지 못했습니다."), { status, code, requestId }),
});

// Weather BFF가 result 없이 확정한 거부만 보완한다. 미확정 409는 같은 키를 유지한다.
function actionFailure(error: unknown): OpsActionRunResponse {
  if (error instanceof Error && "status" in error && typeof error.status === "number"
    && [400, 401, 403, 404, 413, 415, 422].includes(error.status)) {
    return { result: "rejected", httpStatus: error.status,
      reason_code: "code" in error && typeof error.code === "string" ? error.code : null };
  }
  throw error;
}

export const submitOpsAction = (intent: OpsScreenActionRequest) => actions.run(intent).catch(actionFailure);
export const checkOpsAction = (id: string) => actions.checkStatus(id).catch(actionFailure);

export async function getOpsTicket(signal?: AbortSignal) {
  const response = await fetch("/api/ops/live/ticket", { method: "POST", cache: "no-store", signal });
  if (!signal?.aborted && isOpsAccessDenied(response)) denied.invalidate();
  if (!response.ok) throw Object.assign(new Error("실시간 사용 권한을 확인하지 못했습니다."), { status: response.status, requestId: readRequestId(null, response.headers) });
  const { ticket } = await response.json() as { ticket: string };
  return ticket;
}

export async function pollOps(subs: string, signal?: AbortSignal): Promise<OpsLivePollData> {
  return (await readOps<OpsLivePollData>(opsQuery("live/events", { subs }), signal)).data;
}
