import type { NextRequest } from "next/server";

type Env = Record<string, string | undefined>;

/** 백엔드 `POST /v1/admin/auth-events` 본문(공용 AuthEventRecord의 입력 부분). */
export type AdminAuthEvent = {
  type: "login" | "logout";
  outcome: "success" | "failure";
  username?: string | null;
  reason?: string | null;
  client?: string | null;
};

const TRUST_PROXY_ENV = "WEATHER_UI_TRUST_PROXY";
// 로그인 응답을 오래 붙잡지 않는다. 기록 실패는 로그만 남기고 인증 결과는 바꾸지 않는다.
const AUTH_EVENT_TIMEOUT_MS = 2000;
const MAX_FIELD_LENGTH = 64;

type NextRequestWithSocketIp = NextRequest & { ip?: string };

function socketIp(request: NextRequest): string | null {
  const value = (request as NextRequestWithSocketIp).ip;
  const candidate = typeof value === "string" ? value.trim() : "";
  return candidate || null;
}

function trustedForwardedIp(request: NextRequest, env: Env): string | null {
  // X-Forwarded-For/X-Real-IP are client-controlled unless the deployment
  // proxy strips and rewrites them. Opt in only when that proxy contract is
  // explicitly configured; otherwise use the request's socket address.
  if (env[TRUST_PROXY_ENV]?.trim().toLowerCase() !== "true") return null;
  // Proxies commonly append the client address to an existing chain. The
  // right-most value is the address added by the trusted last hop, while a
  // caller-supplied left-most value may be spoofed.
  const candidate = request.headers.get("x-forwarded-for")?.split(",").at(-1)?.trim();
  return candidate && candidate.length <= MAX_FIELD_LENGTH ? candidate : null;
}

/** 신뢰할 수 있는 client IP(신뢰 proxy header 또는 socket 주소). 없으면 null이다. */
export function trustedClientIp(request: NextRequest, env: Env = process.env): string | null {
  return trustedForwardedIp(request, env) ?? socketIp(request);
}

function boundedField(value: string | null | undefined, pattern?: RegExp): string | null {
  if (typeof value !== "string") return null;
  // 제어 문자를 지우고 길이를 자른다. 비밀번호 같은 값은 애초에 넘기지 않는다.
  const cleaned = value.replace(/[\u0000-\u001f\u007f]/gu, "").trim().slice(0, MAX_FIELD_LENGTH);
  if (!cleaned) return null;
  return pattern && !pattern.test(cleaned) ? null : cleaned;
}

/**
 * 로그인·로그아웃 결과를 백엔드 로그인 기록에 남긴다. 서버 전용이며 admin token 경로를 쓴다.
 * 어떤 실패도 throw하지 않는다. 로그에는 원인 분류만 남기고 주소·token·사용자 이름은 넣지 않는다.
 */
export async function recordAdminAuthEvent(
  event: AdminAuthEvent,
  env: Env = process.env,
): Promise<boolean> {
  const apiBase = env.WEATHER_API_INTERNAL_URL?.trim();
  const adminToken = env.WEATHER_ADMIN_TOKEN?.trim() || env.KOR_TRAVEL_WEATHER_ADMIN_TOKEN?.trim();
  const warn = (reason: string, status: number | null = null) => {
    try {
      console.warn(JSON.stringify({
        event: "weather.auth.event_record.failed",
        type: event.type,
        outcome: event.outcome,
        reason,
        upstream_status: status,
      }));
    } catch {
      // 관측 실패가 인증 응답을 바꾸지 않게 한다.
    }
    return false;
  };
  if (!apiBase || !adminToken) {
    return env.NODE_ENV === "production" ? warn("configuration") : false;
  }
  const body = {
    type: event.type,
    outcome: event.outcome,
    username: boundedField(event.username),
    reason: boundedField(event.reason, /^[a-z0-9_.-]+$/u),
    client: boundedField(event.client, /^[0-9A-Za-z:._-]+$/u),
  };
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), AUTH_EVENT_TIMEOUT_MS);
  try {
    const response = await fetch(`${apiBase.replace(/\/$/, "")}/v1/admin/auth-events`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-admin-token": adminToken },
      body: JSON.stringify(body),
      cache: "no-store",
      signal: controller.signal,
    });
    await response.body?.cancel().catch(() => {});
    return response.status === 201 ? true : warn("non-201", response.status);
  } catch {
    return warn(controller.signal.aborted ? "timeout" : "transport");
  } finally {
    clearTimeout(timeout);
  }
}
