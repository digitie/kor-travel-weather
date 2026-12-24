import type { AdminAuthOptions } from "@kor-travel/ui/admin-auth";
import { createAuthAuditRecorder, createHttpAuthAuditSink } from "@kor-travel/ui/admin-auth-audit";
import {
  createAdminLoginLimit, createHttpLoginRateLimitStore, type AdminLoginLimit, type LoginLimitWindow,
} from "@kor-travel/ui/admin-login-limit";
import { trustedProxyHopsSetting } from "@kor-travel/ui/admin-request";

import { originOptions } from "./origin";
import { adminAccounts } from "./password-rotation";
import { adminSession, DURABLE_AUTH_TIMEOUT_MS, internalApi, SESSION_AUDIENCE } from "./session";

// Weather API도 같은 값으로 센다(`routers/weather.py`의 `_login_failure_limit`). 함께 바꾼다.
const LOGIN_FAILURES: LoginLimitWindow = { limit: 5, windowSeconds: 600 };
/** 한 주소의 모든 계정을 합친 한도. 로그인에 성공해도 지우지 않는다. */
const NETWORK_FAILURES: LoginLimitWindow = { limit: 20, windowSeconds: 600 };

function warn(fields: Record<string, unknown>) {
  console.warn(JSON.stringify(fields));
}

/** Weather API의 공유 로그인 실패 버킷. 로그에는 원인 분류만 남긴다. */
const apiLoginFailures = (pathPrefix: string) => createHttpLoginRateLimitStore({
  ...internalApi,
  pathPrefix,
  timeoutMs: DURABLE_AUTH_TIMEOUT_MS,
  onUnavailable: ({ action, reason, upstreamStatus, elapsedMs }) => warn({
    event: "weather.auth.rate_limit.unavailable", action, reason, upstream_status: upstreamStatus, elapsed_ms: elapsedMs,
  }),
});
export const sharedLoginFailures = apiLoginFailures("/v1/admin/login-rate-limit");
const networkLoginFailures = apiLoginFailures("/v1/admin/login-rate-limit/network");

function limitWith(shared: LoginLimitWindow | "reject", durable: boolean) {
  return createAdminLoginLimit({
    key: SESSION_AUDIENCE, perAccount: true, client: LOGIN_FAILURES, network: NETWORK_FAILURES, shared, hashBuckets: true,
    stores: (scope) => (durable ? [scope === "network" ? networkLoginFailures : sharedLoginFailures] : []),
  });
}

const limits = {
  development: limitWith(LOGIN_FAILURES, false),
  loopback: limitWith(LOGIN_FAILURES, true),
  production: limitWith("reject", true),
};

function limitMode(): keyof typeof limits {
  if (process.env.NODE_ENV !== "production") return "development";
  const origins = originOptions().publicOrigins ?? [];
  const loopback = origins.length > 0 && origins.every((origin) => ["127.0.0.1", "localhost"].includes(new URL(origin).hostname));
  return loopback ? "loopback" : "production";
}

/**
 * 로그인 실패 제한. 로그인과 계정 관리의 비밀번호 확인이 함께 센다. 접속 주소와 아이디의 짝마다 세고 주소 전체도 따로
 * 센다. production은 Weather API와 프로세스 메모리를 함께 본다. 접속 주소를 모르면 production은 거절하고, 개발과 이
 * PC에서만 여는 Compose는 한 묶음으로 센다.
 */
export const loginLimit: AdminLoginLimit = {
  perAccount: true,
  attempt: (...input) => limits[limitMode()].attempt(...input),
};

const sendAuthEvent = createHttpAuthAuditSink({
  url: () => {
    const base = internalApi.baseUrl();
    return base && new URL("/v1/admin/auth-events", base);
  },
  headers: internalApi.headers,
  format: "record",
  idempotencyKey: false,
});

/** 로그인·로그아웃 기록. 실패해도 인증 결과를 바꾸지 않고, 로그에는 주소·토큰·사용자 이름을 넣지 않는다. */
export const recordAuthEvent = createAuthAuditRecorder({
  // API 없이 화면만 띄운 개발 환경에서는 기록하지 않는다.
  send: async (event, signal) => {
    if (process.env.NODE_ENV === "production" || internalApi.baseUrl()) await sendAuthEvent(event, signal);
  },
  onFailure: (event, reason) => warn({
    event: "weather.auth.event_record.failed", type: event.eventType, outcome: event.outcome, reason,
  }),
});

/** 로그인·로그아웃이 함께 쓰는 설정. */
export const adminAuth = {
  session: adminSession,
  username: (attempted) => adminAccounts().login.username(attempted),
  origin: originOptions,
  trustedProxyHops: () => trustedProxyHopsSetting(process.env.WEATHER_UI_TRUSTED_PROXY_HOPS, process.env.WEATHER_UI_TRUST_PROXY),
  record: recordAuthEvent,
} satisfies AdminAuthOptions;
