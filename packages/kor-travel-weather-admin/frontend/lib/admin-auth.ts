import type { AdminAuthOptions } from "@kor-travel/ui/admin-auth";
import { createAuthAuditRecorder, createHttpAuthAuditSink } from "@kor-travel/ui/admin-auth-audit";
import {
  createAdminLoginLimit, createHttpLoginRateLimitStore, type AdminLoginLimit, type LoginLimitWindow,
} from "@kor-travel/ui/admin-login-limit";
import { trustedProxyHopsSetting } from "@kor-travel/ui/admin-request";

import { originOptions } from "./origin";
import { adminUsername } from "./password-rotation";
import { adminSession, DURABLE_AUTH_TIMEOUT_MS, internalApi, SESSION_AUDIENCE } from "./session";

const LOGIN_FAILURES: LoginLimitWindow = { limit: 5, windowSeconds: 600 };

function warn(fields: Record<string, unknown>) {
  console.warn(JSON.stringify(fields));
}

/** Weather API의 공유 로그인 실패 버킷. 로그에는 원인 분류만 남긴다. */
export const sharedLoginFailures = createHttpLoginRateLimitStore({
  ...internalApi,
  pathPrefix: "/v1/admin/login-rate-limit",
  timeoutMs: DURABLE_AUTH_TIMEOUT_MS,
  onUnavailable: ({ action, reason, upstreamStatus, elapsedMs }) => warn({
    event: "weather.auth.rate_limit.unavailable", action, reason, upstream_status: upstreamStatus, elapsed_ms: elapsedMs,
  }),
});

function limitWith(shared: LoginLimitWindow | "reject", stores: readonly (typeof sharedLoginFailures)[]) {
  return createAdminLoginLimit({
    key: SESSION_AUDIENCE, client: LOGIN_FAILURES, shared, hashBuckets: true, stores: () => stores,
  });
}

const limits = {
  development: limitWith(LOGIN_FAILURES, []),
  loopback: limitWith(LOGIN_FAILURES, [sharedLoginFailures]),
  production: limitWith("reject", [sharedLoginFailures]),
};

function limitMode(): keyof typeof limits {
  if (process.env.NODE_ENV !== "production") return "development";
  const origins = originOptions().publicOrigins ?? [];
  const loopback = origins.length > 0 && origins.every((origin) => ["127.0.0.1", "localhost"].includes(new URL(origin).hostname));
  return loopback ? "loopback" : "production";
}

/**
 * 로그인 실패 제한. production은 Weather API와 프로세스 메모리를 함께 본다. 접속 주소를 모르면 production은
 * 거절하고, 개발과 이 PC에서만 여는 Compose는 한 묶음으로 센다.
 */
export const loginLimit: AdminLoginLimit = {
  perAccount: false,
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
  username: adminUsername,
  origin: originOptions,
  trustedProxyHops: () => trustedProxyHopsSetting(process.env.WEATHER_UI_TRUSTED_PROXY_HOPS, process.env.WEATHER_UI_TRUST_PROXY),
  record: recordAuthEvent,
} satisfies AdminAuthOptions;
