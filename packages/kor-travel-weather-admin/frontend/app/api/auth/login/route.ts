import { verifyAdminLogin } from "@/lib/password-rotation";
import { readBoundedJsonObject } from "@kor-travel/ui/admin-request";
import { NextRequest, NextResponse } from "next/server";

import { recordAdminAuthEvent, trustedClientIp } from "@/lib/admin-auth-log";
import { isAllowedOrigin } from "@/lib/origin";
import { sanitizeLocalPath } from "@/lib/navigation";
import {
  adminUsername,
  createSessionValue,
  durableRevokeSession,
  hashLoginBucket,
  loginGuard,
  revokeSessionValue,
  SESSION_COOKIE,
  sessionCookieOptions,
  sessionSecret,
  verifySessionValue,
} from "@/lib/session";

const MAX_BODY_BYTES = 4096;

function clientKey(request: NextRequest) {
  const address = trustedClientIp(request);
  if (address) return `ip:${address.slice(0, 64)}`;
  // NextRequest.ip is not populated by every self-hosted adapter.  Do not
  // silently collapse all public production operators into one bucket (or
  // disable throttling). The documented loopback Compose profile is not a
  // public surface, so it keeps a bounded local bucket for smoke tests; any
  // non-loopback production origin must expose a trusted proxy/socket IP.
  const origin =
    process.env.WEATHER_UI_PUBLIC_ORIGIN?.trim() ||
    process.env.WEATHER_UI_PUBLIC_ORIGINS?.split(",")[0]?.trim() ||
    "";
  const loopback = /^https?:\/\/(?:127\.0\.0\.1|localhost)(?::\d+)?\/?$/i.test(origin);
  return process.env.NODE_ENV === "production" && !loopback ? null : "ip:untrusted";
}

function tooManyRequests(retryAfter: number) {
  return NextResponse.json({ detail: "로그인 시도가 너무 많습니다. 잠시 후 다시 시도해 주세요." }, {
    status: 429,
    headers: { "retry-after": String(retryAfter), "cache-control": "no-store" },
  });
}

function reply(detail: string, status: number) {
  return NextResponse.json({ detail }, { status, headers: { "cache-control": "no-store" } });
}

const RATE_LIMIT_UNAVAILABLE = "로그인 rate-limit 서비스를 사용할 수 없습니다. 잠시 후 다시 시도해 주세요.";

/**
 * 관리자 로그인. 실패 제한·검증·실패 기록/성공 초기화는 common `createLoginGuard`(프로세스 메모리
 * + production의 Weather API 공유 버킷)가 한 번에 처리한다. 저장소 장애는 503(fail-closed)이다.
 */
export async function POST(request: NextRequest) {
  if (!isAllowedOrigin(request)) return reply("교차 사이트 요청이 차단되었습니다.", 403);
  const configuredUsername = adminUsername();
  const configuredPassword = process.env.WEATHER_UI_PASSWORD ?? "";
  const passwordHash = process.env.WEATHER_UI_PASSWORD_HASH?.trim();
  if ((!configuredPassword && !passwordHash && process.env.WEATHER_UI_PASSWORD_DB === undefined) || !configuredUsername) {
    return reply("관리자 UI 인증 설정이 없습니다.", 503);
  }
  let secret: string;
  try {
    secret = sessionSecret(configuredUsername, configuredPassword);
  } catch {
    return reply("관리자 UI 세션 설정이 올바르지 않습니다.", 503);
  }
  const key = clientKey(request);
  if (!key) return reply("로그인 rate-limit을 위해 trusted proxy client IP 설정이 필요합니다.", 503);
  // 로그인 기록은 서버에서만 남긴다. 기록 실패는 로그만 남기고 인증 결과를 바꾸지 않는다.
  const recordLogin = (
    outcome: "success" | "failure", reason: string | null, username: string | null = null,
  ) => recordAdminAuthEvent({
    type: "login", outcome, reason, username, client: trustedClientIp(request),
  });
  const guard = loginGuard();
  const bucketHash = await hashLoginBucket(key);
  // 본문을 읽기 전에 막힌 버킷을 거른다. 막힌 요청은 기록하지 않는다(기록 표를 키우지 않는다).
  let blocked;
  try {
    blocked = await guard.check(bucketHash);
  } catch {
    return reply(RATE_LIMIT_UNAVAILABLE, 503);
  }
  if (blocked?.outcome === "limited") return tooManyRequests(blocked.retryAfterSeconds);
  const parsed = await readBoundedJsonObject(request, MAX_BODY_BYTES);
  if (!parsed.ok) {
    return parsed.reason === "too-large"
      ? reply("로그인 요청이 너무 큽니다.", 413)
      : reply("로그인 요청 형식이 올바르지 않습니다.", 400);
  }
  const body = parsed.value as { username?: unknown; password?: unknown; next?: unknown };
  const attemptedUsername = typeof body.username === "string" ? body.username : "";
  const attempt = await guard.attempt(bucketHash, () => verifyAdminLogin({
    username: attemptedUsername,
    password: typeof body.password === "string" ? body.password : "",
  }));
  if (attempt.outcome === "unavailable") return reply(RATE_LIMIT_UNAVAILABLE, 503);
  if (attempt.outcome === "limited") return tooManyRequests(attempt.retryAfterSeconds);
  if (attempt.outcome === "misconfigured") {
    await recordLogin("failure", "misconfigured", attemptedUsername);
    return reply("관리자 UI 인증 설정이 없습니다.", 503);
  }
  if (attempt.outcome !== "ok") {
    await recordLogin("failure", "invalid_credentials", attemptedUsername);
    return reply("아이디 또는 비밀번호가 올바르지 않습니다.", 401);
  }
  const nextPath = sanitizeLocalPath(body.next);
  const previousSession = request.cookies.get(SESSION_COOKIE)?.value;
  if (
    previousSession &&
    (await verifySessionValue(previousSession, secret, request, configuredUsername)) ===
      configuredUsername
  ) {
    // Rotate/revoke a prior valid cookie before issuing a new one. This keeps
    // copied cookies from surviving a normal re-login on another replica.
    if (!(await durableRevokeSession(previousSession))) {
      return reply("기존 세션을 폐기할 수 없습니다. 잠시 후 다시 시도해 주세요.", 503);
    }
    revokeSessionValue(previousSession);
  }
  await recordLogin("success", null, configuredUsername);
  const response = NextResponse.json(
    { ok: true, username: configuredUsername, next: nextPath },
    { headers: { "cache-control": "no-store" } },
  );
  response.cookies.set({
    name: SESSION_COOKIE,
    value: await createSessionValue(configuredUsername, secret, request),
    ...sessionCookieOptions(request),
  });
  return response;
}
