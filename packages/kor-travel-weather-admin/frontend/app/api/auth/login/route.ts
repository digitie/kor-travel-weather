import { NextRequest, NextResponse } from "next/server";

import { recordAdminAuthEvent, trustedClientIp } from "@/lib/admin-auth-log";
import { isAllowedOrigin } from "@/lib/origin";
import { sanitizeLocalPath } from "@/lib/navigation";
import {
  adminUsername,
  checkDurableLoginRateLimit,
  clearDurableLoginFailures,
  createSessionValue,
  durableRevokeSession,
  hashLoginBucket,
  recordDurableLoginFailure,
  revokeSessionValue,
  SESSION_COOKIE,
  SESSION_MAX_AGE,
  sessionSecret,
  verifyAdminLogin,
  verifySessionValue,
} from "@/lib/session";

const WINDOW_MS = 10 * 60 * 1000;
const MAX_ATTEMPTS = 5;
const MAX_BODY_BYTES = 4096;
const MAX_TRACKED_KEYS = 4096;
const attempts = new Map<string, { count: number; resetAt: number }>();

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

function evictOneKey() {
  let oldestKey: string | undefined;
  let oldestResetAt = Number.POSITIVE_INFINITY;
  for (const [key, entry] of attempts) {
    if (entry.resetAt < oldestResetAt) {
      oldestKey = key;
      oldestResetAt = entry.resetAt;
    }
  }
  if (oldestKey !== undefined) attempts.delete(oldestKey);
}

function rateLimit(key: string | null) {
  if (!key) return null;
  const now = Date.now();
  for (const [entryKey, entry] of attempts) {
    if (entry.resetAt <= now) attempts.delete(entryKey);
  }
  const current = attempts.get(key);
  if (!current || current.resetAt <= now) {
    if (attempts.size >= MAX_TRACKED_KEYS) evictOneKey();
    attempts.set(key, { count: 1, resetAt: now + WINDOW_MS });
    return null;
  }
  if (current.count >= MAX_ATTEMPTS) return Math.max(1, Math.ceil((current.resetAt - now) / 1000));
  current.count += 1;
  return null;
}

function tooManyRequests(retryAfter: number) {
  return NextResponse.json({ detail: "로그인 시도가 너무 많습니다. 잠시 후 다시 시도해 주세요." }, {
    status: 429,
    headers: { "retry-after": String(retryAfter), "cache-control": "no-store" },
  });
}

/** Read a request body without buffering bytes beyond the configured limit. */
async function readBoundedText(request: NextRequest, maxBytes: number): Promise<string | null> {
  const reader = request.body?.getReader();
  if (!reader) {
    const text = await request.text();
    return new TextEncoder().encode(text).byteLength <= maxBytes ? text : null;
  }
  const decoder = new TextDecoder();
  let total = 0;
  let text = "";
  while (true) {
    const { done, value } = await reader.read();
    if (done) return text + decoder.decode();
    total += value.byteLength;
    if (total > maxBytes) {
      await reader.cancel();
      return null;
    }
    text += decoder.decode(value, { stream: true });
  }
}

export async function POST(request: NextRequest) {
  if (!isAllowedOrigin(request)) {
    return NextResponse.json(
      { detail: "교차 사이트 요청이 차단되었습니다." },
      { status: 403, headers: { "cache-control": "no-store" } },
    );
  }
  const configuredUsername = adminUsername();
  const configuredPassword = process.env.WEATHER_UI_PASSWORD ?? "";
  const passwordHash = process.env.WEATHER_UI_PASSWORD_HASH?.trim();
  if ((!configuredPassword && !passwordHash) || !configuredUsername) {
    return NextResponse.json(
      { detail: "관리자 UI 인증 설정이 없습니다." },
      { status: 503, headers: { "cache-control": "no-store" } },
    );
  }
  let secret: string;
  try {
    secret = sessionSecret(configuredUsername, configuredPassword);
  } catch {
    return NextResponse.json(
      { detail: "관리자 UI 세션 설정이 올바르지 않습니다." },
      { status: 503, headers: { "cache-control": "no-store" } },
    );
  }
  const key = clientKey(request);
  if (!key) {
    return NextResponse.json(
      { detail: "로그인 rate-limit을 위해 trusted proxy client IP 설정이 필요합니다." },
      { status: 503, headers: { "cache-control": "no-store" } },
    );
  }
  // 로그인 기록은 서버에서만 남긴다. 기록 실패는 로그만 남기고 인증 결과를 바꾸지 않는다.
  const recordLogin = (
    outcome: "success" | "failure", reason: string | null, username: string | null = null,
  ) => recordAdminAuthEvent({
    type: "login", outcome, reason, username, client: trustedClientIp(request),
  });
  const bucketHash = await hashLoginBucket(key);
  const durableLimit = await checkDurableLoginRateLimit(bucketHash);
  if (!durableLimit.available) {
    return NextResponse.json(
      { detail: "로그인 rate-limit 서비스를 사용할 수 없습니다. 잠시 후 다시 시도해 주세요." },
      { status: 503, headers: { "cache-control": "no-store" } },
    );
  }
  if (durableLimit.retryAfter !== null) {
    await recordLogin("failure", "rate_limited");
    return tooManyRequests(durableLimit.retryAfter);
  }
  const retryAfter = rateLimit(key);
  if (retryAfter !== null) {
    await recordLogin("failure", "rate_limited");
    return tooManyRequests(retryAfter);
  }
  const declaredLength = Number(request.headers.get("content-length") ?? 0);
  if (declaredLength > MAX_BODY_BYTES) {
    return NextResponse.json(
      { detail: "로그인 요청이 너무 큽니다." },
      { status: 413, headers: { "cache-control": "no-store" } },
    );
  }
  let body: { username?: unknown; password?: unknown; next?: unknown };
  try {
    const raw = await readBoundedText(request, MAX_BODY_BYTES);
    if (raw === null) {
      return NextResponse.json(
        { detail: "로그인 요청이 너무 큽니다." },
        { status: 413, headers: { "cache-control": "no-store" } },
      );
    }
    const parsed: unknown = JSON.parse(raw);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("object expected");
    body = parsed as { username?: unknown; password?: unknown; next?: unknown };
  } catch {
    return NextResponse.json(
      { detail: "로그인 요청 형식이 올바르지 않습니다." },
      { status: 400, headers: { "cache-control": "no-store" } },
    );
  }
  const attemptedUsername = typeof body.username === "string" ? body.username : "";
  const result = await verifyAdminLogin({
    username: attemptedUsername,
    password: typeof body.password === "string" ? body.password : "",
  });
  if (result === "misconfigured") {
    await recordLogin("failure", "misconfigured", attemptedUsername);
    const recorded = await recordDurableLoginFailure(bucketHash);
    if (!recorded.available) {
      return NextResponse.json(
        { detail: "로그인 rate-limit 서비스를 사용할 수 없습니다. 잠시 후 다시 시도해 주세요." },
        { status: 503, headers: { "cache-control": "no-store" } },
      );
    }
    return NextResponse.json(
      { detail: "관리자 UI 인증 설정이 없습니다." },
      { status: 503, headers: { "cache-control": "no-store" } },
    );
  }
  if (result !== "ok") {
    await recordLogin("failure", "invalid_credentials", attemptedUsername);
    const recorded = await recordDurableLoginFailure(bucketHash);
    if (!recorded.available) {
      return NextResponse.json(
        { detail: "로그인 rate-limit 서비스를 사용할 수 없습니다. 잠시 후 다시 시도해 주세요." },
        { status: 503, headers: { "cache-control": "no-store" } },
      );
    }
    return NextResponse.json(
      { detail: "아이디 또는 비밀번호가 올바르지 않습니다." },
      { status: 401, headers: { "cache-control": "no-store" } },
    );
  }
  const cleared = await clearDurableLoginFailures(bucketHash);
  if (!cleared.available) {
    return NextResponse.json(
      { detail: "로그인 rate-limit 서비스를 사용할 수 없습니다. 잠시 후 다시 시도해 주세요." },
      { status: 503, headers: { "cache-control": "no-store" } },
    );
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
      return NextResponse.json(
        { detail: "기존 세션을 폐기할 수 없습니다. 잠시 후 다시 시도해 주세요." },
        { status: 503, headers: { "cache-control": "no-store" } },
      );
    }
    revokeSessionValue(previousSession);
  }
  attempts.delete(key);
  await recordLogin("success", null, configuredUsername);
  const response = NextResponse.json(
    { ok: true, username: configuredUsername, next: nextPath },
    { headers: { "cache-control": "no-store" } },
  );
  const forwardedProtocol = request.headers.get("x-forwarded-proto")?.split(",")[0]?.trim() ?? new URL(request.url).protocol.replace(":", "");
  response.cookies.set({
    name: SESSION_COOKIE,
    value: await createSessionValue(configuredUsername, secret, request),
    httpOnly: true,
    maxAge: SESSION_MAX_AGE,
    path: "/",
    sameSite: "strict",
    secure: process.env.NODE_ENV === "production" || forwardedProtocol === "https",
  });
  return response;
}
