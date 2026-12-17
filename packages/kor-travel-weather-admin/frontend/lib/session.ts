/**
 * Weather 관리 UI 세션의 서버 쪽 연결 파일.
 *
 * 쿠키 서명·검증·폐기 저장소·읽기 캐시·로그인 실패 제한 저장소는 common
 * `@kor-travel/ui/admin-session`·`admin-login-limit`이 소유한다(2026-12 이관, 원천은 이 파일). 쿠키
 * 형식(`aud`·`exp`·`fp`·`iat`·`sid`·`sub`·`v`, HMAC-SHA256)·audience·version·비밀이 같으므로 이관
 * 전에 발급한 쿠키도 그대로 검증된다. 이 파일은 Weather 고유 설정만 둔다:
 *
 * - 비밀: `WEATHER_UI_SESSION_SECRET`. production은 32자 이상·예시 값 아님을 요구하고, 개발은
 *   `${user}:${password}` 대체를 허용한다.
 * - 폐기 저장소: production은 Weather API(`/v1/admin/session-revocations/*`)가 정본이고 그 앞에
 *   active 판정 읽기 캐시(`WEATHER_UI_SESSION_CHECK_CACHE_SECONDS`, 기본 10초, 0이면 끔)를 둔다.
 *   개발은 프로세스 메모리 저장소다.
 * - 로그인 실패 제한: production은 Weather API(`/v1/admin/login-rate-limit/*`) + 프로세스 메모리,
 *   개발은 메모리만. 저장소 장애는 fail-closed(503)다.
 */
import { verifyAdminPassword } from "@kor-travel/ui/admin-password";
import {
  constantTimeEqual,
  createAdminSession,
  createCachedRevocationStore,
  createHttpRevocationStore,
  createMemoryRevocationStore,
  isStrongSessionSecret,
  type AdminSession,
  type SessionRef,
  type SessionRevocationStore,
  type SessionSource,
} from "@kor-travel/ui/admin-session";
import {
  createHttpLoginRateLimitStore,
  createLoginGuard,
  createMemoryLoginRateLimitStore,
  hashLoginBucket,
  type LoginGuard,
  type LoginRateLimitStore,
} from "@kor-travel/ui/admin-login-limit";

export { hashLoginBucket };

const SESSION_COOKIE = "ktw_admin_session";
const SESSION_MAX_AGE = 60 * 60 * 8;
const SESSION_SECRET_MIN_LENGTH = 32;
const SESSION_AUDIENCE = "kor-travel-weather-admin-ui";
const SESSION_VERSION = 1;
const MAX_COOKIE_VALUE_LENGTH = 2048;
const PASSWORD_HASH_ALGORITHM = "pbkdf2_sha256";
const PASSWORD_HASH_ITERATIONS = 310_000;
/** 내부 API 읽기·쓰기 예산. 자동 재시도는 두지 않는다. */
const DURABLE_AUTH_TIMEOUT_MS = 5000;
const DURABLE_SESSION_CACHE_DEFAULT_SECONDS = 10;
const DURABLE_SESSION_CACHE_MAX_SECONDS = 60;
const LOGIN_WINDOW_SECONDS = 10 * 60;
const LOGIN_MAX_ATTEMPTS = 5;

type Env = Record<string, string | undefined>;

function production(env: Env): boolean {
  return env.NODE_ENV === "production";
}

function internalBase(env: Env): string | undefined {
  // 토큰이 없으면 주소도 없는 것으로 본다. 네트워크 전에 fail-closed다.
  const base = env.WEATHER_API_INTERNAL_URL?.trim();
  return base && env.WEATHER_ADMIN_TOKEN?.trim() ? base : undefined;
}

function internalHeaders(env: Env): Record<string, string> {
  return { "x-admin-token": env.WEATHER_ADMIN_TOKEN?.trim() ?? "" };
}

// ── 세션 폐기 저장소 ─────────────────────────────────────────────────────────

/** 이 프로세스의 폐기 표식. 개발 모드의 저장소이자 production 로컬 폐기 표식이다. */
const localRevocations = createMemoryRevocationStore({ key: SESSION_AUDIENCE });

export type DurableSessionState = "active" | "revoked" | "unavailable";

/**
 * active 판정 재사용 시간(ms). `WEATHER_UI_SESSION_CHECK_CACHE_SECONDS`가 비어 있으면 10초,
 * 0이면 캐시와 동시 확인 공유를 모두 끈다. 숫자가 아니거나 음수면 보수적으로 끈다.
 */
export function durableSessionCacheTtlMs(env: Env = process.env): number {
  const raw = env.WEATHER_UI_SESSION_CHECK_CACHE_SECONDS?.trim();
  if (!raw) return DURABLE_SESSION_CACHE_DEFAULT_SECONDS * 1000;
  const seconds = Number(raw);
  if (!Number.isFinite(seconds) || seconds <= 0) return 0;
  return Math.round(Math.min(seconds, DURABLE_SESSION_CACHE_MAX_SECONDS) * 1000);
}

const durableStores = new Map<string, SessionRevocationStore>();

function cacheKey(ttlMs: number): string {
  return `${SESSION_AUDIENCE}:durable:${ttlMs}`;
}

/** Weather API 폐기 저장소(+ TTL 읽기 캐시). 같은 TTL이면 프로세스 안의 모든 번들 층이 캐시를 나눈다. */
function durableRevocations(env: Env): SessionRevocationStore {
  const ttlMs = durableSessionCacheTtlMs(env);
  const key = `${cacheKey(ttlMs)}:${env.WEATHER_API_INTERNAL_URL ?? ""}`;
  let store = durableStores.get(key);
  if (!store) {
    store = createCachedRevocationStore(
      createHttpRevocationStore({
        baseUrl: () => internalBase(env),
        headers: () => internalHeaders(env),
        checkPath: "/v1/admin/session-revocations/check",
        revokePath: "/v1/admin/session-revocations/revoke",
        timeoutMs: DURABLE_AUTH_TIMEOUT_MS,
      }),
      { ttlMs, key: cacheKey(ttlMs) },
    );
    durableStores.set(key, store);
  }
  return store;
}

/** 서명을 확인한 쿠키 값에서 폐기 저장소가 쓰는 참조를 꺼낸다. 형식이 틀리면 null. */
function sessionRef(token: string | undefined): SessionRef | null {
  if (!token || token.length > MAX_COOKIE_VALUE_LENGTH) return null;
  const [payloadPart] = token.split(".");
  try {
    const normalized = payloadPart.replaceAll("-", "+").replaceAll("_", "/");
    const json = new TextDecoder().decode(Uint8Array.from(
      atob(normalized.padEnd(normalized.length + ((4 - (normalized.length % 4)) % 4), "=")),
      (character) => character.charCodeAt(0),
    ));
    const payload = JSON.parse(json) as { sid?: unknown; exp?: unknown };
    if (typeof payload.sid !== "string" || !Number.isSafeInteger(payload.exp)) return null;
    return { sid: payload.sid, exp: payload.exp as number, token };
  } catch {
    return null;
  }
}

/**
 * 공유 저장소 조회용 참조. 저장소와 캐시는 쿠키 값 전체(`token`)로 판정하므로 payload를 읽지
 * 못해도 값만으로 묻는다(호출자는 서명을 먼저 확인한다).
 */
function durableRef(token: string | undefined): SessionRef | null {
  if (!token || token.length > MAX_COOKIE_VALUE_LENGTH) return null;
  return sessionRef(token) ?? { sid: "", exp: 0, token };
}

/**
 * 이 프로세스의 확인 캐시에서 쿠키 하나를 지운다. 로그아웃·재로그인처럼 쿠키를 폐기하는 요청이
 * 실제 폐기 기록 전에 호출한다. 진행 중이던 확인 결과도 저장하지 않는다.
 */
export function forgetDurableSession(session: string | undefined) {
  const ref = durableRef(session);
  if (!ref) return;
  // 아직 확인한 적이 없어도 기본 설정의 캐시는 만들어 둔다. 같은 TTL의 캐시는 표를 나누므로
  // 곧 시작될 확인도 잊은 쿠키를 저장하지 않는다.
  durableRevocations(process.env);
  for (const store of durableStores.values()) store.forget?.(ref);
}

/** 확인 캐시 전체를 비운다. 시험과 설정 변경 뒤 재설정용이다. */
export function clearDurableSessionCache() {
  const root = globalThis as Record<symbol, unknown>;
  for (const key of durableStores.keys()) {
    const ttl = key.split(":")[2];
    delete root[Symbol.for(`kor-travel.admin-session.revocation-cache:${SESSION_AUDIENCE}:durable:${ttl}`)];
  }
  durableStores.clear();
}

/**
 * 캐시된 active 판정을 써도 되는 method. 상태 변경 요청(POST/PATCH/PUT/DELETE 등)은 다른
 * replica의 로그아웃을 TTL만큼 늦게 보지 않도록 매번 저장소에 확인한다.
 */
export function durableSessionCacheAllowed(method: string): boolean {
  const normalized = method.toUpperCase();
  return normalized === "GET" || normalized === "HEAD";
}

export type DurableSessionCheckOptions = {
  /** 참이면 캐시·진행 중 확인을 쓰지 않고 저장소에 새로 묻는다(상태 변경 요청용). */
  fresh?: boolean;
};

/** 서명을 확인한 쿠키가 공유 폐기 저장소에서 폐기되지 않았는가. 저장소 장애는 `unavailable`. */
export async function checkDurableSession(
  session: string,
  env: Env = process.env,
  options: DurableSessionCheckOptions = {},
): Promise<DurableSessionState> {
  if (!production(env)) return "active";
  const ref = durableRef(session);
  if (!ref) return "unavailable";
  try {
    return (await durableRevocations(env).isRevoked(ref, { fresh: options.fresh === true }))
      ? "revoked"
      : "active";
  } catch {
    return "unavailable";
  }
}

/** 공유 폐기 저장소에 로그아웃 표식을 남긴다. 기록하지 못하면 false(쿠키를 지우지 않는다). */
export async function durableRevokeSession(
  session: string,
  env: Env = process.env,
): Promise<boolean> {
  if (!production(env)) return true;
  const ref = durableRef(session);
  if (!ref) return false;
  try {
    await durableRevocations(env).revoke(ref);
    return true;
  } catch {
    return false;
  }
}

// ── 로그인 실패 제한 ─────────────────────────────────────────────────────────

export type DurableLoginRateLimitResult =
  | { available: true; retryAfter: number | null }
  | { available: false };

function logRateLimitUnavailable(event: {
  action: string; reason: string; upstreamStatus: number | null; elapsedMs: number;
}) {
  // 원인 분류만 남긴다. 주소·계정·token·bucket·응답 본문은 로그에 넣지 않는다.
  try {
    console.warn(JSON.stringify({
      event: "weather.auth.rate_limit.unavailable",
      action: event.action,
      reason: event.reason,
      upstream_status: event.upstreamStatus,
      elapsed_ms: Math.max(0, Math.round(event.elapsedMs)),
    }));
  } catch {
    // 관측 실패가 fail-closed 응답을 바꾸지 않게 한다.
  }
}

/** Weather API의 공유 로그인 실패 버킷(common HTTP 어댑터). */
export function durableLoginRateLimitStore(env: Env = process.env): LoginRateLimitStore {
  return createHttpLoginRateLimitStore({
    baseUrl: () => internalBase(env),
    headers: () => internalHeaders(env),
    pathPrefix: "/v1/admin/login-rate-limit",
    timeoutMs: DURABLE_AUTH_TIMEOUT_MS,
    onUnavailable: logRateLimitUnavailable,
  });
}

async function durableDecision(
  run: (store: LoginRateLimitStore) => Promise<{ allowed: true } | { allowed: false; retryAfterSeconds: number } | void>,
  env: Env,
): Promise<DurableLoginRateLimitResult> {
  if (!production(env)) return { available: true, retryAfter: null };
  try {
    const decision = await run(durableLoginRateLimitStore(env));
    if (!decision || decision.allowed) return { available: true, retryAfter: null };
    return { available: true, retryAfter: decision.retryAfterSeconds };
  } catch {
    return { available: false };
  }
}

/** Check one shared login-failure bucket with a short fail-closed timeout. */
export function checkDurableLoginRateLimit(bucketHash: string, env: Env = process.env) {
  return durableDecision((store) => store.check(bucketHash), env);
}

/** Record one failed credential attempt in the shared bucket. */
export function recordDurableLoginFailure(bucketHash: string, env: Env = process.env) {
  return durableDecision((store) => store.recordFailure(bucketHash), env);
}

/** Clear shared failures after a successful login. */
export function clearDurableLoginFailures(bucketHash: string, env: Env = process.env) {
  return durableDecision((store) => store.clear(bucketHash), env);
}

const loginGuards = new Map<string, LoginGuard>();

/**
 * 로그인 시도 가드(확인 → 검증 → 실패 기록/성공 초기화, 같은 버킷 동시 시도 1개). 프로세스 메모리
 * 상한(10분 5회)과 production의 Weather API 공유 버킷을 함께 본다.
 */
export function loginGuard(env: Env = process.env): LoginGuard {
  const key = production(env) ? `production:${env.WEATHER_API_INTERNAL_URL ?? ""}` : "local";
  let guard = loginGuards.get(key);
  if (!guard) {
    const memory = createMemoryLoginRateLimitStore({
      key: SESSION_AUDIENCE, limit: LOGIN_MAX_ATTEMPTS, windowSeconds: LOGIN_WINDOW_SECONDS,
    });
    guard = createLoginGuard({
      stores: production(env) ? [memory, durableLoginRateLimitStore(env)] : [memory],
    });
    loginGuards.set(key, guard);
  }
  return guard;
}

// ── 계정·비밀 ──────────────────────────────────────────────────────────────

/** Resolve the configured admin username and support the Geo-style hash contract. */
export function adminUsername(env: Env = process.env): string {
  return env.WEATHER_UI_USER?.trim() || "admin";
}

/**
 * Verify the configured admin credentials without exposing the configured password.
 *
 * WEATHER_UI_PASSWORD_HASH(pbkdf2_sha256$iterations$salt$hash)가 있으면 그것이 우선이다.
 */
export async function verifyAdminLogin(
  input: { username: string; password: string },
  env: Env = process.env,
): Promise<"ok" | "invalid" | "misconfigured"> {
  const expectedUsername = adminUsername(env);
  const configuredPassword = env.WEATHER_UI_PASSWORD;
  const passwordHash = env.WEATHER_UI_PASSWORD_HASH?.trim();
  if (!passwordHash && !configuredPassword) return "misconfigured";

  const usernameMatches = constantTimeEqual(input.username.trim(), expectedUsername);
  const passwordMatches = passwordHash
    ? await verifyAdminPassword(input.password, passwordHash)
    : constantTimeEqual(input.password, configuredPassword ?? "");
  return usernameMatches && passwordMatches ? "ok" : "invalid";
}

/** Create a Geo-compatible PBKDF2 password hash for secret-manager provisioning. */
export async function hashAdminPasswordForEnv(
  password: string,
  salt: Uint8Array = crypto.getRandomValues(new Uint8Array(16)),
  iterations = PASSWORD_HASH_ITERATIONS,
): Promise<string> {
  const key = await crypto.subtle.importKey(
    "raw", new TextEncoder().encode(password), "PBKDF2", false, ["deriveBits"],
  );
  const hash = new Uint8Array(await crypto.subtle.deriveBits(
    { name: "PBKDF2", hash: "SHA-256", salt: salt as BufferSource, iterations }, key, 256,
  ));
  const encode = (bytes: Uint8Array) =>
    btoa(String.fromCharCode(...bytes)).replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "");
  return [PASSWORD_HASH_ALGORITHM, String(iterations), encode(salt), encode(hash)].join("$");
}

/**
 * 세션 서명 비밀. production은 `WEATHER_UI_SESSION_SECRET`이 32자 이상이고 예시 값이 아니어야 하며
 * 아니면 예외를 던진다. 개발은 설정이 없으면 `${username}:${password}`를 쓴다.
 */
export function sessionSecret(username: string, password: string, env: Env = process.env): string {
  const configured = env.WEATHER_UI_SESSION_SECRET?.trim();
  if (production(env) && !isStrongSessionSecret(configured, SESSION_SECRET_MIN_LENGTH)) {
    throw new Error(
      `production에서는 WEATHER_UI_SESSION_SECRET에 ${SESSION_SECRET_MIN_LENGTH}바이트 이상의 무작위 값을 설정해야 합니다.`,
    );
  }
  return configured || `${username}:${password}`;
}

// ── 쿠키 ─────────────────────────────────────────────────────────────────────

/**
 * 주어진 비밀로 서명·검증하는 common 세션. 비밀 강도는 `sessionSecret`이 이미 판정했으므로
 * `allowWeakSecret`으로 넘긴다(개발의 `${user}:${password}` 대체). 폐기는 이 프로세스의 표식만
 * 본다 — 공유 저장소 확인은 `checkDurableSession`이 따로 한다(GET 캐시·fresh 구분).
 */
function sessionWith(secret: string, expectedSubject?: string, nowMs?: number): AdminSession {
  return createAdminSession({
    audience: SESSION_AUDIENCE,
    cookieName: SESSION_COOKIE,
    version: SESSION_VERSION,
    ttlSeconds: SESSION_MAX_AGE,
    secret,
    allowWeakSecret: true,
    expectedSubject,
    revocations: localRevocations,
    https: { trustForwardedHeaders: true, forceSecure: production(process.env) },
    now: nowMs === undefined ? undefined : () => nowMs,
  });
}

export async function createSessionValue(
  username: string,
  secret: string,
  source: SessionSource,
  nowMs?: number,
): Promise<string> {
  return sessionWith(secret, undefined, nowMs).issue(username, source);
}

/** 이 프로세스에서 쿠키를 폐기하고 확인 캐시에서도 지운다(공유 저장소 기록은 `durableRevokeSession`). */
export function revokeSessionValue(value: string | undefined) {
  forgetDurableSession(value);
  const ref = sessionRef(value);
  if (ref) void localRevocations.revoke(ref);
}

/** 서명·만료·UA·계정·로컬 폐기를 확인하고 subject를 돌려준다. 아니면 null. */
export async function verifySessionValue(
  value: string,
  secret: string,
  source: SessionSource,
  expectedUsername?: string,
  nowMs?: number,
): Promise<string | null> {
  const verdict = await sessionWith(secret, expectedUsername, nowMs).verify(value, source);
  return verdict.status === "valid" ? verdict.subject : null;
}

/** 세션 쿠키 설정값. production이거나 앞단이 https를 알리면 `Secure`다. */
export function sessionCookieOptions(source: SessionSource) {
  // 쿠키 속성은 비밀과 무관하다(서명에 쓰지 않는다).
  return sessionWith("cookie-options").cookieOptions(
    source && "headers" in source ? source : source ? { headers: source } : null,
  );
}

export {
  SESSION_AUDIENCE,
  SESSION_COOKIE,
  SESSION_MAX_AGE,
  SESSION_SECRET_MIN_LENGTH,
  SESSION_VERSION,
};
