import { issueOpsTicket } from "@kor-travel/ui/ops-ticket";
import { NextRequest, NextResponse } from "next/server";

import { ADMIN_ROLES_HEADER, sessionRolesHeader } from "@/lib/admin-roles";
import { isAllowedOrigin } from "@/lib/origin";
import {
  adminUsername, checkDurableSession, durableSessionCacheAllowed, SESSION_COOKIE,
  sessionSecret, verifySessionValue,
} from "@/lib/session";

const PRIVATE = { "cache-control": "no-store, private" };
const MAX_BODY = 4096;
const SAFE_ID = /^[A-Za-z0-9_:.~-]{1,200}$/;
const READS = new Set([
  "capabilities", "overview", "datasets", "dependencies", "logs", "live/events",
  "calls", "calls/outbound", "calls/inbound", "dagster/catalog", "dagster/runs",
  "dagster/schedules", "failures", "resources",
]);

function allowed(method: string, path: string[]) {
  if (method === "POST") {
    return path.join("/") === "actions";
  }
  if (method !== "GET") return false;
  if (READS.has(path.join("/"))) return true;
  if (path.length === 2) return ["actions", "calls", "failures", "timeline"].includes(path[0]);
  return path[0] === "dagster" && (
    (path.length === 3 && ["runs", "jobs"].includes(path[1]))
    || (path.length === 4 && path[1] === "runs" && ["events", "stall"].includes(path[3]))
  );
}

function problem(status: number, code: string) {
  return NextResponse.json({ status, code }, { status, headers: PRIVATE });
}

async function opsSession(request: NextRequest, forceFresh: boolean) {
  const username = adminUsername();
  const cookie = request.cookies.get(SESSION_COOKIE)?.value;
  if (!username || !cookie) return { status: 401 } as const;
  try {
    const secret = sessionSecret(username, process.env.WEATHER_UI_PASSWORD ?? "");
    if (await verifySessionValue(cookie, secret, request, username) !== username) {
      return { status: 401 } as const;
    }
    const state = await checkDurableSession(cookie, process.env, {
      fresh: forceFresh || !durableSessionCacheAllowed(request.method),
    });
    if (state === "active") return { status: 200, secret } as const;
    return { status: state === "unavailable" ? 503 : 401 } as const;
  } catch {
    return { status: 503 } as const;
  }
}

const adminToken = () => (process.env.WEATHER_ADMIN_TOKEN ?? process.env.KOR_TRAVEL_WEATHER_ADMIN_TOKEN ?? "").trim();

function httpOrigin(input: string | undefined) {
  try {
    const url = new URL(input ?? "");
    if (url.username || url.password || url.pathname !== "/" || url.search || url.hash) return null;
    if (url.protocol === "https:" || (url.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname))) {
      return url.origin;
    }
  } catch { /* 설정되지 않은 origin */ }
  return null;
}

function liveConfig() {
  const key = process.env.KT_OPS_LIVE_TICKET_SECRET ?? "";
  const app = process.env.KT_OPS_APP ?? "weather";
  const origin = httpOrigin(process.env.WEATHER_OPS_PUBLIC_API_ORIGIN);
  if (!origin || !/^[a-z][a-z0-9-]{0,31}$/.test(app)
      || key !== key.trim() || new TextEncoder().encode(key).length < 32
      || key === adminToken()) return null;
  return { key, app, url: origin.replace(/^http/, "ws") + "/v1/ops/live" };
}

export function opsLiveUrl() {
  return liveConfig()?.url ?? null;
}

async function ticket(request: NextRequest, sessionSecret: string) {
  const origin = httpOrigin(request.headers.get("origin") ?? undefined);
  const origins = (process.env.KT_OPS_LIVE_ALLOWED_ORIGINS ?? "").split(",").map((value) => httpOrigin(value.trim()));
  if (request.headers.get("sec-fetch-site") !== "same-origin" || !origin || !origins.includes(origin)) {
    return problem(403, "ORIGIN_DENIED");
  }
  const config = liveConfig();
  if (!config || config.key === sessionSecret || config.key === process.env.WEATHER_UI_SESSION_SECRET) {
    return problem(503, "LIVE_UNAVAILABLE");
  }
  const signed = await issueOpsTicket({
    key: config.key, aud: `${config.app}-ops-live`, sub: "weather-admin",
    scopes: ["ops:read", "ops:logs"], origin,
  });
  return NextResponse.json({ ticket: signed }, { headers: PRIVATE });
}

async function smallBody(request: NextRequest) {
  const reader = request.body?.getReader();
  if (!reader) return "";
  let size = 0;
  let body = "";
  const decoder = new TextDecoder();
  try {
    for (;;) {
      const part = await reader.read();
      if (part.done) return body + decoder.decode();
      size += part.value.byteLength;
      if (size > MAX_BODY) return null;
      body += decoder.decode(part.value, { stream: true });
    }
  } finally {
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

export async function handleOps(request: NextRequest, path: string[]) {
  const mutation = request.method === "POST";
  const ticketRequest = mutation && path.join("/") === "live/ticket";
  if (path.some((part) => !SAFE_ID.test(part) || part === "." || part === "..")
      || (!ticketRequest && !allowed(request.method, path))) {
    return problem(404, "NOT_FOUND");
  }
  if (mutation && (!isAllowedOrigin(request) || request.headers.get("sec-fetch-site") !== "same-origin")) {
    return problem(403, "ORIGIN_DENIED");
  }
  // 결과 확인은 실행을 다시 보내지 않지만, 확인한 결과를 원장에 기록할 수 있다.
  const actionRead = request.method === "GET" && path[0] === "actions";
  if (actionRead && request.headers.get("sec-fetch-site") !== "same-origin") {
    return problem(403, "ORIGIN_DENIED");
  }
  if (path[0] === "resources" && request.nextUrl.search) return problem(400, "INVALID_QUERY");
  // 탭 복귀 시 권한 확인은 폐기 전의 GET 세션 캐시를 재사용하면 안 된다.
  const session = await opsSession(request, actionRead || path[0] === "capabilities");
  if (session.status !== 200) return problem(session.status, "SESSION_REQUIRED");
  if (ticketRequest) return ticket(request, session.secret);

  const token = adminToken();
  if (!token) return problem(503, "UPSTREAM_UNAVAILABLE");
  const headers = new Headers({
    accept: "application/json, application/problem+json",
    "x-admin-token": token,
    // 세션 역할에 따라 백엔드가 보이는 동작(capabilities.actions)과 실행 권한을 좁힌다.
    [ADMIN_ROLES_HEADER]: sessionRolesHeader(),
  });
  let body: string | undefined;
  if (mutation) {
    if (request.headers.get("content-type")?.split(";")[0]?.trim() !== "application/json") {
      return problem(415, "JSON_REQUIRED");
    }
    const value = await smallBody(request);
    if (value === null) return problem(413, "BODY_TOO_LARGE");
    body = value;
    headers.set("content-type", "application/json");
    const idempotency = request.headers.get("idempotency-key");
    if (idempotency !== null) headers.set("idempotency-key", idempotency);
  }
  try {
    const upstream = new URL("/v1/ops/" + path.map(encodeURIComponent).join("/"),
      process.env.WEATHER_API_INTERNAL_URL ?? "http://127.0.0.1:14101");
    upstream.search = request.nextUrl.search;
    const response = await fetch(upstream, {
      method: request.method, headers, body, cache: "no-store", redirect: "error",
      signal: AbortSignal.timeout(30_000),
    });
    const reply = new Headers(PRIVATE);
    for (const name of ["content-type", "x-request-id", "retry-after", "idempotency-replayed"]) {
      const value = response.headers.get(name);
      if (value !== null) reply.set(name, value);
    }
    return new NextResponse(response.body, { headers: reply, status: response.status });
  } catch {
    return problem(502, "UPSTREAM_UNAVAILABLE");
  }
}
