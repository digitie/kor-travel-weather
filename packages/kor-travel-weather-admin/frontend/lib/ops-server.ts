import { createHash } from "node:crypto";

import { issueOpsTicket } from "@kor-travel/ui/ops-ticket";
import { NextRequest, NextResponse } from "next/server";

import { adminTokenHeaders } from "@/lib/admin-token-headers";
import { isAllowedOrigin } from "@/lib/origin";
import { adminHeaders, requestAdmin } from "@/lib/route-session";
import { sessionSecret } from "@/lib/session";

const PRIVATE = { "cache-control": "no-store, private" };
const MAX_BODY = 4096;
const SAFE_ID = /^[A-Za-z0-9_:.~-]{1,200}$/;
const READS = new Set([
  "capabilities", "overview", "datasets", "dependencies", "logs", "live/events",
  "calls", "calls/outbound", "calls/inbound", "dagster/catalog", "dagster/runs",
  "dagster/schedules", "failures", "resources", "collections",
]);

function allowed(method: string, path: string[]) {
  if (method === "POST") {
    return path.join("/") === "actions";
  }
  if (method !== "GET") return false;
  if (READS.has(path.join("/"))) return true;
  if (path.length === 2) return ["actions", "calls", "collections", "failures", "timeline"].includes(path[0]);
  if (path[0] === "collections") return path.length === 3 && path[2] === "preview";
  return path[0] === "dagster" && (
    (path.length === 3 && ["runs", "jobs"].includes(path[1]))
    || (path.length === 4 && path[1] === "runs" && ["events", "stall"].includes(path[3]))
  );
}

function problem(status: number, code: string) {
  return NextResponse.json({ status, code }, { status, headers: PRIVATE });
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

/** 실시간 연결의 사용자. 계정마다 다르지만 이름은 드러내지 않는다. */
const liveSubject = (actor: string) => createHash("sha256").update(`weather-ops-live:${actor}`).digest("hex").slice(0, 32);

async function ticket(request: NextRequest, { actor, roles }: { actor: string; roles: readonly string[] }) {
  const origin = httpOrigin(request.headers.get("origin") ?? undefined);
  const origins = (process.env.KT_OPS_LIVE_ALLOWED_ORIGINS ?? "").split(",").map((value) => httpOrigin(value.trim()));
  if (request.headers.get("sec-fetch-site") !== "same-origin" || !origin || !origins.includes(origin)) {
    return problem(403, "ORIGIN_DENIED");
  }
  const config = liveConfig();
  if (!config || config.key === sessionSecret()) {
    return problem(503, "LIVE_UNAVAILABLE");
  }
  const signed = await issueOpsTicket({
    key: config.key, aud: `${config.app}-ops-live`, sub: liveSubject(actor),
    // 다른 계정의 동작까지 담긴 이벤트는 관리자만 받는다(common `ops.live.SCOPE_AUDIT`).
    scopes: ["ops:read", "ops:logs", ...(roles.includes("admin") ? ["ops:audit"] : [])], origin,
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
  const admin = await requestAdmin(request, mutation || actionRead || path[0] === "capabilities");
  if (!admin.ok) return problem(admin.status, admin.status === 403 ? admin.code : "SESSION_REQUIRED");
  if (ticketRequest) return ticket(request, admin);

  const token = adminToken();
  if (!token) return problem(503, "UPSTREAM_UNAVAILABLE");
  const headers = new Headers({
    accept: "application/json, application/problem+json",
    ...adminTokenHeaders(token),
    // 계정의 권한에 따라 백엔드가 보이는 동작(capabilities.actions)과 실행을 좁히고 이름을 기록한다.
    ...adminHeaders(admin),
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
