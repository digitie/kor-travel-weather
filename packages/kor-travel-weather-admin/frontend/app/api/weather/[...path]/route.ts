import { NextRequest } from "next/server";

import { adminTokenHeaders } from "@/lib/admin-token-headers";
import { adminHeaders, authenticatedAdmin, deniedResponse, routeAdmin } from "@/lib/route-session";

const apiBase = () => process.env.WEATHER_API_INTERNAL_URL ?? "http://127.0.0.1:14101";
const MAX_PROXY_BODY_BYTES = 1_048_576;
// 모든 GET은 응답 헤더 수신 총예산 15초를 쓴다. 공개 조회의 API DB 마감(기본 15초)과 같아
// 느린 조회는 API 503 또는 이 504로 끝나고, 둘 다 retry-after를 브라우저에 전달해 다시 시도하게
// 한다(API 응답의 retry-after는 그대로 넘긴다). 관리 GET은 API에 DB 마감이 없어 이 504 뒤
// 브라우저가 다시 보내지 않는다(lib/api.ts timeoutRetryAllowed).
// 위치 목록과 설정(외부 API 키 상태)의 읽기만 이 예산 안에서 헤더 전 전송 장애를 한 번 복구한다.
// headers 이후 stream과 관리 write(POST/PATCH/PUT/DELETE)에는 상한을 두지 않는다.
const READ_HEADERS_BUDGET_MS = 15_000;
const RECOVERABLE_READ_PATHS = new Set([
  "v1/weather/locations",
  "v1/admin/settings",
]);
/** `v1/` 밖에서 중계하는 경로. 관리 화면의 서버 상태·시작 준비 표시가 읽는다. */
const STATUS_PATHS = new Set(["health", "ready"]);
const TRANSIENT_CODES = new Set(["UND_ERR_SOCKET", "ECONNRESET", "EPIPE"]);
const NULL_BODY_STATUSES = new Set([204, 304]);

function transientCode(error: unknown): string | null {
  if (!(error instanceof TypeError) || !("cause" in error)) return null;
  const cause = error.cause;
  if (typeof cause !== "object" || cause === null || !("code" in cause)) return null;
  return typeof cause.code === "string" && TRANSIENT_CODES.has(cause.code) ? cause.code : null;
}

function unavailable(status: 499 | 503 | 504) {
  return Response.json(
    { detail: status === 499 ? "요청이 취소되었습니다." : "날씨 서버 응답을 받지 못했습니다. 잠시 후 다시 시도하세요." },
    { status, headers: { "cache-control": "no-store, private", ...(status === 499 ? {} : { "retry-after": "1" }) } },
  );
}

async function readBody(request: NextRequest): Promise<ArrayBuffer | null | undefined> {
  if (request.method === "GET" || request.method === "HEAD") return undefined;
  const declaredLength = Number(request.headers.get("content-length") ?? 0);
  if (Number.isFinite(declaredLength) && declaredLength > MAX_PROXY_BODY_BYTES) return null;
  const reader = request.body?.getReader();
  if (!reader) return new ArrayBuffer(0);
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const next = await reader.read();
      if (next.done) break;
      total += next.value.byteLength;
      if (total > MAX_PROXY_BODY_BYTES) {
        await reader.cancel();
        return null;
      }
      chunks.push(next.value);
    }
  } finally {
    reader.releaseLock();
  }
  const body = new ArrayBuffer(total);
  const bytes = new Uint8Array(body);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
}

// Next catchall은 이미 decoding한 segment를 준다. URL이 dot/separator/percent를
// 다시 해석할 여지를 남기지 않고, 서비스 경로는 서버 토큰 대입 전에 거부한다.
function browserProxyPathAllowed(path: string[], method: string): boolean {
  if (path.length === 0 || path.some((part) =>
    !part || part === "." || part === ".." || /[%\\/\s?#\u0000-\u001f\u007f]/u.test(part)
  )) return false;
  // 중계는 `v1/` API와 관리 화면이 쓰는 상태 점검 둘만 연다. 그 밖의 서버 경로는 토큰을 붙이기 전에 막는다.
  if (path[0] !== "v1") {
    return path.length === 1 && STATUS_PATHS.has(path[0]) && (method === "GET" || method === "HEAD");
  }
  if (path[1] === "service") return false;
  // 좌표·코드 조회는 동시성·응답 크기·도형 검사를 거치는 전용 BFF만 호출한다.
  if (path[1] === "admin" && path[2] === "region-boundary") return false;
  // 로그인 경계(세션 폐기·로그인 rate-limit)는 역할 없이 token만 요구하는 서버 내부 경로다.
  if (path[1] === "admin"
      && (path[2] === "session-revocations" || path[2] === "login-rate-limit")) return false;
  // 로그인 기록은 로그인·로그아웃 route가 서버에서만 남긴다. 브라우저는 읽기만 한다.
  return !(path.join("/") === "v1/admin/auth-events" && method !== "GET" && method !== "HEAD");
}

async function proxy(request: NextRequest, context: { params: Promise<{ path: string[] }> }) {
  const { path } = await context.params;
  // 외부·서비스 인증과 로그인 세션을 섞거나 키가 든 주소를 API로 전달하지 않는다.
  if (request.nextUrl.searchParams.has("key") || request.headers.has("x-ktw-api-key")
      || request.headers.has("x-kor-travel-weather-service-token")
      || !browserProxyPathAllowed(path, request.method)) {
    return Response.json({ detail: "요청 경로를 찾을 수 없습니다." }, {
      status: 404, headers: { "cache-control": "no-store, private" },
    });
  }
  if (request.signal.aborted) return unavailable(499);
  const protectedRead = path[1] === "weather" || (path[1] === "admin" && path[2] === "public-api-keys");
  const admin = await (protectedRead ? authenticatedAdmin(request) : routeAdmin(request));
  if (!admin.ok) return deniedResponse(admin);
  const target = new URL(`${apiBase()}/${path.join("/")}`);
  // Preserve repeated query keys such as marker batches (`location_id`);
  // `set()` would silently forward only the last requested location.
  request.nextUrl.searchParams.forEach((value, key) => target.searchParams.append(key, value));
  // Forward only harmless content negotiation headers. In particular, do not
  // leak the browser's Basic-Auth header/cookies to the backend; the proxy
  // supplies the server-side admin token below.
  const headers = new Headers();
  for (const name of ["accept", "content-type", "if-none-match", "x-request-id"]) {
    const value = request.headers.get(name);
    if (value) headers.set(name, value);
  }
  const token = process.env.WEATHER_ADMIN_TOKEN ?? process.env.KOR_TRAVEL_WEATHER_ADMIN_TOKEN ?? "";
  for (const [name, value] of Object.entries(adminTokenHeaders(token))) headers.set(name, value);
  // 위에서 확인한 계정의 이름과 권한. 백엔드가 작업 기록과 권한 판정에 쓴다. 브라우저가 보낸 같은 header는
  // 위 허용 목록에서 이미 버렸다.
  for (const [name, value] of Object.entries(adminHeaders(admin))) headers.set(name, value);
  const body = await readBody(request);
  if (body === null) {
    return Response.json(
      { detail: "요청 본문이 너무 큽니다." },
      { status: 413, headers: { "cache-control": "no-store" } },
    );
  }
  const boundedRead = request.method === "GET";
  const recoverRead = boundedRead && RECOVERABLE_READ_PATHS.has(path.join("/"));
  const upstream = new AbortController();
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  let timedOut = false;
  const deadline = performance.now() + READ_HEADERS_BUDGET_MS;
  // event-loop가 밀려 timer callback보다 fetch가 먼저 재개돼도 총예산을 지킨다.
  const expired = () => timedOut || (boundedRead && performance.now() >= deadline);
  const timer = boundedRead ? setTimeout(() => {
    timedOut = true;
    upstream.abort();
  }, READ_HEADERS_BUDGET_MS) : undefined;
  const cleanup = () => {
    clearTimeout(timer);
    request.signal.removeEventListener("abort", abort);
  };
  const abort = () => {
    upstream.abort();
    // downstream이 더 읽지 않아도 취소 자체가 reader와 listener를 회수한다.
    const activeReader = reader;
    if (activeReader) {
      void activeReader.cancel().catch(() => {}).finally(() => {
        activeReader.releaseLock();
        if (reader === activeReader) reader = undefined;
        cleanup();
      });
    } else cleanup();
  };
  request.signal.addEventListener("abort", abort, { once: true });
  if (request.signal.aborted) abort();

  for (let attempt = 1; attempt <= (recoverRead ? 2 : 1); attempt += 1) {
    try {
      if (request.signal.aborted) { cleanup(); return unavailable(499); }
      if (expired()) { upstream.abort(); cleanup(); return unavailable(504); }
      const response = await fetch(target, {
        method: request.method, headers, body, cache: "no-store", redirect: "error", signal: upstream.signal,
      });
      // HTTP status는 재시도하지 않는다. body를 받은 뒤에도 새 제한을 부과하지 않는다.
      clearTimeout(timer);
      if (request.signal.aborted || expired()) {
        upstream.abort();
        await response.body?.cancel().catch(() => {});
        cleanup();
        return unavailable(request.signal.aborted ? 499 : 504);
      }
      let forwardedBody: ReadableStream<Uint8Array> | null = null;
      if (NULL_BODY_STATUSES.has(response.status)) {
        // 304(If-None-Match 일치)·204는 본문이 없어야 한다. Response 생성자는 본문이 있으면 거부한다.
        await response.body?.cancel().catch(() => {});
        cleanup();
      } else if (response.body) {
        reader = response.body.getReader();
        const bodyReader = reader;
        forwardedBody = new ReadableStream<Uint8Array>({
          async pull(controller) {
            try {
              const result = await bodyReader.read();
              if (request.signal.aborted) throw new DOMException("Request cancelled", "AbortError");
              if (result.done) {
                controller.close();
                bodyReader.releaseLock();
                cleanup();
              } else controller.enqueue(result.value);
            } catch {
              // 일부 body가 이미 전달됐을 수 있어 재시도하거나503 body로 바꾸지 않는다.
              controller.error(new TypeError("날씨 서버 응답 전송이 중단됐습니다."));
              await bodyReader.cancel().catch(() => {});
              bodyReader.releaseLock();
              cleanup();
            }
          },
          async cancel() {
            upstream.abort();
            try { await bodyReader.cancel(); } finally { bodyReader.releaseLock(); cleanup(); }
          },
        });
      } else cleanup();
      const forwardedHeaders: Record<string, string> = {
        "content-type": response.headers.get("content-type") ?? "application/json",
        "cache-control": "no-store, private",
        "x-request-id": response.headers.get("x-request-id") ?? "",
      };
      // API 503(READ_TIMEOUT·POOL_BUSY·DB_UNAVAILABLE 등)의 대기 신호를 브라우저 재시도가 따르게 한다.
      const retryAfter = response.headers.get("retry-after");
      if (retryAfter) forwardedHeaders["retry-after"] = retryAfter;
      // 위치 카탈로그의 내용 ETag를 브라우저가 보관했다가 If-None-Match로 다시 보낸다(호출 검토 B12).
      // cache-control은 그대로 no-store라 브라우저 HTTP 캐시가 본문을 저장하지 않는다.
      const etag = response.headers.get("etag");
      if (etag) forwardedHeaders.etag = etag;
      return new Response(forwardedBody, { status: response.status, headers: forwardedHeaders });
    } catch (error) {
      if (request.signal.aborted || expired()) {
        upstream.abort();
        cleanup();
        return unavailable(request.signal.aborted ? 499 : 504);
      }
      const code = transientCode(error);
      if (recoverRead && attempt === 1 && code !== null) continue;
      // Error/cause/URL/header는 기록하지 않는다. 고정 allowlist category만 남긴다.
      console.warn("weather_proxy_transport_failure", { category: code ?? "unclassified", attempt });
      cleanup();
      return unavailable(503);
    }
  }
  cleanup();
  return unavailable(503);
}

// react-doctor-disable-next-line react-doctor/nextjs-no-side-effect-in-get-handler -- readBody의 bytes.set은 POST 본문의 로컬 Uint8Array 복사이며 GET은 즉시 반환한다.
export const GET = proxy;
export const POST = proxy;
export const PATCH = proxy;
export const PUT = proxy;
export const DELETE = proxy;
