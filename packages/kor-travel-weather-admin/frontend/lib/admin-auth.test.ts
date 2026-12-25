import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { POST as login } from "@/app/api/auth/login/route";
import { POST as logout } from "@/app/api/auth/logout/route";
import { recordAuthEvent } from "./admin-auth";

const PUBLIC = "https://weather-admin.example.test";
const API = "http://weather-api.example.test";
let address = 0;
let warn: ReturnType<typeof vi.spyOn>;

/** Weather API의 실패 제한과 로그인 기록 자리. 실패는 API처럼 묶음마다 세고 주소 전체의 한도만 크다. */
function backend(options: { down?: boolean; events?: () => Promise<Response> } = {}) {
  const state = { buckets: new Set<string>(), events: [] as Record<string, unknown>[], failures: new Map<string, number>() };
  vi.stubGlobal("fetch", vi.fn(async (input: URL | string, init: RequestInit) => {
    const { pathname } = new URL(String(input));
    const body = JSON.parse(String(init.body));
    expect((init.headers as Record<string, string>)["x-admin-token"] ?? new Headers(init.headers).get("x-admin-token")).toBe("test-only-token");
    expect(new Headers(init.headers).get("x-kor-travel-weather-admin-proxy-secret")).toBe("test-only-token");
    if (pathname === "/v1/admin/auth-events") {
      state.events.push(body);
      return options.events ? options.events() : Response.json({ data: {} }, { status: 201 });
    }
    if (pathname.startsWith("/v1/admin/session-revocations/")) return Response.json({ revoked: pathname.endsWith("/revoke") });
    if (options.down) throw new Error("store unavailable");
    state.buckets.add(body.bucket_hash);
    if (pathname.endsWith("/success")) { state.failures.delete(body.bucket_hash); return Response.json({ cleared: true }); }
    const failures = (state.failures.get(body.bucket_hash) ?? 0) + (pathname.endsWith("/failure") ? 1 : 0);
    state.failures.set(body.bucket_hash, failures);
    return Response.json(failures >= (pathname.includes("/network/") ? 20 : 5) ? { allowed: false, retry_after: 600 } : { allowed: true, retry_after: null });
  }));
  return state;
}

function attempt(password: string, headers: Record<string, string> = {}, origin = PUBLIC, username = "admin") {
  return login(new Request(`${origin}/api/auth/login`, {
    method: "POST",
    headers: { origin, "content-type": "application/json", "x-forwarded-for": `198.51.100.1, 203.0.113.${address}`, ...headers },
    body: JSON.stringify({ username, password, next: "/admin/dagster" }),
  }));
}

beforeEach(() => {
  // 실패 수는 프로세스에서 하나라 시험마다 다른 주소를 쓴다.
  address += 1;
  for (const [name, value] of Object.entries({
    NODE_ENV: "production", WEATHER_UI_USER: "admin", WEATHER_UI_PASSWORD: "test-only-password",
    WEATHER_UI_PASSWORD_HASH: undefined, WEATHER_UI_PASSWORD_DB: undefined,
    WEATHER_UI_SESSION_SECRET: "0123456789abcdef0123456789abcdef", WEATHER_UI_PUBLIC_ORIGIN: PUBLIC,
    WEATHER_UI_TRUST_PROXY: "true", WEATHER_UI_TRUSTED_PROXY_HOPS: "",
    WEATHER_API_INTERNAL_URL: API, WEATHER_ADMIN_TOKEN: "test-only-token",
  })) vi.stubEnv(name, value);
  warn = vi.spyOn(console, "warn").mockImplementation(() => {});
});
afterEach(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs(); vi.restoreAllMocks(); });

describe("로그인", () => {
  it("성공하면 쿠키와 갈 곳을 주고, 로그아웃까지 정한 모양으로 기록한다", async () => {
    const state = backend();
    const response = await attempt("test-only-password");
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ ok: true, next: "/admin/dagster" });
    const cookie = response.headers.get("set-cookie")!;
    expect(cookie).toMatch(/^ktw_admin_session=.+; Path=\/; Max-Age=28800; HttpOnly; SameSite=Strict; Secure$/);
    const out = await logout(new Request(`${PUBLIC}/api/auth/logout`, {
      method: "POST", headers: { origin: PUBLIC, cookie: cookie.split(";")[0]!, "x-forwarded-for": `203.0.113.${address}` },
    }));
    expect(out.status).toBe(200);
    const common = { outcome: "success", username: "admin", reason: null, client: `203.0.113.${address}` };
    expect(state.events).toEqual([{ type: "login", ...common }, { type: "logout", ...common }]);
    // 주소는 해시로만 API에 간다.
    expect([...state.buckets]).toEqual(Array(2).fill(expect.stringMatching(/^[0-9a-f]{64}$/)));
  });

  it("다섯 번 틀리면 맞는 비밀번호도 막고, 막힌 것은 한 번만 기록한다", async () => {
    const state = backend();
    for (let i = 0; i < 5; i += 1) expect((await attempt("wrong")).status).toBe(401);
    for (let i = 0; i < 3; i += 1) {
      const blocked = await attempt("test-only-password");
      expect(blocked.status).toBe(429);
      expect(blocked.headers.get("retry-after")).toBe("600");
    }
    expect(state.events.map((event) => event.reason)).toEqual([...Array(5).fill("invalid_credentials"), "rate_limited"]);
    expect(JSON.stringify(state.events)).not.toContain("wrong");
  });

  it.each([
    ["development", PUBLIC], ["production", "http://127.0.0.1:14105"], ["production", PUBLIC],
  ])("%s %s: 한 계정의 실패가 같은 주소의 다른 계정을 막지 않고, 주소 전체는 스무 번에 막는다", async (mode, origin) => {
    vi.stubEnv("NODE_ENV", mode);
    vi.stubEnv("WEATHER_UI_PUBLIC_ORIGIN", origin);
    backend();
    for (let i = 0; i < 5; i += 1) expect((await attempt("wrong", {}, origin, "second")).status).toBe(401);
    expect((await attempt("wrong", {}, origin, "second")).status).toBe(429);
    // 자기 계정으로 로그인해도 다른 계정과 주소 전체의 실패 수는 그대로다.
    expect((await attempt("test-only-password", {}, origin)).status).toBe(200);
    expect((await attempt("wrong", {}, origin, "SECOND")).status).toBe(429);
    for (let i = 0; i < 15; i += 1) expect((await attempt("wrong", {}, origin, `other-${i}`)).status).toBe(401);
    expect((await attempt("test-only-password", {}, origin)).status).toBe(429);
  });

  it("production은 접속 주소를 모르면 세지 않고 거절한다", async () => {
    const state = backend();
    vi.stubEnv("WEATHER_UI_TRUST_PROXY", "false");
    expect((await attempt("test-only-password")).status).toBe(503);
    vi.stubEnv("WEATHER_UI_TRUST_PROXY", "true");
    expect((await attempt("test-only-password", { "x-forwarded-for": "unknown" })).status).toBe(503);
    expect(state.buckets.size).toBe(0);
    // 이 PC에서만 여는 Compose는 한 묶음으로 센다.
    const local = "http://127.0.0.1:14105";
    vi.stubEnv("WEATHER_UI_PUBLIC_ORIGIN", local);
    vi.stubEnv("WEATHER_UI_TRUST_PROXY", "false");
    expect((await attempt("test-only-password", {}, local)).status).toBe(200);
    expect(state.buckets.size).toBe(1);
  });

  it("새 단 수 설정이 옛 설정보다 먼저다", async () => {
    const state = backend();
    vi.stubEnv("WEATHER_UI_TRUSTED_PROXY_HOPS", "2");
    await attempt("test-only-password");
    expect(state.events[0]?.client).toBe("198.51.100.1");
  });

  it("실패 제한 저장소가 답하지 않으면 로그인도 503이다", async () => {
    backend({ down: true });
    const response = await attempt("test-only-password");
    expect(response.status).toBe(503);
    expect(response.headers.has("set-cookie")).toBe(false);
  });
});

describe("로그인 기록", () => {
  const event = { eventType: "login", outcome: "succeeded" } as const;

  it.each([
    ["HTTP 401", () => Promise.resolve(Response.json({ detail: "x" }, { status: 401 }))],
    ["TypeError", () => Promise.reject(new TypeError("fetch failed: private detail"))],
  ])("%s 실패는 던지지 않고 분류만 로그에 남긴다", async (reason, events) => {
    backend({ events });
    await expect(recordAuthEvent(event)).resolves.toBeUndefined();
    const logged = String(warn.mock.calls[0]?.[0]);
    expect(JSON.parse(logged)).toMatchObject({ event: "weather.auth.event_record.failed", reason });
    for (const secret of ["test-only-token", "weather-api.example.test", "private detail"]) expect(logged).not.toContain(secret);
  });

  it("개발 환경에서 백엔드 설정이 없으면 조용히 건너뛴다", async () => {
    backend();
    vi.stubEnv("NODE_ENV", "development");
    vi.stubEnv("WEATHER_ADMIN_TOKEN", "");
    await recordAuthEvent(event);
    expect(fetch).not.toHaveBeenCalled();
    expect(warn).not.toHaveBeenCalled();
    vi.stubEnv("NODE_ENV", "production");
    await recordAuthEvent(event);
    expect(warn).toHaveBeenCalledTimes(1);
  });
});
