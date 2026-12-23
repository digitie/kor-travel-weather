import { NextRequest } from "next/server";
import { unstable_doesMiddlewareMatch } from "next/experimental/testing/server";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { config, proxy } from "./proxy";
import { POST as login } from "./app/api/auth/login/route";
import { POST as logout } from "./app/api/auth/logout/route";
import { adminSession, SESSION_COOKIE } from "./lib/session";

const secret = "0123456789abcdef0123456789abcdef";
const origin = "https://weather-admin.example.test";
const agent = "weather-session-regression-test";
let cookie: string;

function request(path = "/api/weather/health", method = "GET", includeCookie = true) {
  return new NextRequest(origin + path, {
    method,
    headers: {
      "user-agent": agent,
      origin,
      ...(includeCookie ? { cookie: `${SESSION_COOKIE}=${cookie}` } : {}),
    },
  });
}

beforeEach(async () => {
  for (const [name, value] of Object.entries({
    NODE_ENV: "production", WEATHER_UI_PASSWORD_DB: undefined, WEATHER_UI_PASSWORD_HASH: undefined, WEATHER_UI_USER: "admin", WEATHER_UI_PASSWORD: "test-only-password",
    WEATHER_UI_SESSION_SECRET: secret, WEATHER_UI_PUBLIC_ORIGIN: origin, WEATHER_API_INTERNAL_URL: "http://weather-api.example.test",
    WEATHER_ADMIN_TOKEN: "test-only-admin-token",
  })) vi.stubEnv(name, value);
  cookie = await adminSession().issue("admin", new Headers({ "user-agent": agent }));
});

afterEach(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs(); });

describe("session store failure is distinct from invalid credentials", () => {
  it.each(["/api/weather/health", "/admin/dagster", "/login"])("returns 503 without clearing the valid cookie on %s", async (path) => {
    const fetcher = vi.fn().mockRejectedValue(new Error("store unavailable"));
    vi.stubGlobal("fetch", fetcher);
    const response = await proxy(request(path));
    expect(response.status).toBe(503);
    expect(response.headers.get("cache-control")).toBe("no-store");
    expect(response.headers.get("retry-after")).toBe("5");
    expect(response.headers.has("set-cookie")).toBe(false);
    expect(response.headers.has("location")).toBe(false);
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it("blocks malformed store replies and recovers with the same cookie", async () => {
    const fetcher = vi.fn().mockResolvedValueOnce(Response.json({})).mockResolvedValueOnce(Response.json({ revoked: false }));
    vi.stubGlobal("fetch", fetcher);
    expect((await proxy(request())).status).toBe(503);
    expect((await proxy(request())).headers.get("x-middleware-next")).toBe("1");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("still denies an actually revoked cookie", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({ revoked: true })));
    expect((await proxy(request())).status).toBe(401);
  });

  it("보여 줄 문장과 이동 주소를 준다", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({ revoked: false })));
    const denied = await proxy(request("/api/weather/health", "GET", false));
    expect(await denied.text()).toBe("관리자 UI 인증이 필요합니다.");
    const page = await proxy(request("/admin/dagster?tab=runs", "GET", false));
    expect(page.headers.get("location")).toBe(`${origin}/login?next=%2Fadmin%2Fdagster%3Ftab%3Druns`);
    const back = await proxy(request("/login?next=%2Fweather"));
    expect(back.headers.get("location")).toBe(`${origin}/weather`);
    const outside = await proxy(request("/login?next=https%3A%2F%2Fother.example.test"));
    expect(new URL(outside.headers.get("location")!).origin).toBe(origin);
  });

  it("denies an anonymous request without querying the store", async () => {
    const fetcher = vi.fn(); vi.stubGlobal("fetch", fetcher);
    expect((await proxy(request("/api/weather/health", "GET", false))).status).toBe(401);
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("still blocks cross-origin logout before store access", async () => {
    const fetcher = vi.fn(); vi.stubGlobal("fetch", fetcher);
    const crossOrigin = request("/api/auth/logout", "POST");
    crossOrigin.headers.set("origin", "https://other.example.test");
    expect((await logout(crossOrigin)).status).toBe(403);
    // 거절한 시도의 기록만 남긴다.
    expect(fetcher.mock.calls.map(([url]) => new URL(url).pathname)).toEqual(["/v1/admin/auth-events"]);
  });

  it("does not clear a cookie after a malformed logout acknowledgement", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({})));
    const response = await logout(request("/api/auth/logout", "POST"));
    expect(response.status).toBe(503);
    expect(response.headers.has("set-cookie")).toBe(false);
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({ revoked: false })));
    expect((await proxy(request())).headers.get("x-middleware-next")).toBe("1");
  });

  it("clears the cookie only after a confirmed durable logout", async () => {
    vi.stubGlobal("fetch", vi.fn(async (url: URL) => Response.json({ revoked: url.pathname.endsWith("/revoke") })));
    const response = await logout(request("/api/auth/logout", "POST"));
    expect(response.status).toBe(200);
    expect(response.headers.get("set-cookie")).toContain("Max-Age=0");
  });
});

describe("폐기 확인 캐시와 proxy", () => {
  const next = (response: Response) => response.headers.get("x-middleware-next");

  it("연속 지도 요청은 확인 한 번의 active 판정을 재사용한다", async () => {
    const fetcher = vi.fn().mockImplementation(async () => Response.json({ revoked: false }));
    vi.stubGlobal("fetch", fetcher);
    const responses = await Promise.all([
      proxy(request("/api/weather/v1/weather/markers?location_id=a")),
      proxy(request("/api/weather/v1/weather/markers?location_id=b")),
      proxy(request("/api/weather/v1/weather/locations/a/latest")),
    ]);
    expect(responses.map(next)).toEqual(["1", "1", "1"]);
    expect((await proxy(request("/weather"))).headers.get("x-middleware-next")).toBe("1");
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  /** 폐기를 기억하는 저장소. 로그인 실패 제한과 기록에도 답한다. */
  function store() {
    let revoked = false;
    const fetcher = vi.fn(async (url: URL) => {
      if (url.pathname.endsWith("/session-revocations/revoke")) revoked = true;
      if (url.pathname.includes("/session-revocations/")) return Response.json({ revoked });
      return Response.json({ allowed: true, retry_after: null, cleared: true });
    });
    vi.stubGlobal("fetch", fetcher);
    return () => fetcher.mock.calls.filter(([url]) => url.pathname.endsWith("/session-revocations/check")).length;
  }

  it("로그아웃하면 캐시된 판정이 있어도 다음 요청이 폐기를 바로 본다", async () => {
    const checks = store();
    expect(next(await proxy(request()))).toBe("1");
    expect(next(await proxy(request("/api/auth/logout", "POST")))).toBe("1");
    expect((await logout(request("/api/auth/logout", "POST"))).status).toBe(200);
    expect((await proxy(request())).status).toBe(401);
    expect(checks()).toBe(2);
  });

  it("다시 로그인하면 기존 쿠키도 바로 끝난다", async () => {
    store();
    vi.stubEnv("WEATHER_UI_TRUSTED_PROXY_HOPS", "1");
    await proxy(request());
    const again = new NextRequest(`${origin}/api/auth/login`, {
      method: "POST",
      headers: {
        "user-agent": agent, origin, "content-type": "application/json", "x-forwarded-for": "203.0.113.7",
        cookie: `${SESSION_COOKIE}=${cookie}`,
      },
      body: JSON.stringify({ username: "admin", password: "test-only-password" }),
    });
    expect((await login(again)).status).toBe(200);
    expect((await proxy(request())).status).toBe(401);
  });

  it("다른 Origin의 로그아웃 시도는 캐시를 건드리지 않는다", async () => {
    const fetcher = vi.fn().mockImplementation(async () => Response.json({ revoked: false }));
    vi.stubGlobal("fetch", fetcher);
    await proxy(request());
    const crossOrigin = request("/api/auth/logout", "POST");
    crossOrigin.headers.set("origin", "https://other.example.test");
    await proxy(crossOrigin);
    expect((await logout(crossOrigin)).status).toBe(403);
    expect(next(await proxy(request()))).toBe("1");
    expect(fetcher.mock.calls.filter(([url]) => new URL(url).pathname.endsWith("/check"))).toHaveLength(1);
  });

  it.each(["POST", "PATCH", "PUT", "DELETE"])(
    "상태 변경 %s는 캐시된 active를 쓰지 않아 다른 replica의 로그아웃을 바로 본다", async (method) => {
      const fetcher = vi.fn().mockImplementationOnce(async () => Response.json({ revoked: false }))
        .mockImplementation(async () => Response.json({ revoked: true }));
      vi.stubGlobal("fetch", fetcher);
      expect(next(await proxy(request("/api/weather/v1/weather/markers")))).toBe("1");
      // 다른 replica가 폐기를 기록했다. 같은 쿠키의 GET 캐시는 남아 있어도 write는 거부된다.
      expect((await proxy(request("/api/weather/v1/admin/locations", method))).status).toBe(401);
      expect(fetcher).toHaveBeenCalledTimes(2);
      expect((await proxy(request())).status).toBe(401);
      expect(fetcher).toHaveBeenCalledTimes(3);
    },
  );

  it("상태 변경 요청은 저장소에 매번 묻고 GET 캐시를 채우지 않는다", async () => {
    const fetcher = vi.fn().mockImplementation(async () => Response.json({ revoked: false }));
    vi.stubGlobal("fetch", fetcher);
    expect(next(await proxy(request("/api/weather/v1/admin/locations", "POST")))).toBe("1");
    expect(next(await proxy(request("/api/weather/v1/admin/locations", "POST")))).toBe("1");
    expect(fetcher).toHaveBeenCalledTimes(2);
    expect(next(await proxy(request()))).toBe("1");
    expect(next(await proxy(request()))).toBe("1");
    expect(fetcher).toHaveBeenCalledTimes(3);
  });

  it("저장소 장애 503은 캐시하지 않아 회복 즉시 통과한다", async () => {
    const fetcher = vi.fn().mockRejectedValueOnce(new Error("store unavailable"))
      .mockImplementation(async () => Response.json({ revoked: false }));
    vi.stubGlobal("fetch", fetcher);
    expect((await proxy(request())).status).toBe(503);
    expect(next(await proxy(request()))).toBe("1");
    expect(next(await proxy(request()))).toBe("1");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });
});

describe("proxy matcher", () => {
  const matches = (path: string) => unstable_doesMiddlewareMatch({ config, url: path });

  it.each([
    "/maplibre/maplibre-gl-worker.mjs",
    "/maplibre/maplibre-gl-shared.mjs",
    "/_next/static/chunks/main.js",
    "/favicon.ico",
  ])("공개 정적 자산 %s에는 인증 확인을 실행하지 않는다", (path) => {
    expect(matches(path)).toBe(false);
  });

  it.each([
    "/",
    "/weather",
    "/login",
    "/admin/dagster",
    "/api/weather/v1/weather/markers",
    "/api/weather/v1/admin/locations",
    "/api/auth/logout",
    "/api/dagster/graphql",
    "/api/region-boundary",
    "/maplibre",
    "/maplibre-gl-worker.mjs",
    "/maplibrex/worker.mjs",
    "/api/maplibre/worker.mjs",
    "/weather/maplibre/worker.mjs",
  ])("인증이 필요한 %s는 계속 proxy를 거친다", (path) => {
    expect(matches(path)).toBe(true);
  });
});
