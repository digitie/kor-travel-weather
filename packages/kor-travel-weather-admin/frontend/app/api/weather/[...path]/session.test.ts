import { NextRequest } from "next/server";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { adminSession, SESSION_COOKIE } from "@/lib/session";

import { GET as boundary } from "../../region-boundary/route";
import { GET, PATCH, POST } from "./route";

// proxy를 거치지 않고 route만 부른다. 중계는 앞단의 확인에 기대지 않고 스스로 세션과 경로를 본다.
const origin = "https://weather-admin.example.test";
const agent = "weather-route-session-test";
const secret = "0123456789abcdef0123456789abcdef";
const context = (path: string[]) => ({ params: Promise.resolve({ path }) });
let cookie: string;

function request(path: string, init: { method?: string; cookie?: string; origin?: string } = {}) {
  const method = init.method ?? "GET";
  return new NextRequest(`${origin}/api/${path}`, {
    method,
    headers: {
      "user-agent": agent, origin: init.origin ?? origin,
      ...(init.cookie ? { cookie: `${SESSION_COOKIE}=${init.cookie}` } : {}),
    },
    ...(method === "GET" ? {} : { body: "{}" }),
  });
}

/** 세션 저장소 확인과 API 중계를 나눠 답한다. */
function upstream(revoked: boolean | "down") {
  const relayed: string[] = [];
  const fetcher = vi.fn(async (input: URL | string) => {
    const url = String(input);
    if (url.includes("/session-revocations/check")) {
      if (revoked === "down") throw new Error("store unavailable");
      return Response.json({ revoked });
    }
    relayed.push(new URL(url).pathname);
    return Response.json({ data: [] });
  });
  vi.stubGlobal("fetch", fetcher);
  return relayed;
}

beforeEach(async () => {
  for (const [name, value] of Object.entries({
    NODE_ENV: "production", WEATHER_UI_USER: "admin", WEATHER_UI_PASSWORD: "test-only-password",
    WEATHER_UI_SESSION_SECRET: secret, WEATHER_UI_PUBLIC_ORIGIN: origin,
    WEATHER_API_INTERNAL_URL: "http://weather-api.example.test", WEATHER_ADMIN_TOKEN: "test-only-admin-token",
  })) vi.stubEnv(name, value);
  cookie = await adminSession().issue("admin", new Headers({ "user-agent": agent }));
});

afterEach(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs(); });

describe("날씨 API 중계의 세션 확인", () => {
  const path = ["v1", "weather", "locations"];

  it("세션이 없거나 서명이 틀리면 중계하지 않는다", async () => {
    const relayed = upstream(false);
    for (const value of [undefined, "forged.value"]) {
      const response = await GET(request("weather/v1/weather/locations", { cookie: value }), context(path));
      expect(response.status).toBe(401);
      expect(response.headers.get("cache-control")).toContain("no-store");
    }
    expect(relayed).toEqual([]);
  });

  it("폐기된 세션은 401, 저장소를 확인하지 못하면 503이다", async () => {
    const relayed = upstream(true);
    expect((await GET(request("weather/v1/weather/locations", { cookie }), context(path))).status).toBe(401);
    upstream("down");
    const response = await GET(request("weather/v1/weather/locations", { cookie }), context(path));
    expect(response.status).toBe(503);
    expect(response.headers.get("retry-after")).toBe("5");
    expect(relayed).toEqual([]);
  });

  it("유효한 세션은 중계하고, 다른 출처의 변경 요청은 막는다", async () => {
    const relayed = upstream(false);
    expect((await GET(request("weather/v1/weather/locations", { cookie }), context(path))).status).toBe(200);
    const settings = ["v1", "admin", "settings"];
    const foreign = request("weather/v1/admin/settings", { method: "PATCH", cookie, origin: "https://other.example.test" });
    expect((await PATCH(foreign, context(settings))).status).toBe(403);
    const own = request("weather/v1/admin/settings", { method: "PATCH", cookie });
    expect((await PATCH(own, context(settings))).status).toBe(200);
    expect(relayed).toEqual(["/v1/weather/locations", "/v1/admin/settings"]);
  });

  it("행정 경계 조회도 세션이 없으면 원천을 부르지 않는다", async () => {
    const relayed = upstream(false);
    const response = await boundary(request("region-boundary?lat=37.5&lon=127&level=sido"));
    expect(response.status).toBe(401);
    expect(relayed).toEqual([]);
  });
});

describe("날씨 API 중계의 경로 허용 목록", () => {
  it.each([["metrics"], ["docs"], ["openapi.json"], ["version"], ["v2", "weather"], ["V1", "weather"], ["health", "x"]])(
    "%s 경로는 세션이 있어도 중계하지 않는다", async (...path) => {
      const relayed = upstream(false);
      const response = await GET(request(`weather/${path.join("/")}`, { cookie }), context(path));
      expect(response.status).toBe(404);
      expect(relayed).toEqual([]);
    },
  );

  it("상태 점검 둘은 읽기만 중계한다", async () => {
    const relayed = upstream(false);
    for (const path of [["health"], ["ready"]]) {
      expect((await GET(request(`weather/${path[0]}`, { cookie }), context(path))).status).toBe(200);
      const write = request(`weather/${path[0]}`, { method: "PATCH", cookie });
      expect((await PATCH(write, context(path))).status).toBe(404);
    }
    expect(relayed).toEqual(["/health", "/ready"]);
  });
});

it.each(["production", "development"])("외부 키 경로는 %s에서도 세션·출처를 확인한다", async (env) => {
  vi.stubEnv("NODE_ENV", env);
  const relayed = upstream(false);
  const path = ["v1", "admin", "public-api-keys"];
  const url = "weather/" + path.join("/");
  expect((await GET(request(url), context(path))).status).toBe(401);
  expect((await GET(request("weather/v1/weather/locations"), context(["v1", "weather", "locations"]))).status).toBe(401);
  const foreign = request(url, { method: "POST", cookie, origin: "https://other.example.test" });
  expect((await POST(foreign, context(path))).status).toBe(403);
  expect(relayed).toEqual([]);
  const issued = await POST(request(url, { method: "POST", cookie }), context(path));
  expect(issued.status).toBe(200);
  expect(issued.headers.get("cache-control")).toContain("no-store");
  expect(relayed).toEqual(["/v1/admin/public-api-keys"]);
});
