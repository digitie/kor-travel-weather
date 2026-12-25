import { NextRequest } from "next/server";
import { afterEach, beforeEach, expect, test, vi } from "vitest";

import { handleOps } from "@/lib/ops-server";
import { requestAdmin } from "@/lib/route-session";

vi.mock("@/lib/route-session", async (original) => ({
  ...await original<typeof import("@/lib/route-session")>(), requestAdmin: vi.fn(),
}));

const ORIGIN = "https://admin.example.test";
const KEY = "test-only-ticket-signing-key-that-is-unique";
function request(path: string, init: RequestInit = {}) {
  return new NextRequest(ORIGIN + "/api/ops/" + path, {
    method: init.method, body: typeof init.body === "string" ? init.body : undefined,
    headers: {
      origin: ORIGIN, "sec-fetch-site": "same-origin", cookie: "test-session=valid",
      "content-type": "application/json", ...init.headers,
    },
  });
}

beforeEach(() => {
  vi.stubEnv("WEATHER_UI_PUBLIC_ORIGIN", ORIGIN);
  vi.stubEnv("WEATHER_API_INTERNAL_URL", "http://weather-api.example.test");
  vi.stubEnv("WEATHER_ADMIN_TOKEN", "server-token");
  vi.stubEnv("WEATHER_OPS_PUBLIC_API_ORIGIN", "https://weather-api.example.test");
  vi.stubEnv("KT_OPS_LIVE_ALLOWED_ORIGINS", ORIGIN);
  vi.stubEnv("KT_OPS_LIVE_TICKET_SECRET", KEY);
  vi.mocked(requestAdmin).mockResolvedValue({ ok: true, actor: "kim", roles: ["operator"] });
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
  vi.clearAllMocks();
});

test("only known same-origin admin operations can reach Weather", async () => {
  const upstream = vi.fn();
  vi.stubGlobal("fetch", upstream);
  const rogue = await handleOps(request("dagster/graphql", { method: "POST" }), ["dagster", "graphql"]);
  expect(rogue.status).toBe(404);
  const badOrigin = await handleOps(request("actions", { method: "POST", headers: { origin: "https://other.example.test" } }), ["actions"]);
  expect(badOrigin.status).toBe(403);
  vi.mocked(requestAdmin).mockResolvedValueOnce({ ok: false, code: "AUTH_REQUIRED", status: 401 });
  expect((await handleOps(request("capabilities"), ["capabilities"])).status).toBe(401);
  // 탭 복귀 때는 GET 읽기 캐시를 재사용하지 않고 폐기 여부를 확인한다.
  expect(requestAdmin).toHaveBeenCalledWith(expect.anything(), true);
  expect(upstream).not.toHaveBeenCalled();
});

test("resources only forwards an authenticated GET to the fixed snapshot endpoint", async () => {
  const upstream = vi.fn().mockResolvedValue(Response.json({ data: {}, meta: { sources: [] } }));
  vi.stubGlobal("fetch", upstream);
  const path = ["resources"];
  expect((await handleOps(request("resources", { method: "POST" }), path)).status).toBe(404);
  expect((await handleOps(request("resources/query"), [...path, "query"])).status).toBe(404);
  expect((await handleOps(request("resources?query=up"), path)).status).toBe(400);
  vi.mocked(requestAdmin).mockResolvedValueOnce({ ok: false, code: "AUTH_REQUIRED", status: 401 });
  expect((await handleOps(request("resources"), path)).status).toBe(401);
  expect(upstream).not.toHaveBeenCalled();

  const response = await handleOps(request("resources"), path);
  expect(upstream).toHaveBeenCalledTimes(1);
  const [url, options] = upstream.mock.calls[0];
  expect(url.href).toBe("http://weather-api.example.test/v1/ops/resources");
  expect(options).toMatchObject({ method: "GET", cache: "no-store", redirect: "error" });
  expect(options.headers.get("x-admin-token")).toBe("server-token");
  expect(response.headers.get("cache-control")).toContain("no-store");
  expect(await response.json()).toEqual({ data: {}, meta: { sources: [] } });
});

test("admin token stays server-side, and only selected response headers are forwarded", async () => {
  const upstream = vi.fn().mockResolvedValue(Response.json({}, {
    status: 202,
    headers: { "set-cookie": "upstream=value", "x-request-id": "api-id", "idempotency-replayed": "true" },
  }));
  vi.stubGlobal("fetch", upstream);
  const response = await handleOps(request("actions", { method: "POST", body: "{}", headers: {
    authorization: "Bearer fake", "x-request-id": "browser-id", "x-admin-token": "browser-token", "x-kor-travel-weather-admin-proxy-secret": "browser-token",
    "x-kor-travel-weather-actor": "forged",
    "idempotency-key": "chosen-key",
  } }), ["actions"]);
  const [url, options] = upstream.mock.calls[0];
  expect(url.href).toBe("http://weather-api.example.test/v1/ops/actions");
  expect(options.headers.get("x-admin-token")).toBe("server-token");
  expect(options.headers.get("idempotency-key")).toBe("chosen-key");
  expect(options.headers.get("x-weather-admin-actor")).toBe("kim");
  expect(options.headers.get("x-kor-travel-weather-actor")).toBe("kim");
  expect(options.headers.get("x-kor-travel-weather-admin-proxy-secret")).toBe("server-token");
  expect(options.headers.get("x-kor-travel-weather-roles")).toBe("operator");
  for (const name of ["authorization", "x-request-id", "origin", "cookie"]) {
    expect(options.headers.get(name)).toBeNull();
  }
  expect(options.redirect).toBe("error");
  expect(requestAdmin).toHaveBeenCalledWith(expect.anything(), true);
  expect(response.headers.get("x-request-id")).toBe("api-id");
  expect(response.headers.get("idempotency-replayed")).toBe("true");
  expect(response.headers.get("set-cookie")).toBeNull();
  expect(response.headers.get("cache-control")).toContain("no-store");
});

test("ticket requires same-origin fetch metadata, fresh session and a distinct key", async () => {
  const path = ["live", "ticket"];
  const cross = await handleOps(request("live/ticket", { method: "POST", headers: { "sec-fetch-site": "same-site" } }), path);
  expect(cross.status).toBe(403);
  const response = await handleOps(request("live/ticket", { method: "POST" }), path);
  expect(response.status).toBe(200);
  const { ticket } = await response.json();
  const claim = JSON.parse(Buffer.from(ticket.split(".")[1], "base64url").toString());
  expect(claim).toMatchObject({ aud: "weather-ops-live", origin: ORIGIN, sub: expect.stringMatching(/^[0-9a-f]{32}$/) });
  // 운영자의 ticket에는 다른 계정의 동작을 받는 권한이 없다.
  expect(claim.scopes).toEqual(["ops:read", "ops:logs"]);
  vi.mocked(requestAdmin).mockResolvedValueOnce({ ok: true, actor: "lee", roles: ["admin", "operator"] });
  const admin = await (await handleOps(request("live/ticket", { method: "POST" }), path)).json();
  expect(JSON.parse(Buffer.from(admin.ticket.split(".")[1], "base64url").toString()).scopes)
    .toEqual(["ops:read", "ops:logs", "ops:audit"]);
  expect(claim.exp - claim.iat).toBe(30);
  expect(requestAdmin).toHaveBeenCalledWith(expect.anything(), true);
  vi.stubEnv("WEATHER_UI_SESSION_SECRET", KEY);
  expect((await handleOps(request("live/ticket", { method: "POST" }), path)).status).toBe(503);
});

test("oversize action payloads stop in the BFF", async () => {
  const upstream = vi.fn();
  vi.stubGlobal("fetch", upstream);
  const response = await handleOps(request("actions", { method: "POST", body: "x".repeat(4097) }), ["actions"]);
  expect(response.status).toBe(413);
  expect(upstream).not.toHaveBeenCalled();
});

test("persisted result requery uses a fresh session and never sends a mutation", async () => {
  const upstream = vi.fn().mockResolvedValue(Response.json({ data: { result: "unknown" } }));
  vi.stubGlobal("fetch", upstream);
  const path = ["actions", "sample-id"];
  const outside = await handleOps(request("actions/sample-id", { headers: { "sec-fetch-site": "same-site" } }), path);
  expect(outside.status).toBe(403);
  const response = await handleOps(request("actions/sample-id"), path);
  expect(response.status).toBe(200);
  expect(upstream.mock.calls[0][0].pathname).toBe("/v1/ops/actions/sample-id");
  expect(upstream.mock.calls[0][1]).toMatchObject({ method: "GET", body: undefined });
  expect(requestAdmin).toHaveBeenCalledWith(expect.anything(), true);
});

test("collection screens reach only the read routes and keep the previewed cron", async () => {
  const upstream = vi.fn().mockImplementation(async () => Response.json({ data: {} }));
  vi.stubGlobal("fetch", upstream);
  for (const path of [["collections"], ["collections", "timeline"], ["collections", "live"], ["collections", "daily_job"]]) {
    expect((await handleOps(request(path.join("/")), path)).status).toBe(200);
  }
  const preview = ["collections", "daily_job", "preview"];
  await handleOps(request(preview.join("/") + "?cron=47+0%2C12+*+*+*"), preview);
  const url = upstream.mock.calls.at(-1)![0] as URL;
  expect(url.pathname).toBe("/v1/ops/collections/daily_job/preview");
  expect(url.searchParams.get("cron")).toBe("47 0,12 * * *");
  for (const path of [["collections", "daily_job", "other"], ["collections", "daily_job", "preview", "x"]]) {
    expect((await handleOps(request(path.join("/")), path)).status).toBe(404);
  }
  expect((await handleOps(request("collections", { method: "POST" }), ["collections"])).status).toBe(404);
  expect(upstream).toHaveBeenCalledTimes(5);
});
