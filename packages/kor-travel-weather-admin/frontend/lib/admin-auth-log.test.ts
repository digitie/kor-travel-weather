import { NextRequest } from "next/server";
import { afterEach, describe, expect, it, vi } from "vitest";

import { recordAdminAuthEvent, trustedClientIp } from "./admin-auth-log";

const env = {
  NODE_ENV: "production",
  WEATHER_API_INTERNAL_URL: "http://weather-api.example.test/",
  WEATHER_ADMIN_TOKEN: "test-only-token",
};

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("로그인 기록 전송", () => {
  it("admin token 경로로 정리된 본문을 보낸다", async () => {
    const fetcher = vi.fn().mockResolvedValue(Response.json({ data: {} }, { status: 201 }));
    vi.stubGlobal("fetch", fetcher);
    const ok = await recordAdminAuthEvent({
      type: "login",
      outcome: "failure",
      username: ` adm\u0000in${"x".repeat(80)}`,
      reason: "invalid_credentials",
      client: "203.0.113.7",
    }, env);
    expect(ok).toBe(true);
    const [url, init] = fetcher.mock.calls[0];
    expect(url).toBe("http://weather-api.example.test/v1/admin/auth-events");
    expect(init.method).toBe("POST");
    expect(init.headers["x-admin-token"]).toBe("test-only-token");
    const body = JSON.parse(init.body);
    expect(body).toEqual({
      type: "login",
      outcome: "failure",
      username: `admin${"x".repeat(59)}`,
      reason: "invalid_credentials",
      client: "203.0.113.7",
    });
    expect(init.body).not.toContain("password");
  });

  it("형식이 맞지 않는 reason·client는 버린다", async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(null, { status: 201 }));
    vi.stubGlobal("fetch", fetcher);
    await recordAdminAuthEvent({
      type: "logout", outcome: "success", reason: "Bad Reason", client: "1.2.3.4; x",
    }, env);
    const body = JSON.parse(fetcher.mock.calls[0][1].body);
    expect(body.reason).toBeNull();
    expect(body.client).toBeNull();
  });

  it.each([
    ["non-201", () => Promise.resolve(Response.json({ detail: "x" }, { status: 401 }))],
    ["transport", () => Promise.reject(new TypeError("fetch failed: private detail"))],
  ])("%s 실패는 throw하지 않고 원인만 로그에 남긴다", async (reason, reply) => {
    vi.stubGlobal("fetch", vi.fn().mockImplementation(reply));
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    await expect(recordAdminAuthEvent({ type: "login", outcome: "success" }, env)).resolves.toBe(false);
    const logged = String(warn.mock.calls[0][0]);
    expect(JSON.parse(logged).reason).toBe(reason);
    expect(logged).not.toContain("test-only-token");
    expect(logged).not.toContain("weather-api.example.test");
    expect(logged).not.toContain("private detail");
  });

  it("개발 환경에서 백엔드 설정이 없으면 조용히 건너뛴다", async () => {
    const fetcher = vi.fn();
    vi.stubGlobal("fetch", fetcher);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    await expect(
      recordAdminAuthEvent({ type: "login", outcome: "success" }, { NODE_ENV: "development" }),
    ).resolves.toBe(false);
    expect(fetcher).not.toHaveBeenCalled();
    expect(warn).not.toHaveBeenCalled();
  });
});

describe("신뢰 client IP", () => {
  const request = () => new NextRequest("http://localhost/api/auth/login", {
    headers: { "x-forwarded-for": "198.51.100.1, 203.0.113.9" },
  });

  it("신뢰 proxy가 켜져 있을 때만 마지막 hop 주소를 쓴다", () => {
    expect(trustedClientIp(request(), { WEATHER_UI_TRUST_PROXY: "true" })).toBe("203.0.113.9");
    expect(trustedClientIp(request(), {})).toBeNull();
  });
});
