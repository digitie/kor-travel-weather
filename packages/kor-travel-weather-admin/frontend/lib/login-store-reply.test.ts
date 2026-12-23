import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { sharedLoginFailures } from "./admin-auth";

const bucket = "a".repeat(64);
const allowed = { allowed: true };
beforeEach(() => {
  vi.stubEnv("WEATHER_API_INTERNAL_URL", "http://weather-api.example.test");
  vi.stubEnv("WEATHER_ADMIN_TOKEN", "test-only-token");
  vi.spyOn(console, "warn").mockImplementation(() => {});
});
afterEach(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs(); vi.restoreAllMocks(); });

/** 답을 믿을 수 없으면 `false`. */
const settle = (reply: Promise<unknown>) => reply.catch(() => false);

describe.each([sharedLoginFailures.check, sharedLoginFailures.recordFailure])("login rate limit reply", (lookup) => {
  it.each([
    [{ allowed: true, retry_after: null }, allowed],
    [{ allowed: false, retry_after: 10 }, { allowed: false, retryAfterSeconds: 10 }],
    [{}, false],
    [[], false],
    [null, false],
    [{ allowed: true }, false],
    [{ retry_after: null }, false],
    [{ allowed: "true", retry_after: null }, false],
    [{ allowed: true, retry_after: 10 }, false],
    [{ allowed: false, retry_after: null }, false],
    [{ allowed: false, retry_after: "10" }, false],
    [{ allowed: false, retry_after: 0 }, false],
    [{ allowed: false, retry_after: -1 }, false],
    [{ allowed: false, retry_after: 1.5 }, false],
    [{ allowed: false, retry_after: 86401 }, false],
  ])("validates the decision and delay together for %j", async (payload, expected) => {
    const fetcher = vi.fn().mockResolvedValue(Response.json(payload)); vi.stubGlobal("fetch", fetcher);
    await expect(settle(lookup(bucket))).resolves.toEqual(expected);
    expect(fetcher).toHaveBeenCalledTimes(1);
  });
});

describe("durable login success acknowledgement", () => {
  it.each([
    [{ cleared: true }, undefined],
    [{ cleared: false }, false],
    [{ cleared: "true" }, false],
    [{}, false],
    [[], false],
    [null, false],
  ])("requires cleared=true for %j", async (payload, expected) => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json(payload)));
    await expect(settle(sharedLoginFailures.clear(bucket))).resolves.toEqual(expected);
  });
});
