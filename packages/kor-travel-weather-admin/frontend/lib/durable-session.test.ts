import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { adminSession, SESSION_COOKIE, sessionCheckCacheTtlMs, sessionRevocations } from "./session";

const CACHE = "WEATHER_UI_SESSION_CHECK_CACHE_SECONDS";
// 캐시는 프로세스에서 하나라 시험끼리 쿠키 값이 겹치지 않게 한다.
let run = 0;
const ref = (name: string) => ({ sid: name, exp: 4_000_000_000, token: `${name}#${run}` });
const check = (name: string, options: { fresh?: boolean } = {}) =>
  sessionRevocations().isRevoked(ref(name), options).then((revoked) => (revoked ? "revoked" : "active"), () => "unavailable");
const revoke = (name: string) => sessionRevocations().revoke(ref(name)).then(() => true, () => false);
const forget = (name: string) => sessionRevocations().forget?.(ref(name));

beforeEach(() => {
  run += 1;
  for (const [name, value] of Object.entries({
    NODE_ENV: "production", WEATHER_UI_USER: "admin", WEATHER_UI_SESSION_SECRET: "0123456789abcdef0123456789abcdef",
    WEATHER_API_INTERNAL_URL: "http://weather-api.example.test", WEATHER_ADMIN_TOKEN: "test-only-admin-token",
  })) vi.stubEnv(name, value);
});

afterEach(() => {
  vi.unstubAllEnvs();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("durable session store contract", () => {
  it.each([
    [{ revoked: false }, "active"],
    [{ revoked: true }, "revoked"],
    [{}, "unavailable"],
    [[], "unavailable"],
    [null, "unavailable"],
    [{ revoked: "true" }, "unavailable"],
    [{ revoked: 0 }, "unavailable"],
  ])("validates the complete read decision for %j", async (payload, expected) => {
    const fetcher = vi.fn().mockResolvedValue(Response.json(payload));
    vi.stubGlobal("fetch", fetcher);
    await expect(check("test-session")).resolves.toBe(expected);
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(fetcher.mock.calls[0]?.[1]).toMatchObject({ cache: "no-store" });
  });

  it.each([401, 403, 500, 503])("blocks an HTTP %s without revoking a session", async (status) => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({ revoked: false }, { status })));
    await expect(check("test-session")).resolves.toBe("unavailable");
  });

  it("blocks an invalid JSON reply", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response("not-json")));
    await expect(check("test-session")).resolves.toBe("unavailable");
  });

  it("allows a slow successful lookup inside the bounded budget", async () => {
    vi.useFakeTimers();
    const fetcher = vi.fn((_url: string, init: RequestInit) => new Promise<Response>((resolve, reject) => {
      const timer = setTimeout(() => resolve(Response.json({ revoked: false })), 1500);
      init.signal?.addEventListener("abort", () => { clearTimeout(timer); reject(new Error("aborted")); });
    }));
    vi.stubGlobal("fetch", fetcher);
    const pending = check("test-session");
    await vi.advanceTimersByTimeAsync(1500);
    await expect(pending).resolves.toBe("active");
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("stops an unavailable lookup after five seconds without retrying", async () => {
    vi.useFakeTimers();
    const fetcher = vi.fn((_url: string, init: RequestInit) => new Promise<Response>((_resolve, reject) => {
      init.signal?.addEventListener("abort", () => reject(new Error("aborted")));
    }));
    vi.stubGlobal("fetch", fetcher);
    const pending = check("test-session");
    await vi.advanceTimersByTimeAsync(4999);
    expect(fetcher.mock.calls[0]?.[1].signal?.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    await expect(pending).resolves.toBe("unavailable");
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("does not cache an earlier authorization decision when the cache is disabled", async () => {
    vi.stubEnv(CACHE, "0");
    const fetcher = vi.fn().mockResolvedValueOnce(Response.json({ revoked: false }))
      .mockResolvedValueOnce(Response.json({ revoked: true }));
    vi.stubGlobal("fetch", fetcher);
    await expect(check("same-session")).resolves.toBe("active");
    await expect(check("same-session")).resolves.toBe("revoked");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("blocks incomplete production configuration before network access", async () => {
    vi.stubEnv("WEATHER_ADMIN_TOKEN", "");
    const fetcher = vi.fn();
    vi.stubGlobal("fetch", fetcher);
    await expect(check("test-session")).resolves.toBe("unavailable");
    expect(fetcher).not.toHaveBeenCalled();
  });

  it.each([
    [{ revoked: true }, true],
    [{ revoked: false }, false],
    [{}, false],
    [[], false],
    [null, false],
    [{ revoked: "true" }, false],
  ])("requires a durable logout acknowledgement for %j", async (payload, expected) => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json(payload)));
    await expect(revoke("test-session")).resolves.toBe(expected);
  });
});

describe("durable 세션 확인 캐시", () => {
  const active = () => Response.json({ revoked: false });
  const revoked = () => Response.json({ revoked: true });

  it.each([
    [undefined, 10_000], ["", 10_000], ["0", 0], ["5", 5_000], ["2.5", 2_500],
    ["600", 60_000], ["abc", 0], ["-1", 0],
  ])("WEATHER_UI_SESSION_CHECK_CACHE_SECONDS=%j는 %ims로 해석한다", (value, expected) => {
    vi.stubEnv(CACHE, value);
    expect(sessionCheckCacheTtlMs()).toBe(expected);
  });

  it("active 판정은 TTL 동안만 재사용하고 만료 뒤 다시 확인한다", async () => {
    vi.useFakeTimers();
    const fetcher = vi.fn().mockImplementation(async () => active());
    vi.stubGlobal("fetch", fetcher);
    await expect(check("cached-session")).resolves.toBe("active");
    await vi.advanceTimersByTimeAsync(9_999);
    await expect(check("cached-session")).resolves.toBe("active");
    expect(fetcher).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    await expect(check("cached-session")).resolves.toBe("active");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("설정한 TTL을 따른다", async () => {
    vi.useFakeTimers();
    const fetcher = vi.fn().mockImplementation(async () => active());
    vi.stubGlobal("fetch", fetcher);
    vi.stubEnv(CACHE, "2");
    await check("short-session");
    await vi.advanceTimersByTimeAsync(1_999);
    await check("short-session");
    expect(fetcher).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    await check("short-session");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("revoked 판정은 저장하지 않는다", async () => {
    const fetcher = vi.fn().mockImplementationOnce(async () => revoked())
      .mockImplementationOnce(async () => revoked());
    vi.stubGlobal("fetch", fetcher);
    await expect(check("revoked-session")).resolves.toBe("revoked");
    await expect(check("revoked-session")).resolves.toBe("revoked");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("저장소 장애는 저장하지 않고 다음 요청에서 다시 확인한다", async () => {
    const fetcher = vi.fn().mockRejectedValueOnce(new Error("store unavailable"))
      .mockResolvedValueOnce(Response.json({ revoked: false }, { status: 503 }))
      .mockImplementation(async () => active());
    vi.stubGlobal("fetch", fetcher);
    await expect(check("flaky-session")).resolves.toBe("unavailable");
    await expect(check("flaky-session")).resolves.toBe("unavailable");
    await expect(check("flaky-session")).resolves.toBe("active");
    await expect(check("flaky-session")).resolves.toBe("active");
    expect(fetcher).toHaveBeenCalledTimes(3);
  });

  it("같은 쿠키의 동시 확인은 요청 하나를 공유한다", async () => {
    let release!: (response: Response) => void;
    const fetcher = vi.fn().mockImplementationOnce(() => new Promise<Response>((resolve) => { release = resolve; }));
    vi.stubGlobal("fetch", fetcher);
    const pending = Array.from({ length: 5 }, () => check("burst-session"));
    expect(fetcher).toHaveBeenCalledTimes(1);
    release(active());
    await expect(Promise.all(pending)).resolves.toEqual(Array(5).fill("active"));
    await expect(check("burst-session")).resolves.toBe("active");
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it("공유한 확인이 실패하면 모두 fail-closed이고 다음 요청은 새로 확인한다", async () => {
    let release!: (response: Response) => void;
    const fetcher = vi.fn().mockImplementationOnce(() => new Promise<Response>((resolve) => { release = resolve; }))
      .mockImplementation(async () => active());
    vi.stubGlobal("fetch", fetcher);
    const pending = [check("burst-session"), check("burst-session")];
    release(Response.json({}, { status: 500 }));
    await expect(Promise.all(pending)).resolves.toEqual(["unavailable", "unavailable"]);
    await expect(check("burst-session")).resolves.toBe("active");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("다른 쿠키는 서로의 판정을 공유하지 않는다", async () => {
    const fetcher = vi.fn().mockImplementationOnce(async () => active())
      .mockImplementationOnce(async () => revoked());
    vi.stubGlobal("fetch", fetcher);
    await expect(check("first-session")).resolves.toBe("active");
    await expect(check("second-session")).resolves.toBe("revoked");
    expect(fetcher).toHaveBeenCalledTimes(2);
    expect(JSON.parse(String(fetcher.mock.calls[1]?.[1]?.body))).toEqual({ session: ref("second-session").token });
  });

  it("forget은 캐시된 active를 지워 폐기를 바로 반영한다", async () => {
    const fetcher = vi.fn().mockImplementationOnce(async () => active())
      .mockImplementationOnce(async () => revoked());
    vi.stubGlobal("fetch", fetcher);
    await expect(check("logout-session")).resolves.toBe("active");
    forget("logout-session");
    await expect(check("logout-session")).resolves.toBe("revoked");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("forget 전에 시작한 확인의 active 결과는 저장하지 않는다", async () => {
    let release!: (response: Response) => void;
    const fetcher = vi.fn().mockImplementationOnce(() => new Promise<Response>((resolve) => { release = resolve; }))
      .mockImplementation(async () => revoked());
    vi.stubGlobal("fetch", fetcher);
    const before = check("racing-session");
    forget("racing-session");
    // forget 뒤 요청은 이전 확인을 공유하지 않고 새로 확인한다.
    const after = check("racing-session");
    release(active());
    await expect(before).resolves.toBe("active");
    await expect(after).resolves.toBe("revoked");
    await expect(check("racing-session")).resolves.toBe("revoked");
    expect(fetcher).toHaveBeenCalledTimes(3);
  });

  it("forget 뒤 60초 동안은 active도 저장하지 않는다", async () => {
    vi.useFakeTimers();
    const fetcher = vi.fn().mockImplementation(async () => active());
    vi.stubGlobal("fetch", fetcher);
    forget("pending-logout");
    await check("pending-logout");
    await check("pending-logout");
    expect(fetcher).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(60_000);
    await check("pending-logout");
    await check("pending-logout");
    expect(fetcher).toHaveBeenCalledTimes(3);
  });

  it("폐기를 기록하지 못해도 캐시된 판정은 지운다", async () => {
    const fetcher = vi.fn().mockImplementationOnce(async () => active())
      .mockRejectedValueOnce(new Error("store unavailable"))
      .mockImplementationOnce(async () => revoked());
    vi.stubGlobal("fetch", fetcher);
    await check("local-revoke");
    expect(await revoke("local-revoke")).toBe(false);
    await expect(check("local-revoke")).resolves.toBe("revoked");
    expect(fetcher).toHaveBeenCalledTimes(3);
  });

  it("항목 수 상한을 넘으면 가장 오래된 판정부터 버린다", async () => {
    const fetcher = vi.fn().mockImplementation(async () => active());
    vi.stubGlobal("fetch", fetcher);
    for (let index = 0; index <= 1024; index += 1) await check(`bounded-${index}`);
    expect(fetcher).toHaveBeenCalledTimes(1025);
    await check("bounded-1024");
    expect(fetcher).toHaveBeenCalledTimes(1025);
    await check("bounded-0");
    expect(fetcher).toHaveBeenCalledTimes(1026);
  });

  it.each([
    ["GET", true], ["get", true], ["HEAD", true],
    ["POST", false], ["PATCH", false], ["PUT", false], ["DELETE", false], ["OPTIONS", false],
  ])("%s의 캐시 사용 허용은 %s다", async (method, expected) => {
    const fetcher = vi.fn().mockImplementation(async () => active());
    vi.stubGlobal("fetch", fetcher);
    const cookie = `${SESSION_COOKIE}=${await adminSession().issue("admin", new Headers())}`;
    const request = (verb: string) => ({ method: verb, headers: new Headers({ cookie }) });
    expect((await adminSession().verifyRequest(request("GET"))).status).toBe("valid");
    expect((await adminSession().verifyRequest(request(method))).status).toBe("valid");
    expect(fetcher).toHaveBeenCalledTimes(expected ? 1 : 2);
  });

  it("fresh 확인은 캐시된 active를 쓰지 않고 저장소에 다시 묻는다", async () => {
    const fetcher = vi.fn().mockImplementationOnce(async () => active())
      .mockImplementationOnce(async () => revoked());
    vi.stubGlobal("fetch", fetcher);
    await expect(check("write-session")).resolves.toBe("active");
    await expect(check("write-session", { fresh: true })).resolves.toBe("revoked");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("fresh 확인이 revoked면 읽기 캐시도 버려 이후 GET이 다시 확인한다", async () => {
    const fetcher = vi.fn().mockImplementationOnce(async () => active())
      .mockImplementation(async () => revoked());
    vi.stubGlobal("fetch", fetcher);
    await check("write-session");
    await check("write-session", { fresh: true });
    await expect(check("write-session")).resolves.toBe("revoked");
    expect(fetcher).toHaveBeenCalledTimes(3);
  });

  it("fresh 확인은 진행 중인 읽기 확인을 공유하지 않고 그 결과를 캐시에 넣지 않는다", async () => {
    let release!: (response: Response) => void;
    const fetcher = vi.fn().mockImplementationOnce(() => new Promise<Response>((resolve) => { release = resolve; }))
      .mockImplementation(async () => revoked());
    vi.stubGlobal("fetch", fetcher);
    const read = check("racing-write");
    await expect(check("racing-write", { fresh: true })).resolves.toBe("revoked");
    release(active());
    await expect(read).resolves.toBe("active");
    await expect(check("racing-write")).resolves.toBe("revoked");
    expect(fetcher).toHaveBeenCalledTimes(3);
  });

  it("fresh 확인의 active는 저장하지 않는다", async () => {
    const fetcher = vi.fn().mockImplementation(async () => active());
    vi.stubGlobal("fetch", fetcher);
    await check("write-only", { fresh: true });
    await check("write-only");
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("0이면 동시 확인도 공유하지 않는다(이전 동작)", async () => {
    vi.stubEnv(CACHE, "0");
    const fetcher = vi.fn().mockImplementation(async () => active());
    vi.stubGlobal("fetch", fetcher);
    await Promise.all([check("plain"), check("plain")]);
    expect(fetcher).toHaveBeenCalledTimes(2);
  });
});
