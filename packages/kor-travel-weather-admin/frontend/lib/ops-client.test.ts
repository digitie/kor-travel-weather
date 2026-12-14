import { afterEach, expect, it, vi } from "vitest";

import { checkOpsAction, getOpsTicket, pollOps, submitOpsAction, subscribeOpsSession } from "./ops-client";

afterEach(() => vi.unstubAllGlobals());

it.each([401, 403, 503])("실시간 티켓 응답 %i에서 권한 거부만 보호 화면을 잠근다", async (status) => {
  vi.stubGlobal("window", new EventTarget());
  vi.stubGlobal("fetch", async () => new Response(null, { status }));
  const invalidate = vi.fn();
  const unsubscribe = subscribeOpsSession(invalidate);
  try {
    await expect(getOpsTicket()).rejects.toThrow("실시간 사용 권한");
    expect(invalidate).toHaveBeenCalledTimes(status === 503 ? 0 : 1);
  } finally {
    unsubscribe();
  }
});

it("처리 중인 동작은 같은 키로 확인하고 실제 차단과 구별한다", async () => {
  const calls = vi.fn()
    .mockResolvedValueOnce(Response.json({ code: "IDEMPOTENCY_IN_PROGRESS" }, { status: 409 }))
    .mockResolvedValueOnce(Response.json({ code: "IDEMPOTENCY_KEY_MISMATCH", result: "blocked" }, { status: 409 }));
  vi.stubGlobal("fetch", calls);
  const target = { kind: "job", id: "weather:refresh" };
  const intent = { actionId: "same-key", target, action: "job.launch", dry_run: false };
  expect(await submitOpsAction(intent)).toMatchObject({ result: "unknown", reason_code: "IDEMPOTENCY_IN_PROGRESS" });
  const [url, init] = calls.mock.calls[0];
  expect(url).toBe("/api/ops/actions");
  expect(new Headers(init.headers).get("idempotency-key")).toBe(intent.actionId);
  expect(JSON.parse(init.body)).toEqual({ action: intent.action, target, dry_run: false });
  expect(await checkOpsAction(intent.actionId)).toMatchObject({ result: "blocked", reason_code: "IDEMPOTENCY_KEY_MISMATCH" });
  expect(calls.mock.calls[1][0]).toBe("/api/ops/actions/same-key");
});

it("BFF의 거부는 확정하고 서버 장애는 미확정으로 남긴다", async () => {
  vi.stubGlobal("fetch", vi.fn()
    .mockResolvedValueOnce(Response.json({ code: "DENIED" }, { status: 403 }))
    .mockResolvedValueOnce(Response.json({ result: "blocked" }, { status: 503 })));
  expect(await checkOpsAction("key")).toMatchObject({ result: "rejected", reason_code: "DENIED" });
  await expect(checkOpsAction("key")).rejects.toThrow();
});

it("실시간 폴링은 중단 신호와 권한 거부 상태를 보존한다", async () => {
  const signal = new AbortController().signal;
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({}, { status: 403 })));
  await expect(pollOps("sub+/=", signal)).rejects.toMatchObject({ status: 403 });
  expect(fetch).toHaveBeenCalledWith("/api/ops/live/events?subs=sub%2B%2F%3D", { signal, cache: "no-store" });
});
