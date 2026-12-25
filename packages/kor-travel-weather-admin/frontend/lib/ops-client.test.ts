import { afterEach, expect, it, vi } from "vitest";

import { visibleLinks } from "./ops-links";
import { weatherConnection } from "@/components/weather-ops-live";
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
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({}, { status: 403, headers: { "x-request-id": "req-poll" } })));
  await expect(pollOps("sub+/=", signal)).rejects.toMatchObject({ status: 403, requestId: "req-poll" });
  expect(fetch).toHaveBeenCalledWith("/api/ops/live/events?subs=sub%2B%2F%3D", { signal, cache: "no-store" });
});

it.each(["failure.ack", "failure.mute", "failure.unmute"])("%s의 API 대상만 signature로 보낸다", async (action) => {
  const calls = vi.fn().mockResolvedValue(Response.json({ data: { result: "accepted" } }));
  vi.stubGlobal("fetch", calls);
  const target = { kind: "failure_signature", id: "hash" };
  const intent = { action, actionId: "same-key", target, reason: "확인", dry_run: false };
  await submitOpsAction(intent);
  const [url, init] = calls.mock.calls[0];
  expect(url).toBe("/api/ops/actions");
  expect(new Headers(init.headers).get("idempotency-key")).toBe(intent.actionId);
  expect(JSON.parse(init.body)).toEqual({
    action, target: { kind: "signature", id: "hash" }, reason: intent.reason, dry_run: false,
  });
  expect(target.kind).toBe("failure_signature");
});

it.each([401, 403])("동작 제출·조회 %i와 소켓 구독 거부가 각각 세션을 잠근다", async (status) => {
  vi.stubGlobal("window", new EventTarget());
  vi.stubGlobal("fetch", vi.fn()
    .mockResolvedValueOnce(Response.json({ result: "rejected" }, { status }))
    .mockResolvedValueOnce(Response.json({ code: "DENIED" }, { status })));
  const invalidate = vi.fn();
  const unsubscribe = subscribeOpsSession(invalidate);
  try {
    await submitOpsAction({ action: "failure.ack", actionId: "key", target: { kind: "failure_signature", id: "hash" } });
    expect(invalidate).toHaveBeenCalledTimes(1);
    await expect(checkOpsAction("key")).resolves.toMatchObject({ result: "rejected" });
    expect(invalidate).toHaveBeenCalledTimes(2);
    weatherConnection({ url: null, enabled: true, topics: new Set(["log.tail"]) }).onDenied();
    expect(invalidate).toHaveBeenCalledTimes(3);
  } finally {
    unsubscribe();
  }
});

it("로그·호출·실행 권한에 따라 상세 링크를 구분하고 요청 ID를 검증한다", () => {
  const id = "8f3a91c2-36bc-4ac6-8cd3-3a1c9989dd02";
  const calls = visibleLinks(new Set(["calls"]));
  expect(calls.requestHref).toBeUndefined();
  expect(calls.callHref).toBeUndefined();
  expect(calls.runHref).toBeUndefined();
  const logs = visibleLinks(new Set(["logs"]));
  expect(logs.callHref).toBeUndefined();
  expect(logs.requestHref?.("../invalid")).toBeNull();
  expect(logs.requestHref?.(id)).toBe("/admin/ops/timeline/" + id);
  const all = visibleLinks(new Set(["calls", "logs", "dagster"]));
  expect(all.callHref?.("a/b")).toBe("/admin/ops/calls/a%2Fb");
  expect(all.runHref?.("a/b")).toBe("/admin/ops/dagster/runs/a%2Fb");
});
