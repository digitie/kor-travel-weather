import { afterEach, describe, expect, it, vi } from "vitest";

import { fetchCalls, fetchInbound, fetchOutbound, loadWeatherCall } from "./ops-call-adapter";

const start = "2026-12-13T15:00:00+09:00";
const end = "2026-12-14T15:00:00+09:00";
const signal = new AbortController().signal;
const sources = [{ name: "postgres", status: "ok", checked_at: end }];
const page = { page_size: 20, next_cursor: "signed+/=" };
const params = { filters: {}, cursor: "prev+/=", pageSize: 20 };
const call = {
  call_id: "weather-1", started_at: start, ended_at: end, duration_ms: 20, status: 200,
  method: "GET", target: "provider", url: "https://private.invalid/hidden", body: "hidden",
};

function respond(data: unknown, meta: unknown = { page, sources }) {
  const fetch = vi.fn(async () => Response.json({ data, meta }));
  vi.stubGlobal("fetch", fetch);
  return fetch;
}

afterEach(() => vi.unstubAllGlobals());

describe("Weather 호출 조회", () => {
  it("서버가 준 집계 범위와 빈 결과를 그대로 사용한다", async () => {
    const data = { window_from: new Date(start).toISOString(), window_to: end, targets: [] };
    const fetch = respond({ items: [] }, { generated_at: end, sources });
    expect(await fetchOutbound(signal)).toEqual({ data, sources });
    expect(fetch).toHaveBeenCalledExactlyOnceWith("/api/ops/calls/outbound?hours=24", { signal, cache: "no-store" });
    respond({ items: [] }, { sources });
    await expect(fetchOutbound(signal)).rejects.toThrow();
    respond({ items: [] }, { generated_at: end, sources: [{ ...sources[0], status: "unavailable" }] });
    await expect(fetchOutbound(signal)).rejects.toThrow();
  });

  it("대상 상한에 도달해도 집계와 부분 결과 사유를 보존한다", async () => {
    const bounded = [...sources, { name: "calls.outbound", status: "unavailable", checked_at: end, reason: "CALL_TARGET_LIMIT" }];
    const items = [{ target: "[REDACTED]", calls: 2, errors: 1, quota: null }];
    respond({ items }, { generated_at: end, sources: bounded });
    const result = await fetchOutbound(signal);
    expect(result.sources).toEqual(bounded);
    expect(result.data.targets).toEqual(items);
  });

  it("대상과 커서를 한 번 인코딩하고 목록과 상세에 같은 열만 허용한다", async () => {
    const fetch = respond({ items: [call] });
    const list = await fetchCalls({ ...params, filters: { target: "KMA +&/" } }, signal);
    expect(fetch).toHaveBeenCalledExactlyOnceWith(
      "/api/ops/calls?target=KMA+%2B%26%2F&cursor=prev%2B%2F%3D&page_size=20", { signal, cache: "no-store" },
    );
    expect(list.nextCursor).toBe(page.next_cursor);
    expect(list.sources).toEqual(sources);
    expect(list.items[0].url).toBe("[REDACTED]");
    expect(JSON.stringify(list.items)).not.toContain("hidden");
    respond(call);
    expect((await loadWeatherCall(call.call_id, signal)).row).toEqual(list.items[0]);
  });

  it("예약 경로와 응답 ID가 다른 상세를 차단한다", async () => {
    const fetch = respond(call);
    for (const id of ["..", "outbound", "inbound", "first/next"]) {
      await expect(loadWeatherCall(id, signal)).rejects.toThrow();
    }
    expect(fetch).not.toHaveBeenCalled();
    await expect(loadWeatherCall("other", signal)).rejects.toThrow();
  });

  it("인바운드 경로의 쿼리와 비공개 열은 JSON에서도 제외한다", async () => {
    const row = { request_log_id: "r_1", request_id: "rid", at: end, method: "GET", status: 200, duration_ms: 3 };
    const partial = [{ ...sources[0], status: "stale" }];
    respond({ items: [{ ...row, route: "/v1/weather?hidden#hidden", client: "hidden", actor: "hidden", body: "hidden" }] },
      { page, sources: partial });
    expect(await fetchInbound(params, signal)).toEqual({
      items: [{ ...row, route: "/v1/weather" }], sources: partial, nextCursor: page.next_cursor,
    });
  });

  it("확장 HTTP 메서드가 섞인 요청 페이지와 호출의 메서드를 보존한다", async () => {
    const row = { request_log_id: "r_1", request_id: "rid", at: end, route: "/", status: 200, duration_ms: 3 };
    const items = [{ ...row, method: "GET" }, { ...row, request_log_id: "r_2", method: "M-SEARCH" }];
    respond({ items });
    expect((await fetchInbound(params, signal)).items).toEqual(items);
    respond({ items: [{ ...call, method: "x.v2+test" }] });
    expect((await fetchCalls({ ...params, filters: { target: null } }, signal)).items[0].method).toBe("x.v2+test");
  });

  it("빈 메서드와 HTTP 토큰에 허용되지 않는 문자는 거부한다", async () => {
    for (const method of ["", "BAD METHOD", "GET/POST", "GET\n"]) {
      respond({ ...call, method });
      await expect(loadWeatherCall(call.call_id, signal)).rejects.toThrow();
    }
  });

  it("원천 장애와 잘못된 페이지를 빈 요청 목록으로 바꾸지 않는다", async () => {
    respond({ items: [] }, { page, sources: [{ ...sources[0], status: "unavailable" }] });
    await expect(fetchInbound(params, signal)).rejects.toThrow();
    respond({ items: [] }, { page: { ...page, next_cursor: [] }, sources });
    await expect(fetchInbound(params, signal)).rejects.toThrow();
    respond({ items: [] });
    expect((await fetchInbound(params, signal)).items).toEqual([]);
  });
});

it("다음 커서가 반복되거나 같은 호출이 중복된 페이지는 거부한다", async () => {
  const query = { ...params, filters: { target: call.target } };
  respond({ items: [call] }, { sources, page: { ...page, next_cursor: params.cursor } });
  await expect(fetchCalls(query, signal)).rejects.toThrow();
  respond({ items: [call, call] });
  await expect(fetchCalls(query, signal)).rejects.toThrow();
});
