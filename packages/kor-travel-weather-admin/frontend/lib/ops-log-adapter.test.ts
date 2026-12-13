import { afterEach, describe, expect, it, vi } from "vitest";

import { loadWeatherLogs, loadWeatherTimeline } from "./ops-log-adapter";

const id = "ef134dd4-eab2-44e2-9961-1c3e7bf8765e";
const at = "2026-12-14T08:00:00+09:00";
const query = { source: "all", minutes: 60, page_size: 9 } as const;
const request = { app: "weather", at, kind: "request", ref: "r_1", summary: "GET /health 200" };
const http = { method: "GET", route: "/health", status: 200, duration_ms: 3 };
const meta = {
  request_id: "transport", duration_ms: 3, generated_at: at,
  sources: [{ name: "postgres", status: "ok", checked_at: at }],
};
const partial = { ...meta, sources: [{ name: "postgres", status: "stale", checked_at: at }] };
const signal = new AbortController().signal;

function respond(data: unknown, metadata: unknown = meta) {
  const fetch = vi.fn(async () => Response.json({ data, meta: metadata }));
  vi.stubGlobal("fetch", fetch);
  return fetch;
}

afterEach(() => vi.unstubAllGlobals());

describe("Weather 기간별 로그", () => {
  it.each(["all", "system", "run", "audit", "request"] as const)("원천 %s와 검색·커서를 한 번만 인코딩한다", async (source) => {
    const cursor = "signed+/=&#";
    const q = "한글 %_ +&?#/🙂";
    const params = { ...query, source, minutes: 1440, min_level: "WARNING" as const, q, cursor };
    const data = { items: [], first_cursor: "first" };
    const fetch = respond(data, partial);
    expect(await loadWeatherLogs(params, signal)).toEqual({ data, meta: partial });
    expect(fetch).toHaveBeenCalledExactlyOnceWith(
      "/api/ops/logs?" + new URLSearchParams({
        source, minutes: "1440", page_size: "9", min_level: "WARNING", q, cursor,
      }),
      { signal, cache: "no-store" },
    );
  });

  it("미지정 조건과 빈 검색어는 보내지 않고 실제 집계와 다음 커서를 보존한다", async () => {
    const data = { items: [], first_cursor: "first", counts: { system: 0 } };
    const page = { next_cursor: "next", page_size: 9, total: 10 };
    const metadata = { ...meta, page };
    const fetch = respond(data, metadata);
    const result = await loadWeatherLogs({ ...query, q: "   " }, signal);
    expect(fetch).toHaveBeenCalledExactlyOnceWith("/api/ops/logs?source=all&minutes=60&page_size=9", { signal, cache: "no-store" });
    expect(result).toEqual({ data, meta: metadata });
  });

  it("기간 계약이 없는 응답과 요청 실패를 빈 결과로 처리하지 않는다", async () => {
    respond({ items: [] });
    await expect(loadWeatherLogs(query, signal)).rejects.toThrow();
    vi.stubGlobal("fetch", async () => new Response(null, { status: 503 }));
    await expect(loadWeatherLogs(query, signal)).rejects.toThrow();
  });
});

describe("Weather 요청 상세", () => {
  it("조회 자체의 ID와 대상 ID를 분리하고 요청 외 이벤트의 참조를 보존한다", async () => {
    const log = { ...request, kind: "log", ref: "l_1" };
    const fetch = respond({ items: [request, log] });
    const result = await loadWeatherTimeline(id, signal);
    expect(fetch).toHaveBeenCalledExactlyOnceWith("/api/ops/timeline/" + id, { signal, cache: "no-store" });
    expect(result).toEqual({ meta, data: { request_id: id, items: [{ ...request, ref: id }, log] } });
  });

  it("잘못된 요청 ID는 전송하지 않고 대상이 다른 응답도 거절한다", async () => {
    const fetch = respond({ request_id: "other", items: [] });
    await expect(loadWeatherTimeline("../calls", signal)).rejects.toThrow();
    expect(fetch).not.toHaveBeenCalled();
    await expect(loadWeatherTimeline(id, signal)).rejects.toThrow();
  });

  it("단일 HTTP 기록만 사용하고 부분·결측·중복 조회에 응답 시간을 붙이지 않는다", async () => {
    respond({ items: [request], request_id: id, http });
    expect((await loadWeatherTimeline(id, signal)).data.http).toEqual(http);
    for (const [items, metadata] of [
      [[request], partial], [[], meta], [[request, request], meta], [[request], { ...meta, sources: [] }],
    ] as const) {
      respond({ items, http }, metadata);
      expect(await loadWeatherTimeline(id, signal)).toEqual({
        data: { request_id: id, items: items.map(() => ({ ...request, ref: id })) }, meta: metadata,
      });
    }
  });
});
