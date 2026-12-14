import { afterEach, describe, expect, it, vi } from "vitest";

import { createOpsLogAdapter } from "@kor-travel/ui/ops";
import { fetchWeatherSystemLogs, loadWeatherLogs as loadLogs, loadWeatherTimeline as loadTimeline } from "./ops-log-adapter";

// OpsLogWorkspace와 같은 검증 경계를 통과한 응답을 확인한다.
const { loadLogs: loadWeatherLogs, loadTimeline: loadWeatherTimeline } = createOpsLogAdapter(
  { loadLogs, loadTimeline }, { requireFirstCursor: true, include: ["actor", "detail"] },
);

const id = "ef134dd4-eab2-44e2-9961-1c3e7bf8765e";
const at = "2026-12-14T08:00:00+09:00";
const query = { source: "all", minutes: 60, page_size: 9 } as const;
const request = { app: "weather", at, kind: "request", ref: id, summary: "GET /health 200" };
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
    respond({ items: [], first_cursor: "first" }, { ...meta, page: { next_cursor: ["bad"] } });
    await expect(loadWeatherLogs(query, signal)).rejects.toThrow();
    vi.stubGlobal("fetch", async () => new Response(null, { status: 503 }));
    await expect(loadWeatherLogs(query, signal)).rejects.toThrow();
  });
});

describe("Weather 요청 상세", () => {
  it("조회 자체의 ID와 대상 ID를 분리하고 요청 외 이벤트의 참조를 보존한다", async () => {
    const log = { ...request, kind: "log", ref: "l_1" };
    const fetch = respond({ request_id: id, items: [request, log] });
    const result = await loadWeatherTimeline(id, signal);
    expect(fetch).toHaveBeenCalledExactlyOnceWith("/api/ops/timeline/" + id, { signal, cache: "no-store" });
    expect(result).toEqual({ meta, data: { request_id: id, items: [request, log] } });
  });

  it("잘못된 요청 ID는 전송하지 않고 대상이 다른 응답도 거절한다", async () => {
    const fetch = respond({ request_id: "other", items: [] });
    await expect(loadWeatherTimeline("../calls", signal)).rejects.toThrow();
    expect(fetch).not.toHaveBeenCalled();
    await expect(loadWeatherTimeline(id, signal)).rejects.toThrow();
  });

  it("대상 ID가 누락되거나 요청 이벤트가 다른 대상이면 표시하지 않는다", async () => {
    respond({ items: [request] });
    await expect(loadWeatherTimeline(id, signal)).rejects.toThrow();
    respond({ request_id: id, items: [{ ...request, ref: "r_1" }] });
    await expect(loadWeatherTimeline(id, signal)).rejects.toThrow();
  });

  it("단일 요청도 Weather 계약에 없는 HTTP 요약이나 별도 조회 시간을 표시하지 않는다", async () => {
    const data = { request_id: id, items: [request] };
    respond({ ...data, http: { ...http, route: "/health?test=hidden#fragment", client: "hidden" } });
    expect(await loadWeatherTimeline(id, signal)).toEqual({ meta, data });
  });

  it("종류별 생략 상태를 보존하고 미확인 HTTP 요약은 사용하지 않는다", async () => {
    const metadata = { ...meta, sources: [...meta.sources, {
      name: "timeline.request", checked_at: at, status: "unavailable", reason: "TIMELINE_TRUNCATED",
    }] };
    const data = { request_id: id, items: [request] };
    respond({ ...data, http }, metadata);
    expect(await loadWeatherTimeline(id, signal)).toEqual({ meta: metadata, data });
  });
});


it("실시간 첫 목록은 기간 커서 없이 시스템 검색 조건과 원장 위치를 전달한다", async () => {
  respond({ items: [] }, { ...meta, live_cursor: "41", ledger_id: "log-ledger" });
  const page = await fetchWeatherSystemLogs({
    filters: { source: "system", min_level: "WARNING", q: "경로 +&" }, pageSize: 50, cursor: null,
  }, signal);
  expect(fetch).toHaveBeenCalledWith("/api/ops/logs?" + new URLSearchParams({
    source: "system", min_level: "WARNING", q: "경로 +&", page_size: "50",
  }), { signal, cache: "no-store" });
  expect(page).toMatchObject({ liveCursor: "41", ledgerId: "log-ledger" });
});

it("Weather의 기간 조회는 허용된 작업자와 상세를 유지하고 다른 열은 전달하지 않는다", async () => {
  const row = { log_id: "a1", source: "audit", at, level: "INFO", actor: "staff", detail: { status: "ok" }, message: "작업" };
  respond({ items: [{ ...row, extra: "hidden" }], first_cursor: "first" });
  const { data } = await loadWeatherLogs(query, signal);
  expect(data.items).toEqual([row]);
});
