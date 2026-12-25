import { readFileSync } from "node:fs";
import ts from "typescript";
import { afterEach, describe, expect, it, vi } from "vitest";

import { FORECAST_DETAIL_LIMIT, forecastWindowEnd, forecastWindowStart, getForecast, getLatest } from "../lib/api";
import { errorText } from "../lib/error-text";

// 실제 상세 effect를 실행해 지연·실패·cleanup 응답 순서 역전을 검증한다.
const source = readFileSync(new URL("./weather-map.tsx", import.meta.url), "utf8");
const tree = ts.createSourceFile("weather-map.tsx", source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
let callback: ts.Expression | undefined;
// effect가 쓰는 모듈 수준 helper(현재 값 종류 판정)를 원본 그대로 함께 실행한다.
const helpers: string[] = [];
function visit(node: ts.Node) {
  if ((ts.isVariableStatement(node) && node.declarationList.declarations.some(
    (declaration) => declaration.name.getText(tree) === "CURRENT_KINDS",
  )) || (ts.isFunctionDeclaration(node) && node.name?.getText(tree) === "includesCurrentKind")) {
    helpers.push(node.getText(tree));
  }
  if (ts.isCallExpression(node) && node.expression.getText(tree) === "useEffect"
    && node.arguments[1]?.getText(tree).replace(/\s+/g, "").replace(/,]/g, "]") === "[detailOpen,refreshToken,selectedLocationId,providerFilter,kindFilter]") callback = node.arguments[0];
  ts.forEachChild(node, visit);
}
visit(tree);
if (!callback || helpers.length !== 2) throw new Error("상세 effect를 찾지 못했습니다.");
const setters = ["setValues", "setForecast", "setMessage", "setForecastMessage",
  "setLastRefreshedAt", "setLoading", "setForecastLoading"];
const effect = new Function("selectedLocationId", "providerFilter", "detailOpen", ...setters, "getLatest", "getForecast", "forecastWindowStart", "kindFilter",
  "forecastWindowEnd", "FORECAST_DETAIL_LIMIT", "errorText",
  ts.transpileModule(helpers.join("\n") + "\nreturn (" + callback.getText(tree) + ")();", {
    compilerOptions: { target: ts.ScriptTarget.ES2022 },
  }).outputText,
) as (...args: unknown[]) => () => void;

type Pending = { url: string; signal: AbortSignal; resolve: (response: Response) => void };
function setup() {
  const requests: Pending[] = [];
  vi.stubGlobal("fetch", vi.fn((url: string, options: RequestInit) => new Promise<Response>((resolve) => {
    requests.push({ url, signal: options.signal as AbortSignal, resolve });
  })));
  const state: Record<string, unknown> = {};
  const mount = (id: string | undefined, open = true) => effect(id, undefined, open,
    ...setters.map((key) => (value: unknown) => { state[key] = value; }),
    getLatest, getForecast, forecastWindowStart, undefined, forecastWindowEnd, FORECAST_DETAIL_LIMIT, errorText);
  return { requests, state, mount };
}
function respond(request: Pending, data: unknown[], status = 200, scopeUnverified = false) {
  request.resolve(new Response(JSON.stringify({ data, meta: { alert_scope_unverified: scopeUnverified }, detail: "조회 실패" }), {
    status, headers: { "content-type": "application/json" },
  }));
}
const flush = () => new Promise<void>((resolve) => setTimeout(resolve, 0));
afterEach(() => vi.unstubAllGlobals());

describe("선택 위치의 독립 상세 로딩", () => {
  it("상세 예보는 화면이 그리는 구간(지금 정시~모레 0시 KST)만 상한 5000으로 요청한다", () => {
    // 열린 구간+limit 1000은 밀집 위치에서 33~43시간 뒤에 잘려 내일 밤을 잃었다(odroid 2026-11-10).
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-11-10T03:37:00Z")); // KST 11-10 12:37
    try {
      const { requests, mount } = setup();
      const cleanup = mount("one");
      const forecast = new URL(requests.find((request) => request.url.includes("/forecast"))!.url, "http://x");
      expect(forecast.searchParams.get("from")).toBe("2026-11-10T03:00:00.000Z");
      expect(forecast.searchParams.get("to")).toBe("2026-11-11T15:00:00.000Z"); // KST 11-12 00:00
      expect(forecast.searchParams.get("limit")).toBe("5000");
      cleanup?.();
    } finally {
      vi.useRealTimers();
    }
  });

  it("적용 특보가 없는 응답의 구역 미확인 메타를 사용자 설명으로 만들지 않는다", async () => {
    const { requests, state, mount } = setup();
    mount("one");
    respond(requests[0], [{ value_id: "current" }], 200, true);
    await flush();
    expect(state.setValues).toEqual([{ value_id: "current" }]);
    expect(state.setMessage).toBe("");
    mount("two");
    expect(state.setValues).toEqual([]);
    expect(state.setMessage).toBe("");
  });
  it("상세가 닫힌 최초 지도에서는 조회하지 않고 열면 두 요청을 시작한다", () => {
    const { requests, state, mount } = setup();
    mount("one", false)();
    expect(requests).toHaveLength(0);
    expect(state.setLoading).toBe(false);
    expect(state.setForecastLoading).toBe(false);
    const cleanup = mount("one", true);
    expect(requests).toHaveLength(2);
    cleanup();
    expect(requests.every((request) => request.signal.aborted)).toBe(true);
    mount("one", false)();
    expect(requests).toHaveLength(2);
  });
  it("예보가 멈춰도 최신값을 먼저 표시하고, 예보 실패가 최신값을 지우지 않는다", async () => {
    const { requests, state, mount } = setup();
    mount("one");
    expect(requests).toHaveLength(2);
    expect(requests[0].url).toContain("/one/latest");
    respond(requests[0], [{ value_id: "current" }]);
    await flush();
    expect(state.setValues).toEqual([{ value_id: "current" }]);
    expect(state.setLoading).toBe(false);
    expect(state.setForecastLoading).toBe(true);
    // 502/503/504는 request()가 먼저 다시 보낸다(lib/api-retry.test.ts). 여기서는 최종 실패를 쓴다.
    respond(requests[1], [], 500);
    await flush();
    expect(state.setForecastLoading).toBe(false);
    expect(state.setForecastMessage).toContain("조회 실패");
    expect(state.setValues).toEqual([{ value_id: "current" }]);
  });

  it("최신값이 실패해도 먼저 도착한 예보는 유지한다", async () => {
    const { requests, state, mount } = setup();
    mount("one");
    respond(requests[1], [{ value_id: "forecast" }]);
    await flush();
    expect(state.setForecastLoading).toBe(false);
    expect(state.setLoading).toBe(true);
    respond(requests[0], [], 500);
    await flush();
    expect(state.setMessage).toContain("조회 실패");
    expect(state.setForecast).toEqual([{ value_id: "forecast" }]);
  });

  it("예보의 일시 503은 다시 요청해 성공하면 오류 없이 표시한다", async () => {
    vi.useFakeTimers();
    vi.spyOn(Math, "random").mockReturnValue(0);
    try {
      const { requests, state, mount } = setup();
      const cleanup = mount("one");
      respond(requests[0], [{ value_id: "current" }]);
      respond(requests[1], [], 503);
      await vi.advanceTimersByTimeAsync(499);
      expect(requests).toHaveLength(2);
      expect(state.setForecastLoading).toBe(true);
      await vi.advanceTimersByTimeAsync(1);
      expect(requests).toHaveLength(3);
      expect(requests[2].url).toBe(requests[1].url);
      respond(requests[2], [{ value_id: "forecast" }]);
      await vi.advanceTimersByTimeAsync(0);
      expect(state.setForecast).toEqual([{ value_id: "forecast" }]);
      expect(state.setForecastMessage).toBe("");
      expect(state.setForecastLoading).toBe(false);
      expect(state.setValues).toEqual([{ value_id: "current" }]);
      cleanup();
    } finally {
      vi.useRealTimers();
      vi.restoreAllMocks();
    }
  });

  it("재시도 대기 중 다른 위치를 고르면 이전 예보를 다시 요청하지 않는다", async () => {
    vi.useFakeTimers();
    vi.spyOn(Math, "random").mockReturnValue(0);
    try {
      const { requests, mount } = setup();
      const cleanup = mount("one");
      respond(requests[1], [], 503);
      await vi.advanceTimersByTimeAsync(100);
      cleanup();
      const next = mount("two");
      await vi.runAllTimersAsync();
      expect(requests.filter((request) => request.url.includes("/one/"))).toHaveLength(2);
      expect(requests.filter((request) => request.url.includes("/two/"))).toHaveLength(2);
      next();
    } finally {
      vi.useRealTimers();
      vi.restoreAllMocks();
    }
  });

  it("연속 선택·새로고침은 이전 요청 둘을 취소하고 늦은 응답을 무시한다", async () => {
    const { requests, state, mount } = setup();
    let cleanup = mount("one");
    for (let n = 0; n < 8; n++) { cleanup(); cleanup = mount(n === 7 ? "one" : `next-${n}`); }
    expect(requests.slice(0, -2).every((request) => request.signal.aborted)).toBe(true);
    expect(requests.slice(-2).every((request) => !request.signal.aborted)).toBe(true);
    respond(requests.at(-2)!, [{ value_id: "new" }]);
    respond(requests.at(-1)!, []);
    await flush();
    for (const request of requests.slice(0, -2)) respond(request, [{ value_id: "stale" }]);
    await flush();
    expect(state.setValues).toEqual([{ value_id: "new" }]);
    expect(state.setForecast).toEqual([]);
    expect(state.setMessage).toBe("");
    expect(state.setForecastMessage).toBe("");
    cleanup();
  });

  it("검색 결과가 없으면 요청 없이 두 loading을 종료한다", () => {
    const { requests, state, mount } = setup();
    mount(undefined)();
    expect(requests).toEqual([]);
    expect(state.setLoading).toBe(false);
    expect(state.setForecastLoading).toBe(false);
    expect(state.setValues).toEqual([]);
  });
});
