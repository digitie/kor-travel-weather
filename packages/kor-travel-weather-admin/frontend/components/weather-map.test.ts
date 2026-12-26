// SPDX-License-Identifier: GPL-3.0-or-later
import { readFileSync } from "node:fs";

import ts from "typescript";
import { createElement, useEffect } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import { weatherNotices } from "../lib/weather-alerts";
import { weatherRepresentatives, weatherSelectionLoading } from "../lib/weather-regions";
import { boundaryForSelection } from "../lib/weather-boundary";
import { WeatherMarkerLabel, VWorldWeatherClusters } from "./vworld-map-view";

// 지도 엔진 대신 메모리 지도를 연결하고 실제 마커 렌더·클릭 경로를 확인한다.
const mapFixture = vi.hoisted(() => ({ useMap: vi.fn() }));
vi.mock("react", async (original) => ({ ...await original<typeof import("react")>(), useEffect: vi.fn() }));
vi.mock("vworld-map-web", () => ({ useMap: mapFixture.useMap }));
vi.mock("maplibre-gl", () => ({
  setWorkerUrl: vi.fn(),
  Marker: class {
    setLngLat() { return this; }
    addTo() { return this; }
    remove() {}
  },
}));


// 실제 effect callback을 실행한다. DOM/지도 대신 React의 cleanup→새 effect 순서만 명시한다.
const source = readFileSync(new URL("./weather-map.tsx", import.meta.url), "utf8");
const tree = ts.createSourceFile("weather-map.tsx", source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
let markerMemo: ts.Expression | undefined;
function visit(node: ts.Node) {
  if (ts.isVariableDeclaration(node) && node.name.getText(tree) === "markers") markerMemo = node.initializer;
  ts.forEachChild(node, visit);
}
visit(tree);

describe("지역 대표 카드의 화면 충돌", () => {
  const node = tree.statements.find(statement => ts.isFunctionDeclaration(statement) && statement.name?.text === "layoutWeatherRegionCards");
  if (!node) throw new Error("대표 카드 배치 함수가 필요합니다.");
  type Rect = { left: number; top: number; width: number; height: number };
  const layout = new Function(`${ts.transpileModule(node.getText(tree).replace("export ", ""), { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText}; return layoutWeatherRegionCards;`)() as
    (cards: Rect[], width: number, height: number, reserved: Rect[], points?: boolean) => { x: number; y: number; placed: boolean }[];
  it("묶음보다 낮은 단독 카드는 좌우 공간이 없어도 위아래로 비킨다", () => {
    const point = { left: 91, top: 80.5, width: 98, height: 43 };
    const cluster = { left: 62, top: 80, width: 44, height: 44 };
    const [offset] = layout([point], 200, 220, [cluster], true);
    expect(offset.placed).toBe(true);
    expect(Math.abs(offset.y)).toBeGreaterThanOrEqual(44);
    expect(layout([point], 200, 220, [], true)[0]).toEqual({ x: 0, y: 0, placed: true });
  });
  it("개별 지점은 겹칠 때만 옮기고 주변에 자리가 없어도 숨기지 않는다", () => {
    const card = { left: 100, top: 90, width: 98, height: 44 };
    const fixed = { x: 0, y: 0, placed: true };
    const cards = [card, { ...card, left: 115 }, { ...card, left: -110 }];
    const [first, nearby, outside] = layout(cards, 375, 400, [], true);
    expect(first).toEqual(fixed);
    expect(nearby.placed).toBe(true);
    expect(Math.abs(nearby.y)).toBeGreaterThanOrEqual(card.height);
    expect(outside).toEqual(fixed);
    const tight = { ...card, left: 0, top: 0 };
    expect(layout([tight, tight], card.width, card.height, [], true)).toEqual([fixed, fixed]);
  });
  it.each([[1120, 832], [351, 787]])("%sx%s에서도 상세/통계를 피하고 공간이 없으면 배치하지 않는다", (width, height) => {
    const cards = Array.from({ length: 29 }, () => ({ left: 200, top: 240, width: 132, height: 48 }));
    const obstacle = width > 400 ? { left: width - 360, top: 8, width: 350, height: height - 16 }
      : { left: 8, top: 8, width: width - 16, height: 100 };
    const offsets = layout(cards, width, height, [obstacle]);
    const placed = offsets.flatMap((offset, index) => offset.placed ? [{ ...cards[index], left: cards[index].left + offset.x, top: cards[index].top + offset.y }] : []);
    const overlap = (a: Rect, b: Rect) => a.left < b.left + b.width && a.left + a.width > b.left && a.top < b.top + b.height && a.top + a.height > b.top;
    expect(placed.length).toBeGreaterThan(1);
    for (const [index, rect] of placed.entries()) {
      expect(rect.left).toBeGreaterThanOrEqual(8); expect(rect.top).toBeGreaterThanOrEqual(8);
      expect(rect.left + rect.width).toBeLessThanOrEqual(width - 8);
      expect(rect.top + rect.height).toBeLessThanOrEqual(height - 8);
      expect(overlap(rect, obstacle)).toBe(false);
      for (const other of placed.slice(index + 1)) expect(overlap(rect, other)).toBe(false);
    }
    if (width < 400) expect(offsets.some(offset => !offset.placed)).toBe(true);
    else expect(placed).toHaveLength(cards.length);
    expect(cards.every(card => card.left === 200 && card.top === 240)).toBe(true);
  });
  it("막힌 카드는 격자 자리로 멀리 가지 않고 이웃 바로 옆으로 비킨다", () => {
    const card = { left: 300, top: 300, width: 106, height: 52 };
    const [first, second, third] = layout([card, { ...card, left: 310, top: 330 }, { ...card, left: 290 }], 900, 800, []);
    expect(first).toEqual({ x: 0, y: 0, placed: true });
    // 이웃 아래로 필요한 만큼(52 + 간격 8 - 30)만 내려간다.
    expect(second).toEqual({ x: 0, y: 30, placed: true });
    expect(third).toEqual({ x: 0, y: -60, placed: true });
  });
  it("자리가 없거나 멀리 밀린 지역은 제자리의 점으로 두고, 점끼리 누르는 자리가 겹치지 않는다", () => {
    let effect: ts.Expression | undefined;
    function find(node: ts.Node) {
      if (ts.isCallExpression(node) && node.expression.getText(tree) === "useEffect" && node.arguments[0]?.getText(tree).includes("const offsets = layoutWeatherRegionCards")) effect = node.arguments[0];
      ts.forEachChild(node, find);
    }
    find(tree);
    if (!effect) throw new Error("실제 지역 배치 effect가 필요합니다.");
    const frames: (() => void)[] = [];
    class Observer { observe() {} disconnect() {} }
    const host = (left: number, top: number, width: number, ...classes: string[]) => {
      const styles = new Map<string, string>();
      const button = { offsetWidth: width, offsetHeight: 48, style: { setProperty: (key: string, value: string) => styles.set(key, value) } };
      return { styles, getBoundingClientRect: () => ({ left, top }), querySelector: (selector: string) => selector.includes("button") ? button : null,
        style: { setProperty: (key: string, value: string) => styles.set(key, value) }, dataset: {} as Record<string, string>,
        classList: { contains: (name: string) => classes.includes(name) } };
    };
    const near = host(100, 100, 100), blocked = host(100, 105, 400), empty = host(100, 135, 100, "weather-marker-dot"), chosen = host(200, 300, 400, "selected");
    const hosts = [near, blocked, empty, chosen];
    const root = { getBoundingClientRect: () => ({ left: 0, top: 0, width: 390, height: 400 }), querySelectorAll: () => hosts, closest: () => null };
    const code = ts.transpileModule(`const effect = ${effect.getText(tree)}`, { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
    const cleanup = new Function("map", "mapReady", "mode", "regionLevel", "markers", "layoutWeatherRegionCards", "requestAnimationFrame", "cancelAnimationFrame", "MutationObserver", "ResizeObserver", `${code}; return effect();`)(
      { current: { getContainer: () => root, on() {}, off() {} } }, true, "map", "sido", [1], layout,
      (callback: () => void) => { frames.push(callback); return frames.length; }, () => {}, Observer, Observer,
    ) as () => void;
    try {
      frames.shift()!();
      expect(hosts.map((item) => item.dataset.regionDot)).toEqual([undefined, "true", "true", undefined]);
      expect(blocked.styles.get("--weather-region-x")).toBe("0px");
      // 30px 떨어진 두 점은 그 가운데에서 나누고, 이웃이 없는 쪽은 22px을 지킨다.
      const reach = (item: typeof near) => ["top", "right", "bottom", "left"].map((side) => item.styles.get(`--weather-dot-${side}`));
      expect(reach(blocked)).toEqual(["22px", "22px", "15px", "22px"]);
      expect(reach(empty)).toEqual(["15px", "22px", "22px", "22px"]);
      expect(near.styles.has("--weather-dot-top")).toBe(false);
    } finally { cleanup(); }
  });
  it("지도 통계 요약 높이가 바뀌면 같은 effect에서 이동한 요약을 피해 다시 배치한다", () => {
    let effect: ts.Expression | undefined;
    function find(node: ts.Node) {
      if (ts.isCallExpression(node) && node.expression.getText(tree) === "useEffect" && node.arguments[0]?.getText(tree).includes("const offsets = layoutWeatherRegionCards")) effect = node.arguments[0];
      ts.forEachChild(node, find);
    }
    find(tree);
    if (!effect) throw new Error("실제 지역 배치 effect가 필요합니다.");
    const frames: (() => void)[] = [];
    const observed = new Set<unknown>();
    let resized: () => void = () => {};
    class Mutation { observe() {} disconnect() {} }
    class Resize { constructor(callback: () => void) { resized = callback; } observe(target: unknown) { observed.add(target); } disconnect() {} }
    const offsets = new Map<string, string>();
    let controlTop = 100;
    const control = { getBoundingClientRect: () => ({ left: 8, top: controlTop, width: 180, height: 44 }) };
    const stage = { querySelectorAll: (selector: string) => selector.includes(".kt-map-stage-summary") ? [control] : [] };
    const button = { offsetWidth: 120, offsetHeight: 48, style: { setProperty() {} } };
    const host = { getBoundingClientRect: () => ({ left: 10, top: 300 }), querySelector: (selector: string) => selector.includes("button") ? button : null,
      style: { setProperty: (key: string, value: string) => offsets.set(key, value) }, dataset: {}, classList: { contains: () => false } };
    const root = { getBoundingClientRect: () => ({ left: 0, top: 0, width: 351, height: 400 }), querySelectorAll: () => [host], closest: () => stage };
    const code = ts.transpileModule(`const effect = ${effect.getText(tree)}`, { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
    const cleanup = new Function("map", "mapReady", "mode", "regionLevel", "markers", "layoutWeatherRegionCards", "requestAnimationFrame", "cancelAnimationFrame", "MutationObserver", "ResizeObserver", "document", `${code}; return effect();`)(
      { current: { getContainer: () => root, on() {}, off() {} } }, true, "map", "sido", [1], layout,
      (callback: () => void) => { frames.push(callback); return frames.length; }, () => {}, Mutation, Resize, { activeElement: null },
    ) as () => void;
    try {
      frames.shift()!(); expect(offsets.get("--weather-region-y")).toBe("0px");
      // 요약은 map container의 형제이므로 높이 변경은 관찰 대상에 포함됐을 때만 콜백을 보낸다.
      controlTop = 300;
      if (observed.has(control)) resized();
      expect(frames).toHaveLength(1); frames.shift()!();
      expect(Number.parseFloat(offsets.get("--weather-region-y")!)).toBeLessThan(0);
    } finally { cleanup(); }
  });
  it("portal 자식이 제거된 빈 marker host를 건너뛰고 남은 정상 카드의 측정과 배치를 유지한다", () => {
    let effect: ts.Expression | undefined;
    function find(node: ts.Node) {
      if (ts.isCallExpression(node) && node.expression.getText(tree) === "useEffect" && node.arguments[0]?.getText(tree).includes("const offsets = layoutWeatherRegionCards")) effect = node.arguments[0];
      ts.forEachChild(node, find);
    }
    find(tree);
    if (!effect) throw new Error("실제 지역 배치 effect가 필요합니다.");
    const frames: (() => void)[] = [];
    class Observer { observe() {} disconnect() {} }
    const staleWrite = vi.fn(), validWrite = vi.fn();
    const button = { offsetWidth: 120, offsetHeight: 48, style: { setProperty() {} } };
    let portalRemoved = false;
    const stale = { getBoundingClientRect: () => ({ left: 0, top: 0 }), querySelector: () => portalRemoved ? null : button,
      style: { setProperty: staleWrite }, dataset: {}, classList: { contains: () => false } };
    const valid = { ...stale, getBoundingClientRect: () => ({ left: 80, top: 120 }), querySelector: (selector: string) => selector.includes("button") ? button : null,
      style: { setProperty: validWrite } };
    const root = { getBoundingClientRect: () => ({ left: 0, top: 0, width: 351, height: 400 }), querySelectorAll: () => [stale, valid], closest: () => null };
    const code = ts.transpileModule(`const effect = ${effect.getText(tree)}`, { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
    const cleanup = new Function("map", "mapReady", "mode", "regionLevel", "markers", "layoutWeatherRegionCards", "requestAnimationFrame", "cancelAnimationFrame", "MutationObserver", "ResizeObserver", "document", `${code}; return effect();`)(
      { current: { getContainer: () => root, on() {}, off() {} } }, true, "map", "sido", [1, 2], layout,
      (callback: () => void) => { frames.push(callback); return frames.length; }, () => {}, Observer, Observer, { activeElement: null },
    ) as () => void;
    try {
      // React가 portal 자식을 정리하고 MapLibre host는 아직 남아 있는 RAF 사이의 상태다.
      portalRemoved = true;
      expect(() => frames.shift()!()).not.toThrow();
      expect(staleWrite).not.toHaveBeenCalled();
      expect(validWrite).toHaveBeenCalledWith("--weather-region-x", expect.any(String));
      expect(validWrite).toHaveBeenCalledWith("--weather-region-y", expect.any(String));
    } finally { cleanup(); }
  });
});

it("카탈로그가 같은 지점의 좌표를 바꾸면 이전 행정 도형을 표시하지 않는다", () => {
  let expression: string | undefined;
  function find(node: ts.Node) {
    if (ts.isVariableDeclaration(node) && node.name.getText(tree) === "displayedBoundary") expression = node.initializer?.getText(tree);
    ts.forEachChild(node, find);
  }
  find(tree);
  if (!expression) throw new Error("실제 경계 선택 판정이 필요합니다");
  const request = { latitude: 37, longitude: 127, level: "sigungu" };
  expect(evaluateModelExpression(expression, { mode: "map", boundaryRequest: request, model: { detailOpen: true, selected: { latitude: 37, longitude: 127 } } })).toBe(request);
  expect(evaluateModelExpression(expression, { mode: "map", boundaryRequest: request, model: { detailOpen: true, selected: { latitude: 37, longitude: 128 } } })).toBeNull();
  expect(evaluateModelExpression(expression, { mode: "list", boundaryRequest: request, model: { detailOpen: true, selected: request } })).toBeNull();
});

describe("지도 마커의 날씨 표시", () => {
  it.each([null, 21.7])("온도%s의 결측/반올림·대표 지역명·미확인 상태·특보 수를 보존한다", temperature => {
    const html = renderToStaticMarkup(createElement(WeatherMarkerLabel, { temperature, condition: "unknown", alertCount: 2, regionLabel: "서울특별시 중구" }));
    expect(html).toContain("width:33px;height:33px;font-size:19.5px");
    expect(html).toContain(temperature === null ? "—" : "22°");
    expect(html).toContain("서울특별시 중구"); expect(html).toContain(">서울 중구</small>");
    expect(html).toContain("정보 없음"); expect(html).toContain("특보 2건");
  });
});
describe("날씨 지점 묶음", () => {
  it.each([
    [2, "2곳", "13px", 11, 12, 14],
    // 비동기 펼침 조회가 끝날 때 카메라가 이미 줌 12이면 15까지 확대한다.
    [79, "79곳", "13px", 12, 13, 15],
    [9999, "9999곳", "12px", 12, 16, 16],
    [12345, "1.2만곳", "11px", 12, 19, 17],
  ] as const)("지점 %i곳의 원본 수와 펼침 줌을 보존한다", async (count, text, size, current, expansion, zoom) => {
    const center = [127, 37];
    const ownerDocument = { activeElement: {} };
    const canvas = { ownerDocument, isConnected: true, focus: vi.fn(() => { ownerDocument.activeElement = canvas; }) };
    const source = { getClusterExpansionZoom: vi.fn().mockResolvedValue(expansion) };
    const map = {
      isStyleLoaded: () => true, getLayer: () => true, getZoom: () => current, getCanvas: () => canvas,
      on: vi.fn(), off: vi.fn(), removeLayer: vi.fn(), removeSource: vi.fn(),
      getSource: () => map.addSource.mock.calls.length ? source : undefined,
      addSource: vi.fn(), easeTo: vi.fn(),
      querySourceFeatures: () => [{
        geometry: { type: "Point", coordinates: center },
        properties: { cluster_id: 7, point_count: count, point_count_abbreviated: "잘못된 축약" },
      }],
    };
    mapFixture.useMap.mockReturnValue(map);
    const click = vi.fn();
    const attributes = new Map<string, string>();
    const button = {
      ownerDocument, contains: (target: object) => target === button,
      dataset: {}, style: {}, getAttribute: (name: string) => attributes.get(name) ?? null,
      setAttribute: vi.fn((name: string, value: string) => attributes.set(name, value)),
      addEventListener: (_type: string, listener: () => void) => click.mockImplementation(listener),
    };
    const frame = vi.fn();
    ownerDocument.activeElement = button;
    vi.stubGlobal("document", Object.assign(ownerDocument, { createElement: () => button }));
    vi.stubGlobal("requestAnimationFrame", (refresh: () => void) => { frame.mockImplementation(refresh); return 1; });
    const effects = vi.mocked(useEffect);
    effects.mockClear();
    renderToStaticMarkup(createElement(VWorldWeatherClusters, { markers: [] }));
    const cleanups = effects.mock.calls.map(([run]) => run());
    try {
      frame();
      expect(map.addSource).toHaveBeenCalledWith("kor-weather-marker-clusters", expect.objectContaining({
        cluster: true, clusterRadius: 44, clusterMaxZoom: 11,
      }));
      expect(button).toMatchObject({
        dataset: { slot: "map-cluster-bubble", featureCount: String(count) },
        textContent: text, style: { width: "44px", height: "44px", fontSize: size },
        title: `날씨 지점 ${count}곳 묶음 — 눌러 확대`,
      });
      expect(button.setAttribute).toHaveBeenCalledWith("aria-label", `날씨 지점 ${count}곳 묶음 — 눌러 확대`);
      click({ stopPropagation: vi.fn() });
      await Promise.resolve();
      expect(source.getClusterExpansionZoom).toHaveBeenCalledWith(7);
      expect(canvas.focus).toHaveBeenCalledWith({ preventScroll: true });
      expect(canvas.focus).toHaveBeenCalledBefore(map.easeTo);
      expect(ownerDocument.activeElement).toBe(canvas);
      expect(map.easeTo).toHaveBeenCalledWith(expect.objectContaining({ center, zoom }), { weatherZoom: 1 });
      click({ stopPropagation: vi.fn() });
      ownerDocument.activeElement = {};
      await Promise.resolve();
      expect(map.easeTo).toHaveBeenCalledTimes(2);
      // 두 번째 선택이 먼저 끝나면 늦게 돌아온 첫 번째 응답은 무시한다.
      let finish!: (value: number) => void;
      source.getClusterExpansionZoom.mockReturnValueOnce(new Promise<number>(resolve => { finish = resolve; }));
      click({ stopPropagation: vi.fn() });
      click({ stopPropagation: vi.fn() });
      await Promise.resolve();
      finish(expansion);
      await Promise.resolve();
      expect(map.easeTo).toHaveBeenCalledTimes(3);
      expect(map.easeTo).toHaveBeenLastCalledWith(expect.objectContaining({ center, zoom }), { weatherZoom: 4 });
      expect(canvas.focus).toHaveBeenCalledTimes(1);
    } finally {
      for (const cleanup of cleanups) cleanup?.();
      vi.unstubAllGlobals();
    }
  });
});

describe("마커 모델 참조 보존", () => {
  const { missingDot, DOT_LABELS } = new Function(ts.transpileModule(
    ["markerValues", "markerTemperature", "markerState", "missingDot", "DOT_LABELS"].map(declaration).join("\n") + "\nreturn { missingDot, DOT_LABELS };",
    { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText)() as {
    missingDot: (summary: unknown, unavailable?: string) => string | null; DOT_LABELS: Record<string, string>;
  };
  function renderer() {
    if (!markerMemo) throw new Error("marker 모델의 useMemo가 필요합니다.");
    const render = new Function(
      "regionLevel", "regional", "useMemo", "mapLocations", "selectedId", "summaries", "setSelectedId",
      "markerState", "markerTemperature", "markerCondition", "setDetailOpen", "requestAnimationFrame", "detailRef",
      "markerBoundaryLevel", "setBoundaryRequest", "setDetailCollapsed", "unavailable", "wide", "detailOpen", "missingDot", "DOT_LABELS", "weatherNotices", "kindFilter",
      ts.transpileModule("return " + markerMemo.getText(tree), {
        compilerOptions: { target: ts.ScriptTarget.ES2022 },
      }).outputText,
    );
    let previous: unknown[] | undefined;
    let value: unknown;
    const memoize = (factory: () => unknown, deps: unknown[]) => {
      if (!previous || deps.some((dep, index) => !Object.is(dep, previous![index]))) {
        previous = deps;
        value = factory();
      }
      return value;
    };
    const emptyRegions: unknown[] = [];
    const select = vi.fn();
    const boundary = vi.fn();
    const collapse = vi.fn();
    const locations = [
      { location_id: "a", name: "가", longitude: 127, latitude: 37 },
      { location_id: "b", name: "나", longitude: 128, latitude: 36 },
    ];
    const states = {};
    const call = (selectedId = "a", summaries = {}, points = locations, narrowOpen = false) => render(
      null, emptyRegions, memoize, points, selectedId, summaries, select,
      () => ({ kind: "clear", label: "맑음" }),
      (summary: { temperature?: number } | undefined) => summary?.temperature ?? null,
      (kind: string) => kind, vi.fn(), vi.fn(), { current: null },
      "sigungu", boundary, collapse, states, !narrowOpen, narrowOpen, missingDot, DOT_LABELS, weatherNotices, undefined,
    ) as Array<{
      id: string; selected: boolean; dot: string | null; ariaLabel: string; temperature: number | null;
      lngLat: number[]; title: string; onClick: () => void;
    }>;
    return { call, locations, select, boundary, collapse };
  }

  it("상세·제공처 등 무관한 렌더는 같은 배열을 유지하고 summary 변경은 반영한다", () => {
    const view = renderer();
    const summaries = {};
    const initial = view.call("a", summaries);
    expect(view.call("a", summaries)).toBe(initial);
    const updated = view.call("a", { a: { temperature: 21, latest: [{ metric_key: "T1H", value_number: 21 }], alerts: [] } });
    expect(updated).not.toBe(initial);
    expect(updated[0].temperature).toBe(21);
  });

  it("마커 접근 이름에 잘리기 전 특보 건수와 발표 시각을 포함한다", () => {
    const view = renderer();
    const alert = { value_id: "1", value_text: "강풍주의보", issued_at: "2026-12-26T08:00:00Z" };
    const summary = { latest: [], alerts: [alert], alert_context: { total_count: 5, collection_status: "fresh" } };
    expect(view.call("a", { a: summary })[0].ariaLabel).toContain("특보 5건 · 강풍주의보 · 확인 필요 · 발표 시각 · 12.26 17:00");
    expect(view.call("a", { a: { latest: [], alerts: [alert] } })[0].ariaLabel).toContain("특보 1건");
  });

  it("선택과 viewport·좌표·이름 변경을 반영하며 클릭 대상도 보존한다", () => {
    const view = renderer();
    const summaries = {};
    const initial = view.call("a", summaries);
    const selected = view.call("b", summaries);
    expect(selected).not.toBe(initial);
    expect(selected.map((marker) => marker.selected)).toEqual([false, true]);
    selected[1].onClick();
    expect(view.select).toHaveBeenCalledWith("b");
    expect(view.collapse).toHaveBeenCalledWith(false);
    expect(view.boundary).toHaveBeenCalledWith({ latitude: 36, longitude: 128, level: "sigungu" });
    const moved = view.call("b", summaries, [{ ...view.locations[1], name: "새 이름", longitude: 129 }]);
    expect(moved).not.toBe(selected);
    expect(moved[0].lngLat).toEqual([129, 36]);
    expect(moved[0].title).toBe("새 이름");
  });

  it("받는 중·받지 못함·자료 없음을 서로 다른 점으로 나눈다", () => {
    const empty = { location_id: "a", latest: [], forecast: [], alerts: [], measurement_point: null };
    expect(missingDot(undefined)).toBe("loading");
    expect(missingDot(undefined, "failed")).toBe("failed");
    expect(missingDot(undefined, "missing")).toBe("empty");
    expect(missingDot(empty)).toBe("empty");
    // 이미 받은 값은 뒤이은 요청이 실패해도 그대로 보인다.
    expect(missingDot({ ...empty, latest: [{ metric_key: "T1H", value_number: 3 }] }, "failed")).toBeNull();
    expect(renderer().call("a", {})[1]).toMatchObject({ dot: "loading", ariaLabel: "나: 날씨를 받는 중 날씨 보기" });
  });

  it("상세를 연 곳은 점이 되지 않고 카드에 까닭을 적는다", () => {
    const [marker] = renderer().call("a", {}, undefined, true);
    expect(marker).toMatchObject({ dot: null, status: "loading" });
    const card = (status: "loading" | "failed" | "empty") => renderToStaticMarkup(createElement(WeatherMarkerLabel, { temperature: null, condition: "unknown", status }));
    expect(card("loading")).toContain("받는 중"); expect(card("loading")).toContain("animate-spin");
    expect(card("failed")).toContain("받지 못함"); expect(card("empty")).toContain("정보 없음");
    for (const status of ["loading", "failed"] as const) expect(card(status)).not.toContain("정보 없음");
  });

  it("현재값이 없으면 앞으로의 예보를 지금 하늘 상태로 쓰지 않는다", () => {
    const condition = new Function("weatherConditionIcon", ts.transpileModule(
      ["markerValues", "markerState", "markerCondition", "numericCode", "classifyProviderCode", "detailCondition"].map(declaration).join("\n") + "\nreturn detailCondition;",
      { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText)(() => "☀") as (id: string, rows: unknown[], forecast: unknown[]) => { label: string; glyph: string };
    const row = (metric_key: string, value_number: number, target: number) => ({ provider: "python-kma-api", metric_key, value_number, value_text: null, target_at: new Date(target).toISOString() });
    const later = Date.now() + 3 * 3_600_000;
    expect(condition("a", [], [row("SKY", 1, later)])).toMatchObject({ label: "날씨 정보 없음", glyph: "" });
    expect(condition("a", [], [row("PTY", 1, later)])).toMatchObject({ label: "날씨 정보 없음", glyph: "" });
    const hour = Math.floor(Date.now() / 3_600_000) * 3_600_000;
    expect(condition("a", [row("T1H", 3, hour)], [row("SKY", 1, hour)]).label).toBe("맑음 · 현재 시간 예보");
  });

  it("좁은 화면에서 상세를 열면 고른 곳만 카드로 두고 접힌 시트로 연다", () => {
    const view = renderer();
    const row = { latest: [{ metric_key: "T1H", value_number: 3 }], alerts: [] };
    const markers = view.call("a", { a: row, b: row }, view.locations, true);
    expect(markers.map((marker) => marker.dot)).toEqual([null, "reduced"]);
    markers[1].onClick();
    expect(view.collapse).toHaveBeenCalledWith(true);
  });
});

describe("조회 실패의 미확인 상태", () => {
  it("미확인 상태를 실제 구름과 구별한다", () => {
    const declaration = tree.statements.find((node) =>
      ts.isFunctionDeclaration(node) && node.name?.text === "markerCondition",
    );
    if (!declaration) throw new Error("마커 상태 변환이 필요합니다.");
    const convert = new Function(ts.transpileModule(declaration.getText(tree) + "; return markerCondition;",
      { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText)();
    expect(convert("unknown")).toBe("unknown"); expect(convert("cloud")).toBe("cloudy");
  });
});

function modelVariable(name: string): ts.VariableDeclaration | undefined {
  let found: ts.VariableDeclaration | undefined;
  const model = tree.statements.find(node => ts.isFunctionDeclaration(node)
    && node.name?.text === "useWeatherMapModel");
  function visit(node: ts.Node) {
    if (found) return;
    if (ts.isVariableDeclaration(node) && node.name.getText(tree) === name) found = node;
    else ts.forEachChild(node, visit);
  }
  if (model) visit(model);
  return found;
}

function evaluateModelExpression(expression: string, scope: Record<string, unknown>): unknown {
  scope = { weatherSelectionLoading, boundaryForSelection, ...scope };
  const code = ts.transpileModule(`return (${expression});`, {
    compilerOptions: { target: ts.ScriptTarget.ES2022 },
  }).outputText;
  return new Function(...Object.keys(scope), code)(...Object.values(scope));
}

describe("대표 캐시 로딩 오류 회귀", () => {
  const a = { location_id: "a", name: "A", longitude: 127, latitude: 37,
    nx: null, ny: null, region_code: null, enabled: true, metadata: {},
    sido_name: "경기도", sigungu_name: "수원시" };
  const b = { ...a, location_id: "b", name: "B" };
  const regionProjection = { ready: true, calculated_at: null, items: [
    { level: "sido", region_key: "province", label: "경기도", member_count: 1, location: a },
  ] };
  const resolve = new Function(ts.transpileModule(
    declaration("resolveSelection") + "\nreturn resolveSelection;",
    { compilerOptions: { target: ts.ScriptTarget.ES2022 } },
  ).outputText)();
  function selection(visibleLocations: typeof a[], state: Record<string, unknown>) {
    const selected = modelVariable("selected")?.initializer;
    if (!selected || !ts.isCallExpression(selected)) throw new Error("실제 선택 표현식이 필요합니다");
    const scope = { regionProjection, visibleLocations, selectedId: "a", locations: [],
      heldSourceLocations: visibleLocations, resolveSelection: resolve, ...state };
    const loading = modelVariable("selectionLoading")?.initializer?.getText(tree)
      ?? selected.arguments[2].getText(tree);
    return evaluateModelExpression(selected.getText(tree), {
      ...scope, selectionLoading: evaluateModelExpression(loading, scope),
    });
  }
  it("필터 목록이 먼저 완료되면 전역 목록 대기 중에도 제외된 캐시 선택을 대체한다", () => {
    expect(selection([b], { catalogLoading: true, sourceLoading: false,
      needsSourceCatalog: true, catalogError: null, query: "" })).toBe(b);
  });
  it("전체 목록 실패 뒤에도 무필터 캐시 선택의 상세를 유지한다", () => {
    expect(selection([], { catalogLoading: false, sourceLoading: false,
      needsSourceCatalog: false, catalogError: "fixture failure", query: "" })).toBe(a);
  });
  it("전체 목록 실패 뒤에도 무필터 저배율의 캐시 대표를 표시한다", () => {
    const expression = modelVariable("regional")?.initializer?.getText(tree);
    const projection = modelVariable("initialProjection")?.initializer?.getText(tree);
    if (!expression || !projection) throw new Error("실제 대표 memo가 필요합니다");
    const evaluateMemo = (body: () => unknown) => body();
    expect(evaluateModelExpression(expression, {
      useMemo: evaluateMemo, weatherRepresentatives,
      visibleLocations: [], mapViewport: { zoom: 7 }, initialCamera: { zoom: 6 },
      regionLevel: "sido",
      initialProjection: evaluateModelExpression(projection, {
        useMemo: evaluateMemo, catalogLoading: false, needsSourceCatalog: false, query: "", regionProjection, catalogError: "fixture failure",
      }),
    })).toEqual([{ location: a, label: "경기도" }]);
  });
  it("같은 행정 단계의 작은 줌 변화는 대표 위치를 다시 구성하지 않는다", () => {
    const expression = modelVariable("regional")?.initializer?.getText(tree);
    if (!expression) throw new Error("실제 대표 memo가 필요합니다");
    let previous: unknown[] | undefined; let value: unknown;
    const memoize = (factory: () => unknown, deps: unknown[]) => {
      if (!previous || deps.some((item, index) => item !== previous![index])) { value = factory(); previous = deps; }
      return value;
    };
    const visibleLocations = [a];
    const scope = { useMemo: memoize, weatherRepresentatives, visibleLocations, regionLevel: "sido", initialProjection: null, initialCamera: { zoom: 6 } };
    const first = evaluateModelExpression(expression, { ...scope, mapViewport: { zoom: 6.5 } });
    expect(evaluateModelExpression(expression, { ...scope, mapViewport: { zoom: 7.9 } })).toBe(first);
    expect(evaluateModelExpression(expression, { ...scope, regionLevel: "sigungu", mapViewport: { zoom: 8 } })).not.toBe(first);
  });
});

function declaration(name: string) {
  const node = tree.statements.find((statement) => (ts.isFunctionDeclaration(statement) && statement.name?.text === name)
    || (ts.isVariableStatement(statement) && statement.declarationList.declarations.some((item) => item.name.getText(tree) === name)));
  if (!node) throw new Error(`${name} 선언을 찾지 못했습니다.`);
  return node.getText(tree);
}

// 의존성 배열 문자열로 실제 effect를 찾아 이름 붙은 인자로 실행한다.
function effectWith(deps: string, names: string[], prelude: string[] = []) {
  let found: ts.ArrowFunction | undefined;
  function find(node: ts.Node) {
    if (ts.isCallExpression(node) && node.expression.getText(tree) === "useEffect"
      && node.arguments[1]?.getText(tree).replace(/\s+/g, "").replace(/,]/g, "]") === deps.replace(/\s+/g, "")) found = node.arguments[0] as ts.ArrowFunction;
    ts.forEachChild(node, find);
  }
  find(tree);
  if (!found) throw new Error(`${deps} effect를 찾지 못했습니다.`);
  const helpers = prelude.map(declaration);
  return new Function(...names, ts.transpileModule(
    helpers.join("\n") + "\nreturn (" + found.getText(tree) + ")();",
    { compilerOptions: { target: ts.ScriptTarget.ES2022 } },
  ).outputText) as (...args: unknown[]) => (() => void) | undefined;
}

describe("필터 변경 중 선택·상세·카메라 보존", () => {
  const getContainer = () => null;
  const reconcile = effectWith("[selectionLoading, selectedId, visibleLocations, regionProjection?.ready]", [
    "selectionLoading", "visibleLocations", "selectedId", "setSelectedId",
    "setDetailOpen", "automaticSelectionRef", "regionProjection",
  ]);
  function run(visibleLocations: { location_id: string }[], selectedId: string, sourceLoading = false, regionalReady = false) {
    const view = { setSelectedId: vi.fn(), setDetailOpen: vi.fn(), automaticSelectionRef: { current: null as string | null } };
    reconcile(sourceLoading, visibleLocations, selectedId, view.setSelectedId, view.setDetailOpen, view.automaticSelectionRef, { ready: regionalReady });
    return view;
  }

  it("선택 조건의 위치를 불러오는 동안의 빈 목록은 선택과 상세를 지우지 않는다", () => {
    const loading = run([], "a", true);
    expect(loading.setSelectedId).not.toHaveBeenCalled();
    expect(loading.setDetailOpen).not.toHaveBeenCalled();
  });

  it("아직 보이는 선택은 유지하고, 빠진 선택만 대체하며 상세를 닫는다", () => {
    const kept = run([{ location_id: "b" }, { location_id: "a" }], "a");
    expect(kept.setSelectedId).not.toHaveBeenCalled();
    expect(kept.setDetailOpen).not.toHaveBeenCalled();
    const replaced = run([{ location_id: "b" }], "a");
    expect(replaced.setSelectedId).toHaveBeenCalledWith("b");
    expect(replaced.setDetailOpen).toHaveBeenCalledWith(false);
    expect(replaced.automaticSelectionRef.current).toBe("b");
    const initial = run([{ location_id: "b" }], "");
    expect(initial.setSelectedId).toHaveBeenCalledWith("b");
    expect(initial.automaticSelectionRef.current).toBeNull();
    const afterRegionalMap = run([{ location_id: "b" }], "", false, true);
    expect(afterRegionalMap.automaticSelectionRef.current).toBe("b");
    const empty = run([], "a");
    expect(empty.setSelectedId).toHaveBeenCalledWith("");
    expect(empty.setDetailOpen).toHaveBeenCalledWith(false);
  });

  it("같은 위치의 새 객체와 자동 대체 선택은 카메라를 옮기지 않고 명시 선택만 옮긴다", () => {
    const camera = effectWith("[mapReady, selectedLocationId]", [
      "automaticSelectionRef", "selectedLocationId", "selectedPositionRef", "map", "mapReady",
      "zoomOnFirstMoveRef", "sheetOffset",
    ], ["SELECTED_ZOOM"]);
    const easeTo = vi.fn();
    const map = { current: { easeTo, getContainer } };
    const automaticSelectionRef = { current: null as string | null };
    const zoomOnFirstMoveRef = { current: false };
    const selectedPositionRef = { current: null as [number, number] | null };
    let previous: unknown[] | undefined;
    // React처럼 의존성이 같으면 effect를 다시 실행하지 않는다. 위치 ref는 매 commit 갱신한다.
    const commit = (id: string, position: [number, number]) => {
      selectedPositionRef.current = position;
      const deps = [true, id];
      if (previous && deps.every((dep, index) => Object.is(dep, previous![index]))) return;
      previous = deps;
      camera(automaticSelectionRef, id, selectedPositionRef, map, true, zoomOnFirstMoveRef, () => [0, 0]);
    };
    commit("a", [127, 37]);
    expect(easeTo).toHaveBeenCalledTimes(1);
    commit("a", [127, 37]);
    expect(easeTo).toHaveBeenCalledTimes(1);
    automaticSelectionRef.current = "b";
    commit("b", [128, 36]);
    expect(easeTo).toHaveBeenCalledTimes(1);
    expect(automaticSelectionRef.current).toBeNull();
    commit("c", [129, 35]);
    expect(easeTo).toHaveBeenLastCalledWith({ center: [129, 35], duration: 500, offset: [0, 0] });
  });

  it("필터 결과를 불러오는 동안 보던 위치를 이전 목록에서 유지해 카메라가 되돌아가지 않는다", () => {
    const resolve = new Function(ts.transpileModule(
      declaration("resolveSelection") + "\nreturn resolveSelection;",
      { compilerOptions: { target: ts.ScriptTarget.ES2022 } },
    ).outputText)() as (
      visible: { location_id: string }[], selectedId: string, filterLoading: boolean, held: { location_id: string }[][],
    ) => { location_id: string } | undefined;
    const a = { location_id: "a" };
    const b = { location_id: "b" };
    // 로딩 중 빈 목록: 이전 source 목록(또는 기본 catalog)의 같은 위치를 유지한다.
    expect(resolve([], "a", true, [[b, a], []])).toBe(a);
    expect(resolve([], "a", true, [[], [a]])).toBe(a);
    // 로딩이 아니면 기존처럼 보이는 첫 위치로 대체하고, 빈 목록이면 선택이 없다.
    expect(resolve([b], "a", false, [[a]])).toBe(b);
    expect(resolve([], "a", false, [[a]])).toBeUndefined();
    expect(resolve([b, a], "a", true, [])).toBe(a);

    // 실제 effect를 id → (로딩) → 같은 id 순서로 replay해 easeTo가 다시 불리지 않는지 본다.
    const camera = effectWith("[mapReady, selectedLocationId]", [
      "automaticSelectionRef", "selectedLocationId", "selectedPositionRef", "map", "mapReady",
      "zoomOnFirstMoveRef", "sheetOffset",
    ], ["SELECTED_ZOOM"]);
    const easeTo = vi.fn();
    const refs = { automatic: { current: null }, position: { current: null as [number, number] | null }, zoom: { current: false } };
    let previous: string | undefined;
    const commit = (visible: { location_id: string }[], loading: boolean, held: { location_id: string }[][]) => {
      const selected = resolve(visible, "a", loading, held);
      refs.position.current = selected ? [127, 37] : null;
      if (selected?.location_id === previous) return;
      previous = selected?.location_id;
      camera(refs.automatic, previous, refs.position, { current: { easeTo, getContainer } }, true, refs.zoom, () => [0, 0]);
    };
    commit([a, b], false, []);
    expect(easeTo).toHaveBeenCalledTimes(1);
    commit([], true, [[a, b], []]);
    commit([{ location_id: "a" }], false, []);
    expect(easeTo).toHaveBeenCalledTimes(1);
  });

  it("기본 카메라로 시작했으면 첫 선택 이동에서만 확대한다", () => {
    const camera = effectWith("[mapReady, selectedLocationId]", [
      "automaticSelectionRef", "selectedLocationId", "selectedPositionRef", "map", "mapReady",
      "zoomOnFirstMoveRef", "sheetOffset",
    ], ["SELECTED_ZOOM"]);
    const easeTo = vi.fn();
    const zoomOnFirstMoveRef = { current: true };
    const move = (id: string, position: [number, number], covered = 0) => camera(
      { current: null }, id, { current: position }, { current: { easeTo, getContainer } }, true, zoomOnFirstMoveRef, () => [0, covered ? -covered / 2 : 0],
    );
    move("a", [127, 37]);
    expect(easeTo).toHaveBeenLastCalledWith({ center: [127, 37], duration: 500, zoom: 7.2, offset: [0, 0] });
    move("b", [128, 36]);
    expect(easeTo).toHaveBeenLastCalledWith({ center: [128, 36], duration: 500, offset: [0, 0] });
    // 접힌 시트가 덮는 만큼 위로 올려 보이는 자리의 가운데에 둔다.
    move("c", [129, 35], 200);
    expect(easeTo).toHaveBeenLastCalledWith({ center: [129, 35], duration: 500, offset: [0, -100] });
  });

  it("지도 center/zoom prop은 첫 카메라로 고정해 선택 effect만 카메라를 옮긴다", () => {
    const attributes = new Map<string, string>();
    function find(node: ts.Node) {
      if (ts.isJsxOpeningElement(node) && node.tagName.getText(tree) === "VWorldMapView") {
        for (const property of node.attributes.properties) {
          if (ts.isJsxAttribute(property) && property.initializer && ts.isJsxExpression(property.initializer)) {
            attributes.set(property.name.getText(tree), property.initializer.expression?.getText(tree) ?? "");
          }
        }
      }
      ts.forEachChild(node, find);
    }
    find(tree);
    expect(attributes.get("center")).toBe("initialCamera.center");
    expect(attributes.get("zoom")).toBe("initialCamera.zoom");
  });

  it("예보 종류만 선택하면 지난 예보를 현재 값처럼 조회하지 않고 안내한다", async () => {
    const detail = effectWith("[detailOpen, refreshToken, selectedLocationId, providerFilter, kindFilter]", [
      "setValues", "setForecast", "setMessage", "setForecastMessage", "setLastRefreshedAt",
      "setLoading", "setForecastLoading", "selectedLocationId", "getLatest", "getForecast",
      "forecastWindowStart", "providerFilter", "kindFilter", "detailOpen",
      "forecastWindowEnd", "FORECAST_DETAIL_LIMIT",
    ], ["CURRENT_KINDS", "includesCurrentKind"]);
    const mount = (kindFilter: string[] | undefined) => {
      const view = {
        setMessage: vi.fn(), setLoading: vi.fn(),
        getLatest: vi.fn(() => Promise.resolve({ data: [], meta: {} })),
        getForecast: vi.fn(() => Promise.resolve({ data: [] })),
      };
      const cleanup = detail(vi.fn(), vi.fn(), view.setMessage, vi.fn(), vi.fn(), view.setLoading, vi.fn(),
        "a", view.getLatest, view.getForecast, () => "2026-10-27T00:00:00+09:00", undefined, kindFilter, true,
        () => "2026-10-28T15:00:00.000Z", 5000);
      return { ...view, cleanup };
    };
    const forecastOnly = mount(["short", "mid"]);
    expect(forecastOnly.getLatest).not.toHaveBeenCalled();
    expect(forecastOnly.getForecast).toHaveBeenCalledTimes(1);
    expect(forecastOnly.setMessage).toHaveBeenCalledWith("선택한 종류에는 현재 값이 없습니다.");
    expect(forecastOnly.setLoading).toHaveBeenLastCalledWith(false);
    forecastOnly.cleanup?.();
    for (const kinds of [undefined, ["short", "observed"], ["alert"]]) {
      const current = mount(kinds);
      expect(current.getLatest).toHaveBeenCalledTimes(1);
      current.cleanup?.();
    }
    // 남은 then/finally가 테스트 밖에서 돌지 않게 microtask를 비운다.
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
  });
});
