// SPDX-License-Identifier: GPL-3.0-or-later
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { afterEach, expect, it, vi } from "vitest";
import { VWorldWeatherClusters } from "./vworld-map-view";

// Node 시험에서 같은 지도 인스턴스를 유지한 채 부모의 markers 갱신만 다시 커밋한다.
const fixture = vi.hoisted(() => ({
  map: vi.fn(), refs: [] as { current: unknown }[], index: 0,
  mount: vi.fn(), displayed: vi.fn(),
}));
vi.mock("react", async (original) => ({
  ...await original<typeof import("react")>(),
  useRef: (value: unknown) => fixture.refs[fixture.index++] ??= { current: value },
  useLayoutEffect: (commit: () => void) => commit(),
  useEffect: fixture.mount,
}));
vi.mock("@kor-travel/ui/map-marker-skip", () => {
  const task = { moved: vi.fn(), displayed: fixture.displayed, cancel: vi.fn() };
  const first = () => task;
  const second = () => task;
  return { useClusterZoomAnnouncement: (key: string) => ({ begin: key === "a" ? first : second, status: null }) };
});
vi.mock("vworld-map-web", () => ({ useMap: fixture.map }));
vi.mock("maplibre-gl", () => ({
  setWorkerUrl: vi.fn(),
  Marker: class {
    setLngLat() { return this; }
    addTo() { return this; }
    remove() {}
  },
}));

afterEach(() => {
  vi.unstubAllGlobals();
  vi.clearAllMocks();
  fixture.refs.length = 0;
});

it.each(["viewport", "filter", "move", "source", "center"])("묶음 도착 이후 %s 변경", async (change) => {
  const listeners = new Map<string, Set<(event: object) => void>>();
  const emit = (name: string, event = {}) => listeners.get(name)?.forEach(fn => fn(event));
  const frames = new Map<number, () => void>();
  let id = 0;
  vi.stubGlobal("requestAnimationFrame", (fn: () => void) => { frames.set(++id, fn); return id; });
  vi.stubGlobal("cancelAnimationFrame", (key: number) => frames.delete(key));
  const flush = () => {
    for (const [key, fn] of frames) { frames.delete(key); fn(); }
  };
  const click = vi.fn();
  vi.stubGlobal("document", { createElement: () => ({
    dataset: {}, style: {}, getAttribute: vi.fn(), setAttribute: vi.fn(),
    addEventListener: (_: string, fn: () => void) => click.mockImplementation(fn),
  }) });
  let source = { getClusterExpansionZoom: async () => 14, setData: vi.fn() };
  let zoom = 11;
  let lng = 127;
  let loaded = true;
  const map = {
    on(name: string, fn: (event: object) => void) {
      if (!listeners.has(name)) listeners.set(name, new Set());
      listeners.get(name)!.add(fn);
    },
    off: vi.fn(), removeSource: vi.fn(), removeLayer: vi.fn(),
    getZoom: () => zoom, getCenter: () => ({ lng, lat: 37 }), getCanvas: () => null,
    getContainer: () => ({ getBoundingClientRect: () => ({ width: 390, height: 640 }) }),
    getSource: () => source, getLayer: () => true, isMoving: () => false,
    isStyleLoaded: () => true, isSourceLoaded: () => loaded, easeTo: vi.fn(),
    querySourceFeatures: () => zoom === 11 ? [{
      geometry: { type: "Point", coordinates: [127, 37] }, properties: { cluster_id: 1, point_count: 3 },
    }] : [],
  };
  fixture.map.mockReturnValue(map);
  const render = (filterKey: string) => {
    fixture.index = 0;
    renderToStaticMarkup(createElement(VWorldWeatherClusters, { markers: [], filterKey, viewportZoom: zoom }));
  };
  render("a");
  const cleanup = fixture.mount.mock.calls.at(-1)![0]();
  try {
    flush();
    click({ stopPropagation: vi.fn() });
    await Promise.resolve();
    const event = map.easeTo.mock.calls[0][1];
    emit("movestart", event);
    zoom = 14;
    emit("moveend", event);
    emit("idle");
    flush();
    expect(fixture.displayed).not.toHaveBeenCalled();
    loaded = false;
    render(change === "filter" ? "b" : "a");
    expect(source.setData).toHaveBeenCalledTimes(2);
    if (change === "source") source = { ...source };
    if (change === "move") emit("movestart");
    if (change === "center") lng++;
    emit("idle");
    flush();
    expect(fixture.displayed).not.toHaveBeenCalled();
    loaded = true;
    emit("idle");
    flush();
    emit("idle");
    flush();
    expect(fixture.displayed).toHaveBeenCalledTimes(change === "viewport" ? 1 : 0);
    if (change === "viewport") expect(fixture.displayed).toHaveBeenCalledWith("1", { points: 0, clusters: 0 });
  } finally {
    cleanup();
  }
});
