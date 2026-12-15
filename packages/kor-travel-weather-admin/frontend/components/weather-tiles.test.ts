// SPDX-License-Identifier: GPL-3.0-or-later
import { createElement, useEffect, type ReactNode } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it, vi } from "vitest";

import { VWorldMapView } from "./vworld-map-view";

const upstream = vi.hoisted(() => ({ useMap: vi.fn(), view: vi.fn() }));
vi.mock("maplibre-gl", () => ({ setWorkerUrl: vi.fn() }));
vi.mock("vworld-map-web", () => ({ useMap: upstream.useMap, VWorldMapView: upstream.view }));
vi.mock("react", async original => ({ ...await original<typeof import("react")>(), useEffect: vi.fn() }));

function fixture() {
  const state = vi.fn();
  const handlers = new Map<string, (event?: unknown) => void>();
  let tiles: string[] = [];
  upstream.useMap.mockReturnValue({
    on: (name: string, handler: () => void) => handlers.set(name, handler),
    off: (name: string) => handlers.delete(name),
    isStyleLoaded: () => true,
    areTilesLoaded: () => true,
    getStyle: () => ({ sources: { base: { type: "raster" }, points: { type: "geojson" } } }),
    coveringTiles: () => tiles.map(key => ({ key })),
  });
  upstream.view.mockImplementation(({ children }: { children: ReactNode }) => children);
  const effects = vi.mocked(useEffect);
  effects.mockClear();
  renderToStaticMarkup(createElement(VWorldMapView, {
    center: [127, 37], zoom: 10, onTileStateChange: state,
  }));
  const error = upstream.view.mock.lastCall![0].onError;
  const tile = (key: string) => ({ sourceId: "base", tile: { tileID: { key }, state: "loaded" } });
  return {
    state,
    fail: (key?: string, name = "Error") =>
      error({ error: { name, message: "외부 오류 본문" }, ...(key ? tile(key) : {}) }),
    load: () => effects.mock.calls.map(([effect]) => effect()),
    idle: (...keys: string[]) => { tiles = keys; handlers.get("idle")!(); },
    loaded: (key: string) => handlers.get("sourcedata")!(tile(key)),
  };
}

it("최초 타일 실패와 재진입을 알리고 빈 화면이나 다른 타일 성공으로 복구를 단정하지 않는다", () => {
  const view = fixture();
  view.fail("a", "AbortError");
  expect(view.state).not.toHaveBeenCalled();
  view.fail("a");
  expect(view.state).toHaveBeenCalledWith({ visible: true, failures: 1 });
  const cleanup = view.load();
  view.idle();
  view.loaded("b");
  view.idle("a", "b");
  expect(view.state).toHaveBeenCalledTimes(1);
  view.idle("b");
  expect(view.state).toHaveBeenLastCalledWith({ visible: false, failures: 0 });
  view.idle("a", "b");
  expect(view.state).toHaveBeenLastCalledWith({ visible: true, failures: 1 });
  view.loaded("a");
  view.idle("a", "b");
  expect(view.state).toHaveBeenLastCalledWith({ visible: false, failures: 0 });
  for (const release of cleanup) release?.();
});

it("타일을 특정할 수 없는 오류는 원문을 노출하지 않고 타일 로드만으로 해제하지 않는다", () => {
  const view = fixture();
  const cleanup = view.load();
  view.fail();
  view.idle("b");
  expect(view.state).toHaveBeenCalledExactlyOnceWith({ visible: true, failures: 1 });
  for (const release of cleanup) release?.();
});
