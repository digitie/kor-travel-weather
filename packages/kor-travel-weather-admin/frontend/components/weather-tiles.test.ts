// SPDX-License-Identifier: GPL-3.0-or-later
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it, vi } from "vitest";

import { VWorldMapView } from "./vworld-map-view";

const upstream = vi.hoisted(() => ({ useMap: vi.fn(), view: vi.fn() }));
vi.mock("maplibre-gl", () => ({ setWorkerUrl: vi.fn() }));
vi.mock("vworld-map-web", () => ({ useMap: upstream.useMap, VWorldMapView: upstream.view }));

it("키가 있으면 엔진 장애 감지기와 다섯 가지 지도 선택을 연결한다", () => {
  const markup = renderToStaticMarkup(createElement(VWorldMapView, {
    center: [127, 37], zoom: 10, apiKey: "fixture", layerType: "Hybrid",
  }));
  const props = upstream.view.mock.lastCall![0];
  expect(props.onBasemapStatus).toBeTypeOf("function");
  expect(props.layerType).toBe("Hybrid");
  expect(props.transformRequest).toBeUndefined();
  expect(markup).toContain('aria-label="바탕지도"');
  expect(markup.match(/<option /g)).toHaveLength(5);
});

it("키가 없으면 로컬 타일로 대체하고 전환을 숨긴다", () => {
  const markup = renderToStaticMarkup(createElement(VWorldMapView, { center: [127, 37], zoom: 10 }));
  expect(upstream.view.mock.lastCall![0].transformRequest).toBeTypeOf("function");
  expect(markup).not.toContain('aria-label="바탕지도"');
});

it("건너뛰기 링크와 도착점이 지도 엔진을 감싼다", () => {
  upstream.view.mockReturnValueOnce(createElement("button", null, "기상 표식"));
  const html = renderToStaticMarkup(createElement(VWorldMapView, { center: [127, 37], zoom: 10 }));
  expect(html).toMatch(/지도 건너뛰기.*기상 표식.*지도 표식 끝/);
  const target = html.match(/href="#([^"]+)"/)?.[1];
  expect(html).toContain('id="' + decodeURIComponent(target ?? "") + '"');
});
