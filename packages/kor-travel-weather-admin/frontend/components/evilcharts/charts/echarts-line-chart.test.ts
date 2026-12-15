import { createLineState, toggleLineSelection } from "@kor-travel/ui/chart-runtime";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it, vi } from "vitest";
import { EChartsLineChart } from "@kor-travel/ui/echarts-line-chart";
import WeatherTemperatureChart from "../../weather-temperature-chart";

it("같은 배치의 연속 선택에서도 최신 콜백만 한 번씩 부른다", () => {
  const live = createLineState();
  const first = vi.fn(), next = vi.fn(), setter = vi.fn(), hovered = vi.fn();
  live.handlers.onSelectionChange = first;
  toggleLineSelection(live, "temperature", null, setter, hovered);
  live.handlers.onSelectionChange = next;
  toggleLineSelection(live, "temperature", null, setter, hovered);
  expect(first.mock.calls).toEqual([["temperature"]]);
  expect(next.mock.calls).toEqual([[null]]);
  expect(setter.mock.calls).toEqual([["temperature"], [null]]);
});

it("서버에서는 그리기 엔진을 시작하지 않고 기온 범례와 색상 변수를 출력한다", () => {
  const html = renderToStaticMarkup(createElement(EChartsLineChart, {
    data: [{ time: "12:00", temperature: 0 }], xDataKey: "time",
    config: { temperature: { label: "기온 (℃)", colors: { light: ["var(--brand)"] } } },
  }, createElement(EChartsLineChart.Line, { dataKey: "temperature" }),
  createElement(EChartsLineChart.Legend, { isClickable: true })));
  expect(html).toContain("기온 (℃)");
  expect(html).toContain("--color-temperature-0: var(--brand)");
  expect(html).toContain('aria-pressed="true"');
  expect(html).not.toContain("<canvas");
});

it("기온 그래프의 끊어진 구간마다 앱 테마 색상과 전용 높이 클래스를 유지한다", () => {
  const model = {
    segments: ["temperature_0", "temperature_1"],
    data: [
      { time: "2026-01-01 00:00", temperature_0: 0, temperature_1: null },
      { time: "2026-01-01 04:00", temperature_0: null, temperature_1: -1 },
    ],
  };
  const html = renderToStaticMarkup(createElement(WeatherTemperatureChart, { model }));
  expect(html).toContain("weather-temperature-echarts");
  for (const key of model.segments) expect(html).toContain(`--color-${key}-0: var(--brand)`);
});
