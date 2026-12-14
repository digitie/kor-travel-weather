import { createLineState, toggleLineSelection } from "@kor-travel/ui/chart-runtime";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it, vi } from "vitest";
import { EChartsLineChart } from "./echarts-line-chart";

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
