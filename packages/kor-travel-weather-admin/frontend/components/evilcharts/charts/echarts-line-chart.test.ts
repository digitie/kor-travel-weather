import { createLineState, toggleLineSelection, useLineDrawing } from "@kor-travel/ui/chart-runtime";
import { createElement, useState } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { expect, it, vi } from "vitest";
import { EChartsLineChart } from "./echarts-line-chart";

vi.mock("@kor-travel/ui/chart-runtime", { spy: true });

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

it("다시 렌더링해도 차트 상태는 한 번만 만들고 다른 차트와 공유하지 않는다", () => {
  const create = vi.mocked(createLineState).mockClear();
  const draw = vi.mocked(useLineDrawing).mockClear().mockImplementation(function useRedraw() {
    const [redrawn, setRedrawn] = useState(false);
    if (!redrawn) setRedrawn(true);
  });
  try {
    const chart = createElement(EChartsLineChart, { data: [], xDataKey: "time", config: {} });
    renderToStaticMarkup(chart);
    renderToStaticMarkup(chart);
    expect(draw).toHaveBeenCalledTimes(4);
    expect(create).toHaveBeenCalledTimes(2);
    expect(draw.mock.calls[0]![0].live).toBe(draw.mock.calls[1]![0].live);
    expect(draw.mock.calls[0]![0].live).not.toBe(draw.mock.calls[2]![0].live);
  } finally {
    draw.mockRestore();
    create.mockRestore();
  }
});
