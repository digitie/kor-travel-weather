"use client";

import { CanvasRenderer, SVGRenderer } from "echarts/renderers";
import * as echarts from "echarts/core";

export {
  DEFAULT_ECHARTS_RENDERER, ECHARTS_RENDERERS, THEMES, THEME_KEYS,
  buildChartCss, distributeColors, flattenColor, getColorsCount, indicatorBackground,
  normalizeColor, resolveColors, withAlpha,
  type AtLeastOneThemeColor, type ChartConfig, type EChartsRenderer, type ResolvedColors, type ThemeKey,
} from "@kor-travel/ui/chart-runtime";

echarts.use([CanvasRenderer, SVGRenderer]);

export function seriesPaint(slots: string[]): string | echarts.graphic.LinearGradient {
  if (slots.length <= 1) return slots[0] ?? "rgba(120, 120, 120, 1)";
  const stops = slots.map((color, i) => ({ offset: i / (slots.length - 1), color }));
  return new echarts.graphic.LinearGradient(0, 0, 1, 0, stops);
}
