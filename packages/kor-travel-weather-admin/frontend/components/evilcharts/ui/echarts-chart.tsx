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
