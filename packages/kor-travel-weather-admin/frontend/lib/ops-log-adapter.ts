import type { LogExplorerProps, OpsLogConsoleProps } from "@kor-travel/ui/ops";

import { weatherReaders } from "@/lib/ops-client";
import { logView, type WeatherItems } from "@/lib/ops-weather-view";

export const loadWeatherLogs: OpsLogConsoleProps["loadLogs"] = (query, signal) => {
  const { source, minutes, page_size, min_level, q, cursor } = query;
  return weatherReaders.logs.loadLogs({ source, minutes, page_size, min_level, q: q?.trim(), cursor }, signal);
};

export const loadWeatherTimeline: OpsLogConsoleProps["loadTimeline"] = async (id, signal) => {
  const { data, meta } = await weatherReaders.logs.loadTimeline(id, signal);
  // Weather는 HTTP 요약을 제공하지 않는다. 조회 자체의 소요 시간으로 추정하지 않는다.
  return { meta, data: { request_id: data.request_id, items: data.items } };
};

// 기간 검색과 달리 minutes 없이 시스템 원천의 첫 목록과 실시간 원장 위치를 함께 받는다.
export const fetchWeatherSystemLogs: LogExplorerProps["fetchPage"] = async ({ filters, cursor, pageSize }, signal) => {
  const { data, meta } = await weatherReaders.read<WeatherItems<Parameters<typeof logView>[0]>>(
    signal, "/logs", { source: "system", min_level: filters.min_level, q: filters.q, cursor, page_size: pageSize },
  );
  return {
    items: data.items.map(logView), sources: meta.sources, nextCursor: meta.page?.next_cursor ?? null,
    liveCursor: meta.live_cursor, ledgerId: meta.ledger_id,
  };
};
