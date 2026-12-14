import {
  isValidRequestId, type OpsConsoleLogs, type OpsLogConsoleProps, type OpsTimelineData,
} from "@kor-travel/ui/ops";

import { opsPath, opsQuery, readOps } from "@/lib/ops-client";

// 화면 재렌더링마다 함수가 달라지면 Common의 요청 취소·재조회가 반복된다.
export const loadWeatherLogs: OpsLogConsoleProps["loadLogs"] = async (query, signal) => {
  const { source, minutes, page_size, min_level, q, cursor } = query;
  const response = await readOps<OpsConsoleLogs>(
    opsQuery("logs", { source, minutes, page_size, min_level, q: q?.trim(), cursor }),
    signal,
  );
  // 미지원 API가 minutes를 무시하고 기존 단일 원천을 돌려주는 경우를 거부한다.
  const { first_cursor, items } = response.data;
  const next = response.meta.page?.next_cursor;
  if (!Array.isArray(items) || typeof first_cursor !== "string" || !first_cursor
    || (next != null && (typeof next !== "string" || !next))) {
    throw new Error("기간별 로그 조회를 지원하지 않습니다.");
  }
  return response;
};

export const loadWeatherTimeline: OpsLogConsoleProps["loadTimeline"] = async (id, signal) => {
  if (!isValidRequestId(id)) throw new Error("요청 ID 형식이 올바르지 않습니다.");
  const { data, meta } = await readOps<OpsTimelineData>(opsPath("timeline", id), signal);
  // meta.request_id는 조회 자체의 ID다. 다른 요청의 이벤트를 현재 선택에 붙이지 않는다.
  const { request_id, items } = data;
  if (request_id !== id || !Array.isArray(items)
    || items.some((item) => item.kind === "request" && item.ref !== id)) {
    throw new Error("조회 대상과 응답의 요청 ID가 다릅니다.");
  }
  // Weather는 HTTP 요약을 제공하지 않는다. summary나 조회 자체의 소요 시간으로 추정하지 않는다.
  return { meta, data: { request_id, items } };
};
