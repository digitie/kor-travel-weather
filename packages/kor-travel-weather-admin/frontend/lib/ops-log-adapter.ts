import {
  isValidRequestId, type OpsConsoleLogs, type OpsConsoleTimeline,
  type OpsLogConsoleProps, type OpsTimelineItem,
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
  if (!response.data.first_cursor || !Array.isArray(response.data.items)) {
    throw new Error("기간별 로그 조회를 지원하지 않습니다.");
  }
  return response;
};

type TimelineWire = {
  items: OpsTimelineItem[];
  request_id?: string;
  http?: OpsConsoleTimeline["http"];
};

export const loadWeatherTimeline: OpsLogConsoleProps["loadTimeline"] = async (id, signal) => {
  if (!isValidRequestId(id)) throw new Error("요청 ID 형식이 올바르지 않습니다.");
  const { data, meta } = await readOps<TimelineWire>(opsPath("timeline", id), signal);
  // meta.request_id는 조회 자체의 ID다. 명시된 다른 요청의 결과는 결합하지 않는다.
  if (data.request_id !== undefined && data.request_id !== id) {
    throw new Error("조회 대상과 응답의 요청 ID가 다릅니다.");
  }
  const items = data.items.map((item) => {
    // request_log_id 대신 연관 요청 ID를 전달한다. 같은 시각의 중복은 Common이 구분한다.
    if (item.kind === "request") return { ...item, ref: id };
    return item;
  });
  // HTTP 요약은 단일 요청이 확인된 경우에만 사용한다. summary 문자열은 역파싱하지 않는다.
  const unique = items.filter((item) => item.kind === "request").length === 1;
  const sources = meta.sources ?? [];
  const complete = sources.length > 0 && sources.every((s) => s.status === "ok");
  return {
    meta,
    data: { request_id: id, items, ...(complete && unique && data.http ? { http: data.http } : {}) },
  };
};
