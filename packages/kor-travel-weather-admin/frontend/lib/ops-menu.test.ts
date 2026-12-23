// SPDX-License-Identifier: GPL-3.0-or-later
import { describe, expect, it } from "vitest";

import { activeWeatherMenuId, weatherAdminMenu, weatherOpsGroups } from "./ops-menu";

const full = weatherOpsGroups(["logs", "calls", "dagster", "overview", "datasets", "resources", "failures"]);

describe("날씨 운영 메뉴", () => {
  it("공통 순서를 따르고 수집 실행을 한 번만 노출한다", () => {
    expect(full.map((group) => [group.label, group.items.map((item) => item.label)])).toEqual([
      ["수집 파이프라인", ["운영 개요", "Dagster 카탈로그", "실패 알림", "스케줄·센서", "수집 일정", "데이터셋 신선도", "자원·실시간 지표"]],
      ["모니터링", ["API 호출", "로그·요청 타임라인"]],
      ["수집 도구", ["수집 실행"]],
    ]);
    // 앱 전용 그룹은 라벨이 아니라 공용 id로 찾는다.
    expect(full.map((group) => group.id)).toContain("ops-extensions");
    expect(full.find((group) => group.id === "ops-extensions")?.label).toBe("수집 도구");
    expect(full.flatMap((group) => group.items.map((item) => item.href))).toEqual([
      "/admin/ops", "/admin/ops/dagster", "/admin/ops/failures", "/admin/ops/schedules", "/admin/ops/collections",
      "/admin/ops/datasets", "/admin/ops/resources", "/admin/ops/calls", "/admin/ops/logs", "/sync-runs",
    ]);
  });

  it.each([
    ["/admin/ops", "ops-overview"], ["/admin/ops/overview", "ops-overview"],
    ["/admin/dagster", "ops-dagster"], ["/admin/ops/dagster/jobs/weather%3Ajob", "ops-dagster"],
    ["/admin/ops/dagster/runs/run-id", "ops-dagster"], ["/admin/ops/schedules", "ops-schedules"],
    ["/admin/ops/failures/hash", "ops-failures"], ["/admin/ops/calls/call-id", "ops-calls"],
    ["/admin/ops/timeline/request-id", "ops-logs"], ["/admin/ops/timeline", "ops-logs"],
    ["/admin/ops/collections", "ops-collections"], ["/admin/ops/collections/daily_job", "ops-collections"], ["/admin/ops/unknown", null], ["/sync-runs", "sync-runs"],
  ])("%s의 부모 항목을 선택한다", (path, expected) => {
    expect(activeWeatherMenuId(full, path)).toBe(expected);
  });

  it("실시간 구독과 무관하게 저장 로그 권한으로 메뉴를 정한다", () => {
    const links = (caps: string[]) => weatherOpsGroups(caps).flatMap((group) => group.items.map((item) => item.href));
    expect(links(["logs"])).toEqual(["/admin/ops/logs", "/sync-runs"]);
    expect(links(["live"])).toEqual(["/sync-runs"]);
  });

  it("권한이 없는 화면과 그 상세 경로에 부모를 부여하지 않는다", () => {
    const groups = weatherOpsGroups(["calls", "schedules", "timeline"]);
    expect(groups.flatMap((group) => group.items.map((item) => item.href))).toEqual(["/admin/ops/calls", "/sync-runs"]);
    expect(activeWeatherMenuId(groups, "/admin/ops/timeline/request")).toBeNull();
    expect(activeWeatherMenuId(groups, "/admin/ops/schedules")).toBeNull();
    expect(weatherOpsGroups([]).map((group) => group.id)).toEqual(["ops-extensions"]);
  });
});

it("보안 메뉴에서 현재 설정 하위 경로를 선택한다", () => {
  const groups = weatherAdminMenu([]);
  for (const path of ["/settings/audit", "/settings/credentials"]) {
    expect(activeWeatherMenuId(groups, path)).toBe(path);
  }
});
