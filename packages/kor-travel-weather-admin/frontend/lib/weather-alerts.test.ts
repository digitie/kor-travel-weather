import { describe, expect, it } from "vitest";
import type { AlertContext, WeatherMarkerAlert, WeatherMarkerCompact } from "./api";
import { weatherNotices } from "./weather-alerts";

const context: AlertContext = {
  mapping_status: "exact", collection_status: "fresh", last_success_at: "2026-12-26T11:50:00Z",
  evaluated_at: "2026-12-26T11:55:00Z", marine_coverage: "not_checked", total_count: 1, truncated: false,
};
const row: WeatherMarkerAlert = {
  value_id: "event", value_text: "강풍주의보", metric_name: "강풍", severity: "주의보",
  area_name: "무안군", scope: "exact", alert_state: "active", issued_at: "2026-12-25T21:30:00Z",
};
const marker: WeatherMarkerCompact = {
  location_id: "point", measurement_point: null, latest: [], alerts: [row], alert_context: context,
};
const point = { name: "무안국제공항" };

describe("지도와 상세의 특보", () => {
  it("위치가 구역에 들어가야 발효로 보이고 발표 시각은 한국 시각이다", () => {
    expect(weatherNotices(marker, point)).toMatchObject([{ status: "발효", issued: "발표 시각 · 12.26 06:30", title: "강풍주의보" }]);
    const partial = weatherNotices({ ...marker, alerts: [{ ...row, scope: "partial" }] }, point)[0];
    expect(partial.status).toBe("일부 지역 발효");
    expect(partial.description).toContain("포함되는지는 확인되지 않았습니다");
  });
  it.each(["scheduled", "expiry_unconfirmed", "needs_review"] as const)("발표 상태 %s와 늦음을 함께 표시한다", alert_state => {
    const notice = weatherNotices({ ...marker, alerts: [{ ...row, alert_state, scope: "partial" }],
      alert_context: { ...context, collection_status: "delayed" } }, point)[0];
    expect(notice.status).toContain({ scheduled: "발효 예정", expiry_unconfirmed: "해제 확인 못 함", needs_review: "확인 필요" }[alert_state]);
    expect(notice.status).toContain("일부 지역");
    expect(notice.status).toContain("늦음");
    expect(notice.description).not.toContain("발효 중입니다");
  });
  it("오래된 발효와 수집 실패는 현재 발효로 단정하지 않는다", () => {
    for (const collection_status of ["delayed", "unavailable"] as const) {
      const alert_context = { ...context, collection_status };
      expect(weatherNotices({ ...marker, alert_context }, point)[0].description).toContain("마지막 확인");
      expect(weatherNotices({ ...marker, alert_context, alerts: [] }, point)[0].title).toBe("특보 확인 불가");
    }
  });
  it("구역을 모르면 확인 불가, 대응이 있는 빈 목록은 해제 문구 없이 둔다", () => {
    const empty = { ...marker, alerts: [], alert_scope_unverified: true };
    expect(weatherNotices({ ...empty, alert_context: { ...context, mapping_status: "unknown" } }, point)[0].title).toBe("특보 확인 불가");
    expect(weatherNotices({ ...empty, alert_context: { ...context, mapping_status: "partial" } }, point)).toEqual([]);
  });
  it("해수욕장은 해상 안내를 함께 표시하고 특보를 끄면 숨긴다", () => {
    const beach = { name: "해운대해수욕장" };
    expect(weatherNotices(marker, beach).map(x => x.title)).toEqual(["강풍주의보", "해상 특보는 확인하지 않음"]);
    expect(weatherNotices(marker, beach, ["observed"])).toEqual([]);
    expect(weatherNotices(undefined, beach)).toEqual([]);
  });
  it("이전 응답은 특보명을 유지하고 시각이나 범위를 추측하지 않는다", () => {
    expect(weatherNotices({ ...marker, alert_context: undefined, alerts: [{ ...row, scope: undefined, issued_at: null, alert_state: undefined }] }, point))
      .toMatchObject([{ title: "강풍주의보", issued: "발표 시각 미확인", status: "확인 필요", legacySeverity: undefined }]);
  });
});
