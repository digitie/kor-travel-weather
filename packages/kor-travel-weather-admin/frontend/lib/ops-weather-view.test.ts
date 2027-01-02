import { describe, expect, it } from "vitest";

import { countingLocations, datasetView, locationChecks, locationCountText, shrunkDatasets, type WeatherDataset } from "./ops-weather-view";

const row: WeatherDataset = {
  dataset_key: "sample", label: "sample", state: "fresh", consecutive_failures: 0, allowed_actions: [],
  flags: { partial: false, skipped: false }, policy: { expected_interval_ms: 3_600_000, sla_ms: 7_200_000 },
  actual: { last_success_at: null, last_update_at: null, last_attempt_at: null, latest_status: null },
};
const delayed = (locations?: WeatherDataset["locations"]) => datasetView({ ...row, locations }, true).dimensions;

describe("데이터셋의 지연 지점", () => {
  it("전체 가운데 몇 곳이 늦었는지 보인다", () => {
    expect(delayed({ status: "ok", total: 1200, delayed: 3, lost: 0 })).toEqual([
      { key: "delayed_locations", label: "지연 지점", value: "지연\u00a03\u00a0/\u00a01,200곳" },
    ]);
    expect(delayed({ status: "ok", total: 1200, delayed: 0, lost: 100 })?.[0]?.value)
      .toBe("지연\u00a00 · 끊김\u00a0100\u00a0/\u00a01,200곳");
    expect(delayed({ status: "ok", total: 0, delayed: 0, lost: 0 })?.[0]?.value).toBe("받은 곳 없음");
  });

  it("원천이 주지 않는 곳은 전체에 넣지 않고 따로 보인다", () => {
    expect(delayed({ status: "ok", total: 100, delayed: 2, lost: 0, unsupplied: 1300, received: 98, shrunk: true })?.[0]?.value)
      .toBe("지연\u00a02\u00a0/\u00a0100곳 · 원천\u00a0미제공\u00a01,300 · 지금\u00a0받은\u00a0곳\u00a098");
    expect(delayed({ status: "ok", total: 0, delayed: 0, lost: 0, unsupplied: 4 })?.[0]?.value).toBe("받은 곳 없음 · 원천\u00a0미제공\u00a04");
  });

  it("받은 지점이 크게 줄어든 데이터셋만 알린다", () => {
    const at = (shrunk?: boolean | null) => ({ label: "sample", locations: {
      status: "ok" as const, total: 100, delayed: 0, lost: 0, unsupplied: 1300, received: 98, shrunk,
    } });
    expect(shrunkDatasets([at(true), at(false), at(null), at(), { label: "none", locations: null }, { label: "old" }]))
      .toEqual(["sample: 받은 적 있는 1,400곳 가운데 지금 98곳"]);
  });

  it("제때 받지 못한 지점이 있는 데이터셋만 까닭별로 묶는다", () => {
    const groups = [
      { state: "lost" as const, count: 1200, locations: [{ location_id: "a", name: "가", collected_at: null }] },
      { state: "dropped" as const, count: 2, locations: [] },
    ];
    const at = (list?: typeof groups) => ({ ...row, locations: { status: "ok" as const, total: 1, delayed: 0, lost: 0, groups: list } });
    expect(locationChecks([at(groups), at([]), at(), { ...row, locations: null }, row])).toEqual([
      { key: "sample", label: "sample", groups, summary: "끊김\u00a01,200 · 최근 회차에 없음\u00a02" },
    ]);
  });

  it("세지 않는 자료는 비우고, 읽지 못했을 때만 모름이다", () => {
    expect(delayed(null)?.[0]?.value).toBeNull();
    expect(delayed({ status: "unknown", total: null, delayed: null, lost: null })?.[0]?.value).toBe("모름");
    expect(delayed()?.[0]?.value).toBe("모름");
  });

  it("지점 수를 언제 셌는지 보이고, 세지 못한 것을 정상으로 보이지 않는다", () => {
    const empty = { total: null, delayed: null, lost: null };
    const at = (status: "ok" | "counting" | "unknown", counted: string | null) => ({
      items: [{ ...row, locations: null }, { ...row, locations: { ...empty, status } }], locations_counted_at: counted,
    });
    const stamp = "2026-12-26T14:05:12+09:00";
    expect(locationCountText(at("ok", stamp))).toMatch(/^지점 수는 .*14:05.*이후에 센 값입니다\.$/);
    expect(locationCountText(at("counting", null))).toBe("지점 수를 세는 중입니다.");
    expect(locationCountText(at("unknown", null))).toBe("지점 수를 세지 못했습니다.");
    expect(locationCountText(at("unknown", stamp))).toMatch(/^지점 수를 세지 못했습니다\. 마지막으로 센 때는 .*14:05/);
    expect(locationCountText({ items: [row] })).toBeNull();
    // 자료마다 따로 센다. 첫 자료만 보고 모두 센 것처럼 말하지 않는다.
    const mixed = (status: "counting" | "unknown") => ({
      ...at("ok", stamp), items: [...at("ok", stamp).items, { ...row, locations: { ...empty, status } }],
    });
    expect(locationCountText(mixed("unknown"))).toMatch(/이후에 센 값입니다\. "모름"인 자료는 최근에 세지 못했습니다\.$/);
    expect(locationCountText(mixed("counting"))).toMatch(/^지점 수를 세는 중입니다\./);
    expect(countingLocations(mixed("counting"))).toBe(true);
    expect([at("counting", null), at("ok", stamp), at("unknown", null)].map(countingLocations)).toEqual([true, false, false]);
    expect(delayed({ ...empty, status: "counting" })?.[0]?.value).toBe("세는 중");
  });

  it("좁은 폭에서는 상태를 가리지 않게 열을 더하지 않는다", () => {
    expect(datasetView({ ...row, locations: null }, false).dimensions).toEqual([]);
  });
});
