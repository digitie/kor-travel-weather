import { describe, expect, it } from "vitest";

import { datasetView, shrunkDatasets, type WeatherDataset } from "./ops-weather-view";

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
      .toBe("지연\u00a02\u00a0/\u00a0100곳 · 원천\u00a0없음\u00a01,300");
    expect(delayed({ status: "ok", total: 0, delayed: 0, lost: 0, unsupplied: 4 })?.[0]?.value).toBe("받은 곳 없음 · 원천\u00a0없음\u00a04");
  });

  it("받은 지점이 크게 줄어든 데이터셋만 알린다", () => {
    const at = (shrunk?: boolean | null) => ({ label: "sample", locations: {
      status: "ok" as const, total: 100, delayed: 0, lost: 0, unsupplied: 1300, received: 98, shrunk,
    } });
    expect(shrunkDatasets([at(true), at(false), at(null), at(), { label: "none", locations: null }, { label: "old" }]))
      .toEqual(["sample: 1,400곳 가운데 98곳"]);
  });

  it("세지 않는 자료는 비우고, 읽지 못했을 때만 모름이다", () => {
    expect(delayed(null)?.[0]?.value).toBeNull();
    expect(delayed({ status: "unknown", total: null, delayed: null, lost: null })?.[0]?.value).toBe("모름");
    expect(delayed()?.[0]?.value).toBe("모름");
  });

  it("좁은 폭에서는 상태를 가리지 않게 열을 더하지 않는다", () => {
    expect(datasetView({ ...row, locations: null }, false).dimensions).toEqual([]);
  });
});
