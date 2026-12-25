import { describe, expect, it } from "vitest";

import { datasetView, type WeatherDataset } from "./ops-weather-view";

const row: WeatherDataset = {
  dataset_key: "sample", label: "sample", state: "fresh", consecutive_failures: 0, allowed_actions: [],
  flags: { partial: false, skipped: false }, policy: { expected_interval_ms: 3_600_000, sla_ms: 7_200_000 },
  actual: { last_success_at: null, last_update_at: null, last_attempt_at: null, latest_status: null },
};
const delayed = (locations?: WeatherDataset["locations"]) => datasetView({ ...row, locations }, true).dimensions;

describe("데이터셋의 지연 지점", () => {
  it("전체 가운데 몇 곳이 늦었는지 보인다", () => {
    expect(delayed({ total: 1200, delayed: 3 })).toEqual([
      { key: "delayed_locations", label: "지연 지점", value: "3\u00a0/\u00a01,200곳" },
    ]);
    expect(delayed({ total: 1200, delayed: 0 })?.[0]?.value).toBe("0\u00a0/\u00a01,200곳");
  });

  it("셀 수 없으면 0곳이 아니라 모름이다", () => {
    expect(delayed(null)?.[0]?.value).toBe("모름");
    expect(delayed()?.[0]?.value).toBe("모름");
  });

  it("좁은 폭에서는 상태를 가리지 않게 열을 더하지 않는다", () => {
    expect(datasetView({ ...row, locations: { total: 1200, delayed: 3 } }, false).dimensions).toEqual([]);
  });
});
