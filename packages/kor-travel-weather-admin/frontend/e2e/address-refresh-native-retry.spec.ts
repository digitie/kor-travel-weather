import { test } from "@playwright/test";
import { expectAddressRefreshNativeRetry, isAddressRefreshLoopback } from "@kor-travel/ui/address-refresh-browser-test";
import { addressRefresh } from "./fixtures/address-refresh";
import { ADDRESS_REFRESH_PREVIOUS_QUERY, DAGSTER_LOCATION_NAME } from "../lib/dagster-scope";

test.use({ serviceWorkers: "block" });
test.afterEach(async ({ context }) => {
  await context.unrouteAll({ behavior: "wait" });
});
const enabled = process.env.ADDRESS_REFRESH_NATIVE_DELAY_E2E === "1";
test.skip(!enabled || !isAddressRefreshLoopback(addressRefresh.base), "전용 loopback 지연 proxy·native Dagster fixture가 필요합니다.");

test("응답 시간 초과 후 늦은 예약과 재시도가 실제 native 실행 하나를 공유한다", async ({ page, baseURL }) => {
  test.setTimeout(45_000);
  await expectAddressRefreshNativeRetry(page, baseURL, {
    ...addressRefresh,
    previousQuery: ADDRESS_REFRESH_PREVIOUS_QUERY,
    location: DAGSTER_LOCATION_NAME,
  });
});
