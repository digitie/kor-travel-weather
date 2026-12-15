import { test } from "@playwright/test";
import { registerAddressRefreshTests, isAddressRefreshLoopback } from "@kor-travel/ui/address-refresh-browser-test";
import { addressRefresh } from "./fixtures/address-refresh";

const enabled = process.env.ADDRESS_REFRESH_UI_E2E === "1";
test.skip(!enabled || !isAddressRefreshLoopback(addressRefresh.base), "전용 로컬 fixture API·Dagster·UI에서만 명시적으로 실행합니다.");

registerAddressRefreshTests(addressRefresh, (title, run) => test(title, run));
