// 격리 재시도 시험 전용으로 로컬 주소에서만 대기한다.
import { createServer } from "node:http";
import { createAddressRefreshDelayHandler } from "@kor-travel/ui/address-refresh-browser-test";

createServer(createAddressRefreshDelayHandler()).listen(24602, "127.0.0.1");
