import { expect, it } from "vitest";

import { errorText } from "./error-text";

it("서버 오류에는 요청 번호를 붙이고 다른 오류는 문구만 보인다", () => {
  const failed = Object.assign(new Error("찾을 수 없습니다."), { requestId: "req-1" });
  expect(errorText(failed, "실패")).toBe("찾을 수 없습니다. (요청 번호 req-1)");
  expect(errorText(Object.assign(new Error("찾을 수 없습니다."), { requestId: null }), "실패")).toBe("찾을 수 없습니다.");
  expect(errorText(new Error("연결 실패"), "실패")).toBe("연결 실패");
  expect(errorText(new Error(""), "실패")).toBe("실패");
  expect(errorText("이상한 값", "실패")).toBe("실패");
});
