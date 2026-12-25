import { expect, it } from "vitest";

import { errorText, failureText } from "./error-text";

it("정해 둔 문구에는 번호만 붙이고 서버의 문구는 보이지 않는다", () => {
  expect(failureText("불러오지 못했습니다.", Object.assign(new Error("원문"), { requestId: "req-1" }))).toBe("불러오지 못했습니다. (요청 번호 req-1)");
  expect(failureText("불러오지 못했습니다.", new Error("원문"))).toBe("불러오지 못했습니다.");
  expect(failureText("불러오지 못했습니다.", null)).toBe("불러오지 못했습니다.");
});

it("서버 오류에는 요청 번호를 붙이고 다른 오류는 문구만 보인다", () => {
  const failed = Object.assign(new Error("찾을 수 없습니다."), { requestId: "req-1" });
  expect(errorText(failed, "실패")).toBe("찾을 수 없습니다. (요청 번호 req-1)");
  expect(errorText(Object.assign(new Error("찾을 수 없습니다."), { requestId: null }), "실패")).toBe("찾을 수 없습니다.");
  expect(errorText(new Error("연결 실패"), "실패")).toBe("연결 실패");
  expect(errorText(new Error(""), "실패")).toBe("실패");
  expect(errorText("이상한 값", "실패")).toBe("실패");
});
