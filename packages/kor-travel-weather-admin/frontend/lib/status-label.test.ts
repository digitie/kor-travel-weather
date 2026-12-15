import { describe, expect, it } from "vitest";
import { httpStatusTone, normalizeStatusKey, statusLabel, toneFor } from "./status-label";

describe("관리자 상태 배지", () => {
  it("정규화한 실행 상태를 표시하고 취소와 취소 실패를 구분한다", () => {
    expect(normalizeStatusKey(" DRY-RUN ")).toBe("dry_run");
    expect(statusLabel(" DRY-RUN ")).toBe("모의실행");
    expect(toneFor(" DRY-RUN ")).toBe("info");
    expect(toneFor("canceled")).toBe("neutral");
    expect(toneFor("cancel-failed")).toBe("destructive");
  });

  it("미등록 상태와 빈 값은 원문 또는 빈 라벨로 중립 표시한다", () => {
    for (const value of [" Future-State ", "  ", "", null, undefined]) {
      expect(statusLabel(value)).toBe(value ?? "");
      expect(toneFor(value)).toBe("neutral");
    }
  });

  it("관리자 HTTP 배지의 문자열 파싱과 경곗값을 유지한다", () => {
    expect(httpStatusTone(null)).toBe("neutral");
    expect(httpStatusTone("")).toBe("neutral");
    expect(httpStatusTone("bad")).toBe("neutral");
    expect(httpStatusTone(299)).toBe("neutral");
    expect(httpStatusTone("300")).toBe("info");
    expect(httpStatusTone(399)).toBe("info");
    expect(httpStatusTone("400")).toBe("warning");
    expect(httpStatusTone(499)).toBe("warning");
    expect(httpStatusTone("500 error")).toBe("destructive");
    expect(httpStatusTone(599)).toBe("destructive");
    expect(httpStatusTone(600)).toBe("destructive");
  });
});
