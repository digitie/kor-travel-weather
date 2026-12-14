import { expect, it, vi } from "vitest";

import { errorRecovery } from "./error-recovery";

it("기존 탭의 경로별 새로고침 표시를 존중한다", () => {
  const storage = { getItem: vi.fn(() => "1"), setItem: vi.fn(), removeItem: vi.fn() };
  expect(errorRecovery.claimErrorReloadAttempt("/ops", storage)).toBe(false);
  expect(storage.getItem).toHaveBeenCalledWith("kortravelmap.admin.error-reload:/ops");
  expect(storage.setItem).not.toHaveBeenCalled();
});
