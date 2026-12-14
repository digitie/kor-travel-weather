import { afterEach, expect, it, vi } from "vitest";

import { getOpsTicket, subscribeOpsSession } from "./ops-client";

afterEach(() => vi.unstubAllGlobals());

it.each([401, 403, 503])("실시간 티켓 응답 %i에서 권한 거부만 보호 화면을 잠근다", async (status) => {
  vi.stubGlobal("fetch", async () => new Response(null, { status }));
  const invalidate = vi.fn();
  const unsubscribe = subscribeOpsSession(invalidate);
  try {
    await expect(getOpsTicket()).rejects.toThrow("실시간 사용 권한");
    expect(invalidate).toHaveBeenCalledTimes(status === 503 ? 0 : 1);
  } finally {
    unsubscribe();
  }
});
