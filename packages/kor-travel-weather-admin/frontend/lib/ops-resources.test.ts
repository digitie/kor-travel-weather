import { afterEach, expect, it, vi } from "vitest";

import { readOps, subscribeOpsSession } from "./ops-client";
import { activeWeatherMenuId, weatherOpsGroups } from "./ops-menu";

afterEach(() => vi.unstubAllGlobals());

it("자원 권한이 있는 경우에만 자원 경로를 선택할 수 있다", () => {
  const path = "/admin/ops/resources";
  expect(weatherOpsGroups(["logs"]).flatMap(group => group.items).some(item => item.href === path)).toBe(false);
  expect(activeWeatherMenuId(weatherOpsGroups(["resources"]), path)).toBe("ops-resources");
});

it.each([401, 403, 503])("자원 읽기 %i에서 권한 거부만 세션을 무효화한다", async status => {
  vi.stubGlobal("window", new EventTarget());
  const fetchMock = vi.fn().mockResolvedValue(new Response(null, { status }));
  vi.stubGlobal("fetch", fetchMock);
  const invalidate = vi.fn();
  const unsubscribe = subscribeOpsSession(invalidate);
  const { signal } = new AbortController();
  try {
    await expect(readOps("resources", signal)).rejects.toMatchObject({ status });
    expect(fetchMock).toHaveBeenCalledWith("/api/ops/resources", { signal, cache: "no-store" });
    expect(invalidate).toHaveBeenCalledTimes(status === 503 ? 0 : 1);
  } finally {
    unsubscribe();
  }
});
