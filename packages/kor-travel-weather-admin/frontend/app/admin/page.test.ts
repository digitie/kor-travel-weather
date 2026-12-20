import { beforeEach, describe, expect, it, vi } from "vitest";

const redirect = vi.hoisted(() => vi.fn());
vi.mock("next/navigation", () => ({ redirect }));

import AdminIndexPage from "./page";
import { sanitizeLocalPath } from "@/lib/navigation";

describe("/admin", () => {
  beforeEach(() => redirect.mockClear());

  it("로그인 뒤 next=/admin으로 돌아와도 관리 홈 /로 보낸다", () => {
    AdminIndexPage();
    expect(redirect).toHaveBeenCalledExactlyOnceWith("/");
  });

  it("로그인 복귀 경로는 /admin을 그대로 두고, 외부 주소는 /로 막는다", () => {
    // /admin 자체는 정상 로컬 경로다(이 route가 홈으로 보낸다). 외부·프로토콜 상대 주소는 계속 차단한다.
    expect(sanitizeLocalPath("/admin")).toBe("/admin");
    expect(sanitizeLocalPath("/admin/ops/dagster")).toBe("/admin/ops/dagster");
    expect(sanitizeLocalPath(undefined)).toBe("/");
    expect(sanitizeLocalPath("//evil.example/admin")).toBe("/");
    expect(sanitizeLocalPath("https://evil.example/admin")).toBe("/");
  });
});
