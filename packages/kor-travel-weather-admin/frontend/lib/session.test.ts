import { createHmac, randomBytes } from "node:crypto";
import { verifyAdminLoginPassword } from "@/lib/password-rotation";
import { hashAdminPassword } from "@kor-travel/ui/admin-password";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { adminSession } from "./session";

const SECRET = "0123456789abcdef0123456789abcdef";
const browser = new Headers({ "user-agent": "weather-admin-test" });
const status = async (cookie: string, source = browser) => (await adminSession().verify(cookie, source)).status;

beforeEach(() => {
  for (const name of ["WEATHER_UI_PASSWORD", "WEATHER_UI_PASSWORD_HASH", "WEATHER_UI_PASSWORD_DB"]) vi.stubEnv(name, undefined);
  vi.stubEnv("WEATHER_UI_USER", "admin");
  vi.stubEnv("WEATHER_UI_SESSION_SECRET", SECRET);
});
afterEach(() => { vi.useRealTimers(); vi.unstubAllEnvs(); });

/** 공용 처리기로 옮기기 전의 쿠키를 공용 코드 없이 만든다. */
function legacyCookie(changes: Record<string, unknown> = {}) {
  const sign = (text: string) => createHmac("sha256", SECRET).update(text).digest("base64url");
  const now = Math.floor(Date.now() / 1000);
  const payload = Buffer.from(JSON.stringify({
    aud: "kor-travel-weather-admin-ui", exp: now + 8 * 3600, fp: sign("fingerprint:weather-admin-test"),
    iat: now, sid: randomBytes(32).toString("base64url"), sub: "admin", v: 1, ...changes,
  })).toString("base64url");
  return `${payload}.${sign(payload)}`;
}

describe("관리 세션", () => {
  it("옮기기 전에 발급한 쿠키가 그대로 통하고, audience나 version이 다르면 거절한다", async () => {
    expect(await status(legacyCookie())).toBe("valid");
    expect(await status(legacyCookie({ aud: "other-admin" }))).toBe("invalid");
    expect(await status(legacyCookie({ v: 2 }))).toBe("invalid");
  });

  it("브라우저와 설정한 계정에 묶이고 8시간 뒤 끝난다", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const cookie = await adminSession().issue("admin", browser);
    expect(await status(cookie)).toBe("valid");
    expect(await status(cookie, new Headers({ "user-agent": "other-browser" }))).toBe("invalid");
    // 없는 계정의 세션은 끝난다.
    vi.stubEnv("WEATHER_UI_USER", "rotated-user");
    expect(await status(cookie)).toBe("invalid");
    vi.stubEnv("WEATHER_UI_USER", "admin");
    vi.setSystemTime(Date.now() + 8 * 3600_000);
    expect(await status(cookie)).toBe("invalid");
  });

  it("폐기한 세션만 끝낸다", async () => {
    const [cookie, other] = [await adminSession().issue("admin", browser), await adminSession().issue("admin", browser)];
    expect(await adminSession().revoke(cookie, browser)).toBe("revoked");
    expect(await status(cookie)).toBe("invalid");
    expect(await status(other)).toBe("valid");
  });

  it("production과 비밀번호 저장소는 강한 비밀이 없으면 설정 오류다", async () => {
    for (const secret of ["", "short", "change-this-session-secret"]) {
      vi.stubEnv("WEATHER_UI_SESSION_SECRET", secret);
      vi.stubEnv("NODE_ENV", "development");
      expect(await status("x")).toBe("invalid");
      vi.stubEnv("WEATHER_UI_PASSWORD_DB", "/unused");
      expect(await status("x")).toBe("misconfigured");
      vi.stubEnv("WEATHER_UI_PASSWORD_DB", undefined);
      vi.stubEnv("NODE_ENV", "production");
      expect(await status("x")).toBe("misconfigured");
    }
  });
});

describe("로그인 비밀번호", () => {
  const hashed = (password: string) => hashAdminPassword(password, 100_000);

  it("해시가 없을 때만 원문 설정을 쓴다", async () => {
    await expect(verifyAdminLoginPassword("시험 입력")).rejects.toThrow("비밀번호 설정");
    vi.stubEnv("WEATHER_UI_PASSWORD", "시험 입력");
    await expect(verifyAdminLoginPassword("시험 입력")).resolves.toBe(true);
    await expect(verifyAdminLoginPassword("시험 입력", null)).resolves.toBe(false);
    await expect(verifyAdminLoginPassword("다른 입력")).resolves.toBe(false);
    vi.stubEnv("WEATHER_UI_PASSWORD_HASH", await hashed("다른 입력"));
    await expect(verifyAdminLoginPassword("시험 입력")).resolves.toBe(false);
    await expect(verifyAdminLoginPassword("다른 입력")).resolves.toBe(true);
  });

  it("해시의 형식이나 비용이 잘못되면 원문으로 넘어가지 않고 설정 오류다", async () => {
    const hash = await hashed("시험 입력");
    vi.stubEnv("WEATHER_UI_PASSWORD", "시험 입력");
    for (const value of ["시험 입력", ...["1e5", "0100000", "99999", "2000001"].map((cost) => hash.replace("$100000$", `$${cost}$`))]) {
      vi.stubEnv("WEATHER_UI_PASSWORD_HASH", value);
      await expect(verifyAdminLoginPassword("시험 입력")).rejects.toThrow("비밀번호 설정");
    }
  });
});
