import { verifyAdminLogin } from "@/lib/password-rotation";
import { describe, expect, it } from "vitest";

import {
  createSessionValue,
  hashAdminPasswordForEnv,
  revokeSessionValue,
  verifySessionValue,
} from "./session";

const SECRET = "0123456789abcdef0123456789abcdef";
const NOW = 1_800_000_000_000;

describe("admin session contract", () => {
  it("uses the Geo-compatible audience/version and binds a cookie to its user agent", async () => {
    const browser = new Headers({ "user-agent": "weather-admin-test" });
    const otherBrowser = new Headers({ "user-agent": "other-browser" });
    const cookie = await createSessionValue("admin", SECRET, browser, NOW);

    await expect(
      verifySessionValue(cookie, SECRET, browser, "admin", NOW),
    ).resolves.toBe("admin");
    await expect(
      verifySessionValue(cookie, SECRET, otherBrowser, "admin", NOW),
    ).resolves.toBeNull();
    await expect(
      verifySessionValue(cookie, SECRET, browser, "rotated-user", NOW),
    ).resolves.toBeNull();
  });

  it("revokes only the issued session and rejects it before natural expiry", async () => {
    const browser = new Headers({ "user-agent": "weather-admin-test" });
    const cookie = await createSessionValue("admin", SECRET, browser, NOW);

    revokeSessionValue(cookie);

    await expect(
      verifySessionValue(cookie, SECRET, browser, "admin", NOW),
    ).resolves.toBeNull();
  });

  it("accepts a PBKDF2 hash while retaining the explicit compatibility password", async () => {
    const hash = await hashAdminPasswordForEnv(
      "geo-compatible-password",
      new Uint8Array(16).fill(7),
      100_000,
    );
    const hashedEnv = {
      WEATHER_UI_USER: "admin",
      WEATHER_UI_PASSWORD_HASH: hash,
    };

    await expect(
      verifyAdminLogin(
        { username: "admin", password: "geo-compatible-password" },
        hashedEnv,
      ),
    ).resolves.toBe("ok");
    await expect(
      verifyAdminLogin({ username: "admin", password: "wrong" }, hashedEnv),
    ).resolves.toBe("invalid");
  });

  it("해시가 없을 때만 평문 호환 설정을 사용하고 사용자명도 확인한다", async () => {
    const input = { username: "예보담당", password: "시험 입력" };
    const env = { WEATHER_UI_USER: input.username, WEATHER_UI_PASSWORD: input.password };
    await expect(verifyAdminLogin(input, {})).resolves.toBe("misconfigured");
    await expect(verifyAdminLogin(input, env)).resolves.toBe("ok");
    const hash = await hashAdminPasswordForEnv("다른 입력", new Uint8Array(16), 100_000);
    const hashed = { ...env, WEATHER_UI_PASSWORD_HASH: hash };
    await expect(verifyAdminLogin(input, hashed)).resolves.toBe("invalid");
    await expect(verifyAdminLogin({ username: "다른 사용자", password: "다른 입력" }, hashed)).resolves.toBe("invalid");
    await expect(verifyAdminLogin({ ...input, password: "다른 입력" }, hashed)).resolves.toBe("ok");
  });

  it("해시 형식 또는 비용 범위가 잘못되어도 평문으로 재시도하지 않는다", async () => {
    const input = { username: "admin", password: "시험 입력" };
    const hash = await hashAdminPasswordForEnv(input.password, new Uint8Array(16), 100_000);
    for (const cost of ["1e5", "0100000", "99999", "2000001"]) {
      await expect(verifyAdminLogin(input, {
        WEATHER_UI_PASSWORD: input.password,
        WEATHER_UI_PASSWORD_HASH: hash.replace("$100000$", `$${cost}$`),
      })).resolves.toBe("invalid");
    }
  });
});
