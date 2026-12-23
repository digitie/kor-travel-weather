import { pbkdf2Sync, randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { initializePasswordStore } from "@kor-travel/ui/admin-password-rotation";
import { NextRequest } from "next/server";
import { afterEach, expect, it, vi } from "vitest";

import { POST as login } from "../login/route";
import { POST as logout } from "../logout/route";
import { GET, POST } from "./route";

const origin = "https://admin.test";
const actor = "operator-test";

function request(path: string, cookie = "", body?: object) {
  return new NextRequest(origin + "/api/auth/" + path, {
    headers: { cookie, origin, "content-type": "application/json" },
    method: body ? "POST" : "GET",
    body: body && JSON.stringify(body),
  });
}

const cookieOf = (response: Response) => response.headers.get("set-cookie")!.split(";")[0];

afterEach(() => vi.unstubAllEnvs());

it("관리자 세션과 Origin을 검증하고 교체 뒤 초기 해시로 돌아가지 않는다", async () => {
  const directory = mkdtempSync(join(tmpdir(), "rotation-"));
  const path = join(directory, "password.sqlite");
  const current = randomUUID();
  const next = randomUUID();
  const salt = randomBytes(16);
  const digest = pbkdf2Sync(current, salt, 100000, 32, "sha256");
  const hash = ["pbkdf2_sha256", 100000, salt.toString("base64url"), digest.toString("base64url")].join("$");
  vi.stubEnv("WEATHER_UI_USER", actor);
  vi.stubEnv("KOR_TRAVEL_WEATHER_ADMIN_SESSION_ROLES", "admin");
  vi.stubEnv("WEATHER_UI_SESSION_SECRET", randomUUID() + randomUUID());
  vi.stubEnv("WEATHER_UI_PUBLIC_ORIGINS", origin);
  vi.stubEnv("WEATHER_UI_PASSWORD_HASH", hash);
  vi.stubEnv("WEATHER_UI_PASSWORD_DB", undefined);
  vi.stubEnv("WEATHER_API_INTERNAL_URL", undefined);
  const signIn = (password: string) => login(request("login", "", { username: actor, password }));
  try {
    const session = await signIn(current);
    expect(session.status).toBe(200);
    let cookie = cookieOf(session);
    const otherDevice = cookieOf(await signIn(current));
    const read = () => GET(request("password", cookie));
    const off = await read();
    expect(off.status).toBe(200);
    expect(await off.json()).toEqual({ state: "unconfigured" });
    vi.stubEnv("WEATHER_UI_PASSWORD_DB", path);
    expect((await signIn(current)).status).toBe(503);
    initializePasswordStore(path, actor);
    vi.stubEnv("WEATHER_UI_PASSWORD_HASH", undefined);
    vi.stubEnv("WEATHER_UI_PASSWORD", current);
    expect((await signIn(current)).status).toBe(503);
    vi.stubEnv("WEATHER_UI_PASSWORD_HASH", hash.replace("$100000$", "$2000001$"));
    expect((await signIn(current)).status).toBe(503);
    vi.stubEnv("WEATHER_UI_PASSWORD_HASH", hash);
    expect((await GET(request("password"))).status).toBe(401);
    vi.stubEnv("WEATHER_UI_USER", "other");
    expect((await read()).status).toBe(401);
    vi.stubEnv("WEATHER_UI_USER", actor);
    const change = (password = current, version = 0) => request("password", cookie, {
      current_password: password, new_password: next, expected_version: version,
    });
    vi.stubEnv("KOR_TRAVEL_WEATHER_ADMIN_SESSION_ROLES", "operator");
    expect((await POST(change())).status).toBe(403);
    vi.stubEnv("KOR_TRAVEL_WEATHER_ADMIN_SESSION_ROLES", "admin");
    const missing = change();
    missing.headers.delete("origin");
    expect((await POST(missing)).status).toBe(403);
    const cross = change();
    cross.headers.set("origin", "https://other.test");
    expect((await POST(cross)).status).toBe(403);
    expect(await (await read()).json()).toEqual({ version: 0 });
    const changed = await POST(change());
    expect(await changed.json()).toEqual({ version: 1 });
    // 바꾼 기기에는 새 세션을 주고, 먼저 발급한 세션은 모두 끝낸다.
    expect((await read()).status).toBe(401);
    expect((await GET(request("password", otherDevice))).status).toBe(401);
    cookie = cookieOf(changed);
    expect(await (await read()).json()).toEqual({ version: 1 });
    expect((await POST(change())).status).toBe(409);
    expect((await signIn(current)).status).toBe(401);
    vi.stubEnv("WEATHER_UI_PASSWORD_HASH", undefined);
    expect((await signIn(next)).status).toBe(200);
    for (let i = 0; i < 5; i++) {
      expect((await POST(change(randomUUID(), 1))).status).toBe(403);
    }
    expect((await POST(change(randomUUID(), 1))).status).toBe(429);
    await logout(request("logout", cookie, {}));
    expect((await read()).status).toBe(401);
    unlinkSync(path);
    vi.stubEnv("WEATHER_UI_PASSWORD_HASH", hash);
    expect((await signIn(current)).status).toBe(503);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}, 15000);
