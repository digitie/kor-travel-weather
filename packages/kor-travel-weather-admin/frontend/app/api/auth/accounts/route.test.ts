import { randomUUID } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashAdminPassword } from "@kor-travel/ui/admin-password";
import { createPasswordRotation, initializePasswordStore } from "@kor-travel/ui/admin-password-rotation";
import { NextRequest } from "next/server";
import { afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";

import { GET as refreshStatus } from "@/app/api/address-refresh/route";
import { GET as relay } from "@/app/api/weather/[...path]/route";
import { handleOps } from "@/lib/ops-server";
import { proxy } from "@/proxy";
import { POST as login } from "../login/route";
import { GET as readPassword, POST as changePassword } from "../password/route";
import { GET, POST } from "./route";

const origin = "https://admin.test";
const first = "first-admin";
const password: string = randomUUID();
let hash: string;
let directory: string;
let path: string;
let sent: { url: string; headers: Headers; body: string }[];
let client = 0;

beforeAll(async () => { hash = await hashAdminPassword(password, 100_000); });
beforeEach(() => {
  // 실패 수는 프로세스에서 하나라 시험마다 다른 주소를 쓴다.
  client += 1;
  directory = mkdtempSync(join(tmpdir(), "accounts-"));
  path = join(directory, "password.sqlite");
  initializePasswordStore(path, first);
  sent = [];
  for (const [name, value] of Object.entries({
    NODE_ENV: "production", WEATHER_UI_USER: first, WEATHER_UI_PASSWORD_HASH: hash, WEATHER_UI_PASSWORD: undefined,
    WEATHER_UI_PASSWORD_DB: path, WEATHER_UI_SESSION_SECRET: randomUUID() + randomUUID(),
    WEATHER_UI_PUBLIC_ORIGIN: origin, WEATHER_UI_TRUSTED_PROXY_HOPS: "1",
    WEATHER_API_INTERNAL_URL: "http://weather-api.test", WEATHER_ADMIN_TOKEN: "test-only-server-token",
  })) vi.stubEnv(name, value);
  vi.stubGlobal("fetch", vi.fn(async (input: URL | string, init: RequestInit = {}) => {
    const url = String(input);
    sent.push({ url, headers: new Headers(init.headers), body: String(init.body ?? "") });
    if (url.includes("/session-revocations/")) return Response.json({ revoked: false });
    if (url.endsWith("/login-rate-limit/success")) return Response.json({ cleared: true });
    if (url.includes("/login-rate-limit/")) return Response.json({ allowed: true, retry_after: null });
    return Response.json({ data: {} });
  }));
});
afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
  rmSync(directory, { recursive: true, force: true });
});

function request(url: string, cookie = "", body?: object, address = `203.0.113.${client}`) {
  return new NextRequest(origin + url, {
    method: body ? "POST" : "GET",
    headers: { cookie, origin, "content-type": "application/json", "x-forwarded-for": address },
    body: body && JSON.stringify(body),
  });
}
const signIn = (username: string, value: string) =>
  login(request("/api/auth/login", "", { username, password: value, next: "/weather" }));
const cookieOf = (response: Response) => response.headers.get("set-cookie")!.split(";")[0]!;
const manage = (cookie: string, body: object, current = password) =>
  POST(request("/api/auth/accounts", cookie, { ...body, current_password: current }));

/** 서버 토큰을 붙이는 세 경로를 불러 백엔드가 받은 이름과 권한을 돌려준다. 셋은 늘 같아야 한다. */
async function call(cookie: string) {
  const results = [];
  for (const open of [
    () => relay(request("/api/weather/v1/admin/me", cookie), { params: Promise.resolve({ path: ["v1", "admin", "me"] }) }),
    () => refreshStatus(request("/api/address-refresh", cookie)),
    () => handleOps(request("/api/ops/overview", cookie), ["overview"]),
  ]) {
    sent = [];
    const response = await open();
    await response.text();
    const headers = sent.find(({ url }) => !url.includes("/session-revocations/"))?.headers;
    results.push([response.status, headers?.get("x-weather-admin-actor") ?? null, headers?.get("x-kor-travel-weather-roles") ?? null]);
  }
  expect(results).toEqual([results[0], results[0], results[0]]);
  return results[0];
}
async function create(admin: string, username: string, roles: string[]) {
  const response = await manage(admin, { action: "create", username, roles });
  expect(response.status).toBe(200);
  return ((await response.json()) as { temporary: string }).temporary;
}
async function activate(username: string, temporary: string) {
  const next = randomUUID();
  const cookie = cookieOf(await signIn(username, temporary));
  const { version } = await (await readPassword(request("/api/auth/password", cookie))).json();
  const changed = await changePassword(request("/api/auth/password", cookie, {
    current_password: temporary, new_password: next, expected_version: version,
  }));
  expect(changed.status).toBe(200);
  return next;
}

it("지금 쓰는 계정이 첫 관리자이고 더한 계정의 이름과 권한이 백엔드로 간다", async () => {
  const admin = cookieOf(await signIn(first, password));
  expect(await call(admin)).toEqual([200, first, "admin,operator"]);
  const list = await (await GET(request("/api/auth/accounts", admin))).json();
  expect(list).toMatchObject({ state: "ready", roles: ["admin", "operator"], accounts: [{ username: first, first: true, self: true }] });

  const temporary = await create(admin, "second", ["operator"]);
  const signed = await signIn("second", temporary);
  expect(await signed.json()).toEqual({ ok: true, next: "/password" });
  const waiting = cookieOf(signed);
  // 임시 비밀번호를 바꾸기 전에는 비밀번호 화면만 열린다.
  expect(await call(waiting)).toEqual([403, null, null]);
  expect((await proxy(request("/weather", waiting))).headers.get("location")).toContain("/password");
  expect((await proxy(request("/password", waiting))).headers.get("location")).toBeNull();
  const denied = await proxy(request("/api/weather/v1/admin/me", waiting));
  expect([denied.status, await denied.text()]).toEqual([403, "임시 비밀번호를 먼저 바꿔야 합니다."]);

  const next = await activate("second", temporary);
  const operator = cookieOf(await signIn("second", next));
  expect(await call(operator)).toEqual([200, "second", "operator"]);
  expect((await GET(request("/api/auth/accounts", operator))).status).toBe(403);
  expect((await manage(operator, { action: "create", username: "third", roles: ["admin"] }, next)).status).toBe(403);
  expect(await call(admin)).toEqual([200, first, "admin,operator"]);
}, 30_000);

it("권한을 바꾸거나 계정을 멈추면 폐기 확인을 다시 하지 않아도 다음 요청부터 적용한다", async () => {
  const admin = cookieOf(await signIn(first, password));
  const next = await activate("second", await create(admin, "second", ["operator"]));
  const other = cookieOf(await signIn("second", next));
  expect(await call(other)).toEqual([200, "second", "operator"]);
  expect((await manage(admin, { action: "set_roles", username: "second", roles: ["admin", "operator"] })).status).toBe(200);
  expect(await call(other)).toEqual([200, "second", "admin,operator"]);
  expect((await manage(admin, { action: "disable", username: "second" }, "wrong-password")).status).toBe(403);
  expect(await call(other)).toEqual([200, "second", "admin,operator"]);
  expect((await manage(admin, { action: "disable", username: "second" })).status).toBe(200);
  expect(await call(other)).toEqual([401, null, null]);
  expect((await proxy(request("/weather", other))).headers.get("location")).toContain("/login");
  expect((await signIn("second", next)).status).toBe(401);
  expect((await manage(admin, { action: "disable", username: first })).status).toBe(409);
}, 30_000);

it("임시 비밀번호는 로그인 기록과 저장소에 남지 않는다", async () => {
  const admin = cookieOf(await signIn(first, password));
  const temporary = await create(admin, "second", ["operator"]);
  await signIn("second", temporary);
  expect(sent.some(({ url }) => url.endsWith("/v1/admin/auth-events"))).toBe(true);
  expect(sent.map(({ body }) => body).join()).not.toContain(temporary);
  expect(readFileSync(path).includes(temporary)).toBe(false);
  const listed = await (await GET(request("/api/auth/accounts", admin))).text();
  expect(listed).not.toContain(temporary);
  expect(listed).not.toContain("pbkdf2");
}, 30_000);

it("이전 버전으로 되돌려도 첫 계정의 비밀번호와 로그인 시각이 그대로다", async () => {
  const before = () => createPasswordRotation({ path, actor: first, bootstrapHash: hash });
  expect(before().changedAt()).toBeNull();
  const admin = cookieOf(await signIn(first, password));
  await create(admin, "second", ["operator"]);
  expect(await before().verify(password)).toBe(true);
  expect(before().changedAt()).toBeNull();
}, 30_000);

it("저장소를 켜지 않아도 첫 계정으로 로그인되고 계정은 더하지 못한다", async () => {
  vi.stubEnv("WEATHER_UI_PASSWORD_DB", undefined);
  const admin = cookieOf(await signIn(first, password));
  expect(await call(admin)).toEqual([200, first, "admin,operator"]);
  expect(await (await GET(request("/api/auth/accounts", admin))).json()).toMatchObject({ state: "unconfigured" });
  expect((await manage(admin, { action: "create", username: "second", roles: ["operator"] })).status).toBe(503);
  vi.stubEnv("WEATHER_UI_PASSWORD_HASH", undefined);
  vi.stubEnv("WEATHER_UI_PASSWORD", password);
  expect((await signIn(first, password)).status).toBe(200);
  expect((await signIn("second", password)).status).toBe(401);
}, 30_000);

it("저장소를 읽지 못하면 권한을 짐작하지 않고 503으로 답한다", async () => {
  const admin = cookieOf(await signIn(first, password));
  vi.stubEnv("WEATHER_UI_PASSWORD_DB", join(directory, "missing.sqlite"));
  expect(await call(admin)).toEqual([503, null, null]);
}, 30_000);

it("실시간 표의 사용자는 계정마다 다르고 이름을 담지 않는다", async () => {
  for (const [name, value] of Object.entries({
    WEATHER_OPS_PUBLIC_API_ORIGIN: "https://weather-api.test", KT_OPS_LIVE_ALLOWED_ORIGINS: origin,
    KT_OPS_LIVE_TICKET_SECRET: randomUUID() + randomUUID(),
  })) vi.stubEnv(name, value);
  const admin = cookieOf(await signIn(first, password));
  const temporary = await create(admin, "second", ["operator"]);
  const ticket = async (cookie: string) => {
    const incoming = request("/api/ops/live/ticket", cookie, {});
    incoming.headers.set("sec-fetch-site", "same-origin");
    const response = await handleOps(incoming, ["live", "ticket"]);
    if (response.status !== 200) return response.status;
    return JSON.parse(Buffer.from((await response.json()).ticket.split(".")[1], "base64url").toString());
  };
  expect(await ticket(cookieOf(await signIn("second", temporary)))).toBe(403);
  const next = await activate("second", temporary);
  const [one, two] = [await ticket(admin), await ticket(cookieOf(await signIn("second", next)))];
  // 다른 계정의 동작이 담긴 이벤트는 관리자만 받는다.
  expect(one.scopes).toEqual(["ops:read", "ops:logs", "ops:audit"]);
  expect(two.scopes).toEqual(["ops:read", "ops:logs"]);
  expect(one.sub).not.toBe(two.sub);
  for (const { sub } of [one, two]) expect(sub).toMatch(/^[0-9a-f]{32}$/);
}, 30_000);
