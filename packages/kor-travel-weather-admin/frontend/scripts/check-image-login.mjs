// 웹 이미지 안에서 비밀번호 저장소를 만들고 로그인, 비밀번호 변경, 계정 추가까지 되는지 본다. 바깥 네트워크는 필요 없다.
// 사용: docker run --rm -i --network none --entrypoint node <이미지> --input-type=module - < scripts/check-image-login.mjs
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdirSync } from "node:fs";
import { createServer } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";

import { hashAdminPassword } from "@kor-travel/ui/admin-password";
import { initializePasswordStore } from "@kor-travel/ui/admin-password-rotation";

const [first, next, secret, token] = Array.from({ length: 4 }, () => randomBytes(24).toString("base64url"));
const origin = "http://127.0.0.1:14105";
process.umask(0o077);
mkdirSync("/tmp/auth");
initializePasswordStore("/tmp/auth/password.sqlite", "admin");
// Weather API 자리. 세션 폐기와 로그인 실패 제한에 답하고, 받은 계정 이름과 권한을 적어 둔다.
const received = [];
const api = createServer((request, response) => {
  if (request.url === "/v1/admin/me") received.push([request.headers["x-kor-travel-weather-actor"], request.headers["x-kor-travel-weather-roles"]]);
  request.resume();
  response.setHeader("content-type", "application/json");
  response.end(JSON.stringify({ revoked: request.url.endsWith("/revoke"), allowed: true, retry_after: null, cleared: true, data: {} }));
});
api.listen(0, "127.0.0.1");
await once(api, "listening");
const server = spawn(process.execPath, ["server.js"], {
  stdio: ["ignore", "inherit", "inherit"],
  env: {
    ...process.env,
    HOSTNAME: "127.0.0.1",
    PORT: "14105",
    WEATHER_API_INTERNAL_URL: `http://127.0.0.1:${api.address().port}`,
    WEATHER_ADMIN_TOKEN: token,
    WEATHER_UI_PUBLIC_ORIGIN: origin,
    WEATHER_UI_USER: "admin",
    WEATHER_UI_PASSWORD_HASH: await hashAdminPassword(first),
    WEATHER_UI_PASSWORD_DB: "/tmp/auth/password.sqlite",
    WEATHER_UI_SESSION_SECRET: secret,
  },
});

const get = (path, cookie = "") => fetch(origin + path, { redirect: "manual", headers: { cookie } });
const post = (path, body, cookie = "") => fetch(origin + path, {
  method: "POST", headers: { "content-type": "application/json", origin, cookie }, body: JSON.stringify(body),
});
const login = (password, username = "admin") => post("/api/auth/login", { username, password });
const cookieOf = (response) => response.headers.get("set-cookie")?.split(";")[0] ?? "";
const pathOf = (response) => new URL(response.headers.get("location"), origin).pathname;

try {
  for (let left = 60; (await get("/login").catch(() => null))?.status !== 200; left -= 1) {
    assert(left > 0 && server.exitCode === null, "화면 서버가 뜨지 않는다");
    await sleep(500);
  }
  assert.equal(pathOf(await get("/locations")), "/login", "로그인 전에는 로그인 화면으로 보낸다");
  assert.equal((await login(next)).status, 401, "틀린 비밀번호");
  const signedIn = await login(first);
  assert.equal(signedIn.status, 200, "로그인");
  assert.equal((await get("/locations", cookieOf(signedIn))).status, 200, "로그인한 화면");
  const changed = await post("/api/auth/password", { current_password: first, new_password: next, expected_version: 0 }, cookieOf(signedIn));
  assert.equal(changed.status, 200, "비밀번호 변경");
  assert.equal((await login(first)).status, 401, "이전 비밀번호");
  const admin = cookieOf(await login(next));
  assert.equal((await (await get("/api/auth/accounts", admin)).json()).state, "ready", "계정 저장소");
  const created = await post("/api/auth/accounts",
    { action: "create", username: "second", roles: ["operator"], current_password: next }, admin);
  assert.equal(created.status, 200, "계정 추가");
  const { temporary } = await created.json();
  const waiting = await login(temporary, "second");
  assert.equal((await waiting.json()).next, "/password", "임시 비밀번호로 로그인");
  assert.equal((await get("/password", cookieOf(waiting))).status, 200, "비밀번호를 정하는 화면");
  assert.equal(pathOf(await get("/locations", cookieOf(waiting))), "/password", "먼저 비밀번호를 정한다");
  const own = randomBytes(24).toString("base64url");
  const { version } = await (await get("/api/auth/password", cookieOf(waiting))).json();
  const second = await post("/api/auth/password", { current_password: temporary, new_password: own, expected_version: version }, cookieOf(waiting));
  assert.equal(second.status, 200, "두 번째 계정의 비밀번호");
  assert.equal((await get("/api/weather/v1/admin/me", admin)).status, 200, "첫 계정의 관리 API");
  assert.equal((await get("/api/weather/v1/admin/me", cookieOf(second))).status, 200, "두 번째 계정의 관리 API");
  assert.deepEqual(received, [["admin", "admin,operator"], ["second", "operator"]], "API가 받은 계정 이름과 권한");
  console.log("이미지 안 로그인, 비밀번호 변경, 계정 추가 확인");
} finally {
  server.kill();
  api.close();
}
