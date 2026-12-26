// 로컬 production build와 메모리 fixture API만 사용한다. 운영 접속·DB는 없다.
import { createServer } from "node:http";
import { randomBytes } from "node:crypto";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { cpSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashAdminPassword } from "@kor-travel/ui/admin-password";
import { initializePasswordStore } from "@kor-travel/ui/admin-password-rotation";
import { waitForFixtureServer } from "./wait-for-fixture-server.mjs";

const tileFixture = process.argv.includes("--tile-fixture");
const children = new Set();
// 실제 logout replay 검증을 위해 이 fixture 프로세스 안에서만 revocation을 기억한다.
const revokedSessions = new Set();
const backend = createServer(async (request, response) => {
  const path = new URL(request.url, "http://localhost").pathname;
  if (path.startsWith("/v1/admin/session-revocations/")) {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const { session } = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    if (path.endsWith("/revoke")) revokedSessions.add(session);
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ revoked: revokedSessions.has(session) }));
    return;
  }
  const reply =
    path.endsWith("/success")
          ? { cleared: true }
          : path.includes("login-rate-limit")
            ? { allowed: true, retry_after: null }
            : path === "/health"
              ? { status: "ok" }
              : { data: [], meta: {} };
  response.writeHead(200, { "content-type": "application/json" });
  response.end(JSON.stringify(reply));
});
backend.listen(0, "127.0.0.1");
await once(backend, "listening");
const portProbe = createServer();
portProbe.listen(0, "127.0.0.1");
await once(portProbe, "listening");
const webPort = portProbe.address().port;
await new Promise((resolve) => portProbe.close(resolve));
const baseURL = `http://127.0.0.1:${webPort}`;
const env = {
  ...process.env,
  NEXT_TELEMETRY_DISABLED: "1",
  WEATHER_API_INTERNAL_URL: `http://127.0.0.1:${backend.address().port}`,
  WEATHER_UI_USER: "admin",
  WEATHER_UI_PASSWORD: randomBytes(24).toString("hex"),
  WEATHER_UI_SESSION_SECRET: randomBytes(32).toString("hex"),
  WEATHER_ADMIN_TOKEN: randomBytes(32).toString("hex"),
  WEATHER_UI_TRUST_PROXY: "true",
  WEATHER_UI_PUBLIC_ORIGIN: baseURL,
  WEATHER_OPS_PUBLIC_API_ORIGIN: "http://127.0.0.1:29710",
  KT_OPS_LIVE_ALLOWED_ORIGINS: baseURL,
  KT_OPS_LIVE_TICKET_SECRET: randomBytes(32).toString("hex"),
  E2E_BASE_URL: baseURL,
  E2E_TRUST_PROXY: "1",
};
env.E2E_UI_PASSWORD = env.WEATHER_UI_PASSWORD;
// 운영과 같이 계정을 여럿 두는 비밀번호 저장소를 쓴다. 띄울 때마다 새로 만든다.
const accounts = mkdtempSync(join(tmpdir(), "weather-accounts-"));
env.WEATHER_UI_PASSWORD_DB = join(accounts, "password.sqlite");
env.WEATHER_UI_PASSWORD_HASH = await hashAdminPassword(env.WEATHER_UI_PASSWORD);
initializePasswordStore(env.WEATHER_UI_PASSWORD_DB, env.WEATHER_UI_USER);
if (tileFixture) { env.NEXT_PUBLIC_VWORLD_API_KEY = "layout-tile-fixture-only"; env.E2E_TILE_FIXTURE = "1"; }
function start(args, options = {}) {
  const child = spawn(process.execPath, args, {
    env,
    stdio: ["ignore", "inherit", "inherit"],
    ...options,
  });
  children.add(child);
  child.on("exit", () => children.delete(child));
  return child;
}
// 저장소 밖에서 띄운다. 안에서 띄우면 빠진 모듈을 위쪽 node_modules에서 찾아 시험이 통과한다.
const standalone = mkdtempSync(join(tmpdir(), "weather-web-"));
process.on("exit", () => { for (const path of [standalone, accounts]) rmSync(path, { recursive: true, force: true }); });
function cleanup() {
  for (const child of children) child.kill("SIGTERM");
  backend.closeAllConnections();
  backend.close();
}
process.on("SIGINT", cleanup);
process.on("SIGTERM", cleanup);
try {
  if (tileFixture) {
    const copy = start(["node_modules/@kor-travel/ui/copy-maplibre-worker.mjs"]);
    if ((await once(copy, "exit"))[0] !== 0) throw new Error("지도 worker 복사 실패");
    const build = start(["node_modules/next/dist/bin/next", "build"]);
    if ((await once(build, "exit"))[0] !== 0) throw new Error("공개 fixture 지도 빌드 실패");
  }
  // 배포 이미지와 같은 파일로 띄운다(deploy/Dockerfile.web의 runner 단계와 같은 배치).
  cpSync(".next/standalone", standalone, { recursive: true, verbatimSymlinks: true });
  cpSync("public", join(standalone, "public"), { recursive: true });
  cpSync(".next/static", join(standalone, ".next/static"), { recursive: true });
  const web = start(["server.js"], {
    cwd: standalone,
    env: { ...env, HOSTNAME: "127.0.0.1", PORT: String(webPort) },
  });
  await waitForFixtureServer({ child: web, url: baseURL + "/login" });
  const runner = start([
    "node_modules/@playwright/test/cli.js",
    "test",
    ...(tileFixture ? ["map-tile-recovery.spec.ts", "weather-sheet.spec.ts"] : process.argv.length > 2 ? process.argv.slice(2) : ["accounts.spec.ts", "admin-shell.spec.ts", "admin-shell-ui.spec.ts", "common-unification.spec.ts", "shared-map-ui.spec.ts", "compact-map-ui.spec.ts", "map-workspace-ui.spec.ts", "map-call-budget.spec.ts", "weather-sheet.spec.ts", "ops-console.spec.ts", "ops-collections.spec.ts"]),
    "--workers=1",
  ]);
  const [code] = await once(runner, "exit");
  process.exitCode = code ?? 1;
} finally {
  cleanup();
}
