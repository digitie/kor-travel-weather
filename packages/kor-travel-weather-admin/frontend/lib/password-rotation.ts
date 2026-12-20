import { createPasswordRotation } from "@kor-travel/ui/admin-password-rotation";
import { verifyAdminPassword } from "@kor-travel/ui/admin-password";
import { constantTimeEqual } from "@kor-travel/ui/admin-session";
import { adminUsername } from "./session";

// 공용 교체 모듈의 상한이 더 크므로 기존 로그인 상한을 초기 해시에도 적용한다.
function bootstrapHash(value: string | undefined) {
  const iterations = Number(value?.split("$")[1]);
  return iterations <= 2_000_000 ? value : undefined;
}

export function adminPasswordRotation(env: Record<string, string | undefined> = process.env) {
  return createPasswordRotation({
    path: env.WEATHER_UI_PASSWORD_DB,
    actor: adminUsername(env),
    bootstrapHash: bootstrapHash(env.WEATHER_UI_PASSWORD_HASH?.trim()),
  });
}

export async function verifyAdminLogin(
  input: { username: string; password: string },
  env: Record<string, string | undefined> = process.env,
): Promise<"ok" | "invalid" | "misconfigured"> {
  const usernameMatches = constantTimeEqual(input.username.trim(), adminUsername(env));
  if (env.WEATHER_UI_PASSWORD_DB !== undefined) {
    try {
      const valid = await adminPasswordRotation(env).verify(input.password);
      return usernameMatches && valid ? "ok" : "invalid";
    } catch {
      return "misconfigured";
    }
  }
  const configuredPassword = env.WEATHER_UI_PASSWORD;
  const passwordHash = env.WEATHER_UI_PASSWORD_HASH?.trim();
  if (!passwordHash && !configuredPassword) return "misconfigured";
  const passwordMatches = passwordHash
    ? await verifyAdminPassword(input.password, passwordHash)
    : constantTimeEqual(input.password, configuredPassword ?? "");
  return usernameMatches && passwordMatches ? "ok" : "invalid";
}
