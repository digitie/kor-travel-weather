import { PasswordMisconfiguredError, verifyConfiguredPassword } from "@kor-travel/ui/admin-auth";
import { isAdminPasswordHash } from "@kor-travel/ui/admin-password";
import { createPasswordRotation } from "@kor-travel/ui/admin-password-rotation";

/** 설정한 관리자 아이디. */
export function adminUsername(): string {
  return process.env.WEATHER_UI_USER?.trim() || "admin";
}

const configuredHash = () => process.env.WEATHER_UI_PASSWORD_HASH?.trim();

export function adminPasswordRotation() {
  const hash = configuredHash();
  return createPasswordRotation({
    path: process.env.WEATHER_UI_PASSWORD_DB,
    actor: adminUsername(),
    // 저장소의 상한이 로그인보다 크므로 로그인의 상한을 초기 해시에도 적용한다.
    bootstrapHash: hash && isAdminPasswordHash(hash) ? hash : undefined,
  });
}

/**
 * 비밀번호가 맞는지 본다. 저장소를 켰으면 저장소만, 아니면 `WEATHER_UI_PASSWORD_HASH`, 그것도 없으면
 * `WEATHER_UI_PASSWORD`를 쓴다. 앞의 것이 고장 나도 뒤의 것으로 넘어가지 않는다.
 */
export async function verifyAdminLoginPassword(password: string): Promise<boolean> {
  if (process.env.WEATHER_UI_PASSWORD_DB !== undefined) return adminPasswordRotation().verify(password);
  const hash = configuredHash();
  if (hash && !isAdminPasswordHash(hash)) throw new PasswordMisconfiguredError();
  return verifyConfiguredPassword(password, hash || process.env.WEATHER_UI_PASSWORD || "");
}
