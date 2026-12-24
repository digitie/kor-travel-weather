import { createAdminAccounts } from "@kor-travel/ui/admin-accounts";
import { PasswordMisconfiguredError, verifyConfiguredPassword } from "@kor-travel/ui/admin-auth";
import { isAdminPasswordHash } from "@kor-travel/ui/admin-password";

/** 설정한 첫 관리자 아이디. */
export function adminUsername(): string {
  return process.env.WEATHER_UI_USER?.trim() || "admin";
}

const configuredHash = () => process.env.WEATHER_UI_PASSWORD_HASH?.trim();

/**
 * 관리자 계정. 비밀번호 저장소(`WEATHER_UI_PASSWORD_DB`)에 여럿 두고, 저장소가 없으면 설정한 계정 하나로 동작한다.
 * 파일은 부를 때마다 열고 닫으므로 요청마다 만들어도 된다.
 */
export function adminAccounts() {
  const hash = configuredHash();
  return createAdminAccounts({
    path: process.env.WEATHER_UI_PASSWORD_DB,
    username: adminUsername(),
    // 저장소의 상한이 로그인보다 크므로 로그인의 상한을 초기 해시에도 적용한다.
    bootstrapHash: hash && isAdminPasswordHash(hash) ? hash : undefined,
  });
}

/**
 * 비밀번호가 맞는지 본다. `username`은 있는 계정의 이름이고 없는 계정이면 null이다. 저장소를 켰으면 저장소만, 아니면
 * `WEATHER_UI_PASSWORD_HASH`, 그것도 없으면 `WEATHER_UI_PASSWORD`를 쓴다. 앞의 것이 고장 나도 뒤의 것으로 넘어가지 않는다.
 */
export async function verifyAdminLoginPassword(password: string, username: string | null = adminUsername()): Promise<boolean> {
  if (process.env.WEATHER_UI_PASSWORD_DB !== undefined) return adminAccounts().login.verifyPassword(password, username);
  const hash = configuredHash();
  if (hash && !isAdminPasswordHash(hash)) throw new PasswordMisconfiguredError();
  return (await verifyConfiguredPassword(password, hash || process.env.WEATHER_UI_PASSWORD || "")) && username !== null;
}
