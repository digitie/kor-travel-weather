/**
 * Weather 관리 UI 세션의 서버 쪽 연결 파일. 판정은 common `@kor-travel/ui/admin-session`이 하고 여기에는 Weather
 * 설정만 둔다. `proxy.ts`·route·운영 BFF가 모두 이 세션 하나를 쓴다. 쿠키 형식·audience·version·비밀은 공용으로
 * 옮기기 전과 같아 그때 발급한 쿠키도 그대로 통한다.
 *
 * - 비밀: `WEATHER_UI_SESSION_SECRET`. production이나 비밀번호 저장소를 쓸 때는 32자 이상의 무작위 값이어야 한다.
 *   개발은 비어 있으면 `${user}:${password}`를 쓴다.
 * - 폐기: production은 Weather API(`/v1/admin/session-revocations/*`)가 정본이고 그 앞에 active 판정 읽기 캐시
 *   (`WEATHER_UI_SESSION_CHECK_CACHE_SECONDS`)를 둔다. GET/HEAD만 캐시를 쓴다. 개발은 프로세스 메모리다.
 * - 계정은 비밀번호 저장소에 여럿 둔다. 비밀번호를 바꾸거나 계정을 멈추면 그보다 먼저 발급한 세션이 끝나고(`validFrom`),
 *   임시 비밀번호를 바꾸지 않은 계정은 비밀번호 화면만 연다. 저장소가 SQLite라 Node에서만 돈다.
 */
import {
  createAdminSession,
  createCachedRevocationStore,
  createHttpRevocationStore,
  createMemoryRevocationStore,
  type SessionRevocationStore,
} from "@kor-travel/ui/admin-session";

import { adminTokenHeaders } from "./admin-token-headers";
import { adminAccounts, adminUsername } from "./password-rotation";

export const SESSION_AUDIENCE = "kor-travel-weather-admin-ui";
export const SESSION_COOKIE = "ktw_admin_session";
/** 내부 API 읽기·쓰기 예산. 자동 재시도는 두지 않는다. */
export const DURABLE_AUTH_TIMEOUT_MS = 5000;
const CACHE_DEFAULT_SECONDS = 10;
const CACHE_MAX_SECONDS = 60;

const production = () => process.env.NODE_ENV === "production";

/** Weather API 연결. 토큰이 없으면 주소도 없는 것으로 보아 네트워크 전에 실패한다. */
export const internalApi = {
  baseUrl: () => (process.env.WEATHER_ADMIN_TOKEN?.trim() ? process.env.WEATHER_API_INTERNAL_URL?.trim() || undefined : undefined),
  headers: () => adminTokenHeaders(process.env.WEATHER_ADMIN_TOKEN?.trim() ?? ""),
};

/** active 판정 재사용 시간(ms). 비어 있으면 10초, 0이면 끈다. 숫자가 아니거나 음수여도 끈다. */
export function sessionCheckCacheTtlMs(): number {
  const raw = process.env.WEATHER_UI_SESSION_CHECK_CACHE_SECONDS?.trim();
  if (!raw) return CACHE_DEFAULT_SECONDS * 1000;
  const seconds = Number(raw);
  if (!Number.isFinite(seconds) || seconds <= 0) return 0;
  return Math.round(Math.min(seconds, CACHE_MAX_SECONDS) * 1000);
}

const memoryRevocations = createMemoryRevocationStore({ key: SESSION_AUDIENCE });

/** 세션 폐기 저장소. production은 Weather API와 읽기 캐시, 개발은 프로세스 메모리다. */
export function sessionRevocations(): SessionRevocationStore {
  if (!production()) return memoryRevocations;
  // 캐시의 내용은 `key`로 프로세스에서 하나다. 매번 만들어도 판정을 나눠 쓴다.
  return createCachedRevocationStore(
    createHttpRevocationStore({
      ...internalApi,
      checkPath: "/v1/admin/session-revocations/check",
      revokePath: "/v1/admin/session-revocations/revoke",
      timeoutMs: DURABLE_AUTH_TIMEOUT_MS,
    }),
    { ttlMs: sessionCheckCacheTtlMs(), key: SESSION_AUDIENCE },
  );
}

/** 세션 서명 비밀. 강한 값이 필요한 환경에서 비어 있으면 undefined이고 판정은 `misconfigured`다. */
export function sessionSecret(): string | undefined {
  const configured = process.env.WEATHER_UI_SESSION_SECRET?.trim();
  return configured || (strongSecretRequired() ? undefined : `${adminUsername()}:${process.env.WEATHER_UI_PASSWORD ?? ""}`);
}

const strongSecretRequired = () => production() || process.env.WEATHER_UI_PASSWORD_DB !== undefined;

/** 설정을 요청마다 읽는다. */
export function adminSession() {
  return createAdminSession({
    audience: SESSION_AUDIENCE,
    cookieName: SESSION_COOKIE,
    secret: sessionSecret(),
    allowWeakSecret: !strongSecretRequired(),
    revocations: sessionRevocations(),
    validFrom: (username) => adminAccounts().session.validFrom(username),
    passwordChangeRequired: (username) => adminAccounts().session.passwordChangeRequired(username),
    https: { trustForwardedHeaders: true, forceSecure: production() },
  });
}
