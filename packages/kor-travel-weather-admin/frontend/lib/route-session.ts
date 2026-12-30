import { isStateChangingMethod } from "@kor-travel/ui/admin-request";

import { isAllowedOrigin } from "@/lib/origin";
import { adminAccounts, adminUsername } from "@/lib/password-rotation";
import { adminSession } from "@/lib/session";

/** 통과하지 못한 이유와 HTTP 상태, 화면에 보일 문장. 코드는 공용 인증 처리기와 같다. */
const DENIED = {
  AUTH_REQUIRED: [401, "관리자 UI 인증이 필요합니다."],
  INVALID_ORIGIN: [403, "교차 사이트 요청이 차단되었습니다."],
  PASSWORD_CHANGE_REQUIRED: [403, "임시 비밀번호를 먼저 바꿔야 합니다."],
  FORBIDDEN: [403, "이 계정에는 권한이 없습니다."],
  AUTH_UNAVAILABLE: [503, "인증 상태를 확인할 수 없습니다. 잠시 후 다시 시도해 주세요."],
} as const;
export type DeniedCode = keyof typeof DENIED;

export type SessionAdmin = { ok: true; actor: string; roles: readonly string[] };
export type SessionDenied = { ok: false; code: DeniedCode; status: 401 | 403 | 503 };

const deny = (code: DeniedCode): SessionDenied => ({ ok: false, code, status: DENIED[code][0] });

export function deniedDetail(code: unknown): string | undefined {
  return typeof code === "string" && Object.hasOwn(DENIED, code) ? DENIED[code as DeniedCode][1] : undefined;
}

/** 로그인한 계정의 이름과 권한. 세션의 폐기는 캐시를 쓰더라도 권한과 사용 중지는 부를 때마다 저장소에서 읽는다. */
export async function requestAdmin(request: Request, fresh = false): Promise<SessionAdmin | SessionDenied> {
  const session = adminSession();
  const cookie = session.readCookie(request);
  if (!cookie) return deny("AUTH_REQUIRED");
  const verified = await (fresh ? session.verify(cookie, request, { fresh }) : session.verifyRequest(request));
  if (verified.status === "password_change") return deny("PASSWORD_CHANGE_REQUIRED");
  if (verified.status === "invalid") return deny("AUTH_REQUIRED");
  if (verified.status !== "valid") return deny("AUTH_UNAVAILABLE");
  try {
    const account = adminAccounts().current(verified.subject);
    if (!account) return deny("AUTH_REQUIRED");
    // 운영자와 관리자 둘뿐이다. 하나라도 있으면 조회하고 수집을 실행할 수 있다.
    return account.roles.length ? { ok: true, actor: account.username, roles: account.roles } : deny("FORBIDDEN");
  } catch {
    return deny("AUTH_UNAVAILABLE");
  }
}

/**
 * 서버 토큰을 붙여 API로 중계하는 route가 스스로 하는 세션 확인.
 *
 * `proxy.ts`와 같은 판정을 route에서 한 번 더 한다. proxy의 matcher·실행 조건이 바뀌어도 토큰이 붙은 중계가 세션
 * 없이 열리지 않게 하려는 것이다. GET/HEAD는 active 판정 캐시를 쓰므로 요청마다 저장소를 다시 부르지 않는다.
 * 개발 모드는 proxy와 같이 막지 않는다. 로그인하지 않았으면 첫 계정으로 본다.
 */
export async function routeAdmin(request: Request): Promise<SessionAdmin | SessionDenied> {
  if (process.env.NODE_ENV !== "production") {
    const admin = await requestAdmin(request);
    return admin.ok ? admin : { ok: true, actor: adminUsername(), roles: ["admin", "operator"] };
  }
  return authenticatedAdmin(request);
}

/** 외부 키 관리와 인증된 기상 조회에는 개발 모드의 첫 계정 대입도 쓰지 않는다. */
export async function authenticatedAdmin(request: Request): Promise<SessionAdmin | SessionDenied> {
  const write = isStateChangingMethod(request.method);
  if (write && !isAllowedOrigin(request)) return deny("INVALID_ORIGIN");
  return requestAdmin(request, write);
}

/**
 * 백엔드로 보낼 계정 이름과 권한. 백엔드는 admin token과 함께 온 것만 믿는다. 브라우저가 보낸 같은 이름의 header는
 * 넘기지 않는다. 이름은 새 header와 옛 header에 같은 값으로 보낸다(`adminTokenHeaders`와 같은 까닭).
 */
export function adminHeaders(admin: SessionAdmin): Record<string, string> {
  return {
    "x-kor-travel-weather-actor": admin.actor,
    "x-weather-admin-actor": admin.actor,
    "x-kor-travel-weather-roles": admin.roles.join(","),
  };
}

/** 통과하지 못한 요청의 응답. */
export function deniedResponse({ code, status }: SessionDenied): Response {
  return Response.json({ detail: DENIED[code][1] }, {
    status,
    headers: { "cache-control": "no-store, private", ...(status === 503 ? { "retry-after": "5" } : {}) },
  });
}
