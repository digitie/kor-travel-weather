import { isStateChangingMethod } from "@kor-travel/ui/admin-request";

import { isAllowedOrigin } from "@/lib/origin";
import { adminSession } from "@/lib/session";

/** 200이면 통과다. 401: 세션 없음·만료·폐기, 403: 다른 출처의 변경 요청, 503: 설정·세션 저장소 문제. */
export type RouteSessionStatus = 200 | 401 | 403 | 503;

/**
 * 서버 토큰을 붙여 API로 중계하는 route가 스스로 하는 세션 확인.
 *
 * `proxy.ts`와 같은 판정을 route에서 한 번 더 한다. proxy의 matcher·실행 조건이 바뀌어도 토큰이 붙은 중계가 세션
 * 없이 열리지 않게 하려는 것이다. GET/HEAD는 active 판정 캐시를 쓰므로 요청마다 저장소를 다시 부르지 않는다.
 * 개발 모드는 proxy와 같이 확인하지 않는다.
 */
export async function routeSessionStatus(request: Request): Promise<RouteSessionStatus> {
  if (process.env.NODE_ENV !== "production") return 200;
  if (isStateChangingMethod(request.method) && !isAllowedOrigin(request)) return 403;
  return sessionHttpStatus(request);
}

/** 세션 판정만 HTTP 상태로 바꾼다. */
export async function sessionHttpStatus(request: Request, fresh = false): Promise<200 | 401 | 503> {
  const session = adminSession();
  const cookie = session.readCookie(request);
  if (!cookie) return 401;
  const { status } = await (fresh ? session.verify(cookie, request, { fresh }) : session.verifyRequest(request));
  if (status === "valid") return 200;
  return status === "unavailable" || status === "misconfigured" ? 503 : 401;
}

export const SESSION_DETAILS: Record<Exclude<RouteSessionStatus, 200>, string> = {
  401: "관리자 UI 인증이 필요합니다.",
  403: "교차 사이트 요청이 차단되었습니다.",
  503: "인증 상태를 확인할 수 없습니다. 잠시 후 다시 시도해 주세요.",
};

/** 통과하지 못한 요청의 응답. 통과면 null이다. */
export async function rejectWithoutSession(request: Request): Promise<Response | null> {
  const status = await routeSessionStatus(request);
  if (status === 200) return null;
  return Response.json({ detail: SESSION_DETAILS[status] }, {
    status,
    headers: { "cache-control": "no-store, private", ...(status === 503 ? { "retry-after": "5" } : {}) },
  });
}
