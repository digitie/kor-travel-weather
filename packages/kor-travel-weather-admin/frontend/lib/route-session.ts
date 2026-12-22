import type { NextRequest } from "next/server";

import { isAllowedOrigin } from "@/lib/origin";
import {
  adminUsername, checkDurableSession, durableSessionCacheAllowed, SESSION_COOKIE, sessionSecret, verifySessionValue,
} from "@/lib/session";

/** 200이면 통과다. 401: 세션 없음·만료·폐기, 403: 다른 출처의 변경 요청, 503: 설정·세션 저장소 문제. */
export type RouteSessionStatus = 200 | 401 | 403 | 503;

/**
 * 서버 토큰을 붙여 API로 중계하는 route가 스스로 하는 세션 확인.
 *
 * middleware와 같은 판정을 route에서 한 번 더 한다. middleware의 matcher·실행 조건이 바뀌어도 토큰이
 * 붙은 중계가 세션 없이 열리지 않게 하려는 것이다. GET/HEAD는 active 판정 캐시(기본 10초)를 쓰므로
 * 요청마다 저장소를 다시 부르지 않는다. 개발 모드는 middleware와 같이 확인하지 않는다.
 */
export async function routeSessionStatus(request: NextRequest): Promise<RouteSessionStatus> {
  if (process.env.NODE_ENV !== "production") return 200;
  const cacheable = durableSessionCacheAllowed(request.method);
  if (!cacheable && !isAllowedOrigin(request)) return 403;
  const username = adminUsername();
  const cookie = request.cookies.get(SESSION_COOKIE)?.value;
  if (!cookie) return 401;
  try {
    const secret = sessionSecret(username, process.env.WEATHER_UI_PASSWORD ?? "");
    if (await verifySessionValue(cookie, secret, request, username) !== username) return 401;
    const state = await checkDurableSession(cookie, process.env, { fresh: !cacheable });
    if (state === "active") return 200;
    return state === "unavailable" ? 503 : 401;
  } catch {
    return 503;
  }
}

const DETAILS: Record<Exclude<RouteSessionStatus, 200>, string> = {
  401: "관리자 UI 인증이 필요합니다.",
  403: "교차 사이트 요청이 차단되었습니다.",
  503: "인증 상태를 확인할 수 없습니다. 잠시 후 다시 시도해 주세요.",
};

/** 통과하지 못한 요청의 응답. 통과면 null이다. */
export async function rejectWithoutSession(request: NextRequest): Promise<Response | null> {
  const status = await routeSessionStatus(request);
  if (status === 200) return null;
  return Response.json({ detail: DETAILS[status] }, {
    status,
    headers: { "cache-control": "no-store, private", ...(status === 503 ? { "retry-after": "5" } : {}) },
  });
}
