import { isSameOriginRequest, parseOriginList, type SameOriginOptions } from "@kor-travel/ui/admin-request";

/**
 * 상태를 바꾸는 요청의 CSRF 판정 옵션(common `isSameOriginRequest`).
 *
 * - `Origin`이 없으면 어느 환경에서도 거절한다(로그인·로그아웃 포함).
 * - `WEATHER_UI_PUBLIC_ORIGINS`(또는 `WEATHER_UI_PUBLIC_ORIGIN`)가 있으면 그 목록과만 비교한다.
 * - 목록이 없으면 개발에서만 요청이 도착한 origin과 비교한다. production은 목록이 필수다.
 * - `Sec-Fetch-Site: cross-site`는 항상 거절한다.
 */
export function originOptions(): SameOriginOptions {
  const publicOrigins = parseOriginList(
    process.env.WEATHER_UI_PUBLIC_ORIGINS ?? process.env.WEATHER_UI_PUBLIC_ORIGIN ?? "",
  );
  return { publicOrigins, matchRequestOrigin: publicOrigins.length === 0 && process.env.NODE_ENV !== "production" };
}

export const isAllowedOrigin = (request: Request) => isSameOriginRequest(request, originOptions());
