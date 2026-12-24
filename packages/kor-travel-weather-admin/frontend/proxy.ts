import { createAdminPageGate } from "@kor-travel/ui/admin-auth";
import { NextResponse, type NextRequest } from "next/server";

import { sanitizeLocalPath } from "@/lib/navigation";
import { originOptions } from "@/lib/origin";
import { deniedDetail } from "@/lib/route-session";
import { adminSession } from "@/lib/session";

const gate = createAdminPageGate({ session: adminSession, origin: originOptions, sanitizeNext: sanitizeLocalPath });

/** 화면과 API의 세션 확인. `/login`은 어디서나 보고, 나머지는 production에서만 막는다. */
export async function proxy(request: NextRequest) {
  const { pathname } = request.nextUrl;
  // 로그인·로그아웃·계정 관리와 운영 BFF는 route가 Origin과 세션을 직접 확인한다.
  const self = ["/api/auth/login", "/api/auth/logout", "/api/auth/accounts"].includes(pathname) || pathname.startsWith("/api/ops/");
  if (self || (pathname !== "/login" && process.env.NODE_ENV !== "production")) return NextResponse.next();
  const blocked = await gate(request);
  // 화면을 열 때는 공용 안내 화면을 그대로 보인다.
  if (!blocked || !pathname.startsWith("/api/")) return blocked ?? NextResponse.next();
  // 공용 응답의 오류 코드 대신 화면이 그대로 보여 줄 문장을 준다.
  const detail = deniedDetail((await blocked.clone().json().catch(() => null))?.error);
  if (!detail) return blocked;
  const headers = new Headers(blocked.headers);
  headers.set("content-type", "text/plain; charset=utf-8");
  return new Response(detail, { status: blocked.status, headers });
}

// `public/maplibre/`는 node_modules의 maplibre-gl worker 복사본(scripts/copy-maplibre-worker.mjs)이다.
// 공개 라이브러리 코드라 인증 대상이 아니고, 인증 저장소가 느릴 때 worker가 503을 받으면 지도가
// 타일을 하나도 요청하지 못한다. 접두사는 `maplibre/`까지 정확히 맞춰 다른 경로는 계속 보호한다.
export const config = {
  matcher: ["/((?!_next/static|_next/image|favicon.ico|maplibre/).*)"],
};
