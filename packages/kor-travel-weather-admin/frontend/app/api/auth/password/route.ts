import { hasRole } from "@/lib/admin-roles";
import type { NextRequest } from "next/server";
import { adminPasswordRotation } from "@/lib/password-rotation";
import { isAllowedOrigin } from "@/lib/origin";
import { adminUsername, checkDurableSession, SESSION_COOKIE, sessionSecret, verifySessionValue } from "@/lib/session";

async function authenticated(request: NextRequest) {
  const token = request.cookies.get(SESSION_COOKIE)?.value;
  if (!token) return false;
  const username = adminUsername();
  try {
    const secret = sessionSecret(username, process.env.WEATHER_UI_PASSWORD ?? "");
    return (await verifySessionValue(token, secret, request, username)) === username &&
      (await checkDurableSession(token, process.env, { fresh: true })) === "active";
  } catch {
    return false;
  }
}

export const runtime = "nodejs";

async function handle(request: NextRequest) {
  const authenticatedSession = await authenticated(request);
  if (authenticatedSession && !hasRole("admin")) {
    return Response.json({ error: "FORBIDDEN" }, { status: 403, headers: { "cache-control": "no-store" } });
  }
  return adminPasswordRotation().handle(
    request,
    authenticatedSession,
    isAllowedOrigin(request),
  );
}

export { handle as GET, handle as POST };
