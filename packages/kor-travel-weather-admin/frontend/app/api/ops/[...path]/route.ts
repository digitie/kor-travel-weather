import type { NextRequest } from "next/server";

import { handleOps } from "@/lib/ops-server";

type Context = { params: Promise<{ path: string[] }> };

async function forward(request: NextRequest, { params }: Context) {
  return handleOps(request, (await params).path);
}

export { forward as GET, forward as POST };
