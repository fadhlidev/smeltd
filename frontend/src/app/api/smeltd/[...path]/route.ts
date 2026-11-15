import type { NextRequest } from "next/server";

import { proxyToBackend } from "@/lib/smeltd/proxy";

/**
 * Same-origin proxy: browser to `/api/smeltd/<path>` to `SMELTD_API_URL/api/v1/<path>`.
 * Keeps the backend URL server-side and avoids CORS. WebSocket run events connect
 * to the backend directly (Phase 2) because route handlers can't upgrade.
 */
async function forward(req: NextRequest, ctx: RouteContext<"/api/smeltd/[...path]">) {
  const { path } = await ctx.params;
  return proxyToBackend(req, path);
}

export { forward as DELETE, forward as GET, forward as PATCH, forward as POST, forward as PUT };
