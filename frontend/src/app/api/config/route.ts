import { connection } from "next/server";

import { smeltdPublicApiUrl } from "@/lib/env";

/**
 * `GET /api/config`: the runtime settings the browser needs and can't get
 * through the proxy. `public_api_url` is where live run events connect
 * (`null`: follow runs by polling). Read per request, never prerendered, so
 * one image works against any backend.
 */
export async function GET() {
  await connection();
  return Response.json({ public_api_url: smeltdPublicApiUrl() });
}
