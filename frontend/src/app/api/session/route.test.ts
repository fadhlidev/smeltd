import { describe, expect, it, vi } from "vitest";

vi.mock("@/lib/smeltd/session", () => ({
  signIn: vi.fn(async () => Response.json({ in: true })),
  signOut: vi.fn(async () => new Response(null, { status: 204 })),
}));

import { DELETE, POST } from "@/app/api/session/route";

describe("/api/session", () => {
  it("signs in on POST and out on DELETE", async () => {
    await expect((await POST(new Request("http://s/api/session", { method: "POST" }))).json()).resolves.toEqual({
      in: true,
    });
    expect((await DELETE(new Request("http://s/api/session", { method: "DELETE" }))).status).toBe(204);
  });
});
