import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";

import { createFile, deletePath, fileQuery, fileTreeQuery, movePath } from "./api";
import { PROJECT, apiError, serveTree, testClient } from "./test-utils";

startMswServer();

describe("fileTreeQuery", () => {
  it("returns the list of entries", async () => {
    serveTree();
    await expect(testClient().fetchQuery(fileTreeQuery)).resolves.toEqual(PROJECT);
  });

  it("rejects with the server's message", async () => {
    server.use(http.get(`${API}/files`, () => apiError(500, "disk on fire")));
    await expect(testClient().fetchQuery(fileTreeQuery)).rejects.toMatchObject({ response: { status: 500 } });
  });
});

describe("fileQuery", () => {
  it("reads the raw text and its ETag, even when it looks like JSON", async () => {
    server.use(
      http.get(`${API}/files/a%20b/x.json`, () =>
        new HttpResponse('{"a":1}', { headers: { etag: '"e1"', "content-type": "application/octet-stream" } }),
      ),
    );
    await expect(testClient().fetchQuery(fileQuery("a b/x.json"))).resolves.toEqual({ content: '{"a":1}', etag: '"e1"' });
  });

  it("has a null ETag when none came back", async () => {
    server.use(http.get(`${API}/files/x.yaml`, () => new HttpResponse("k: v")));
    await expect(testClient().fetchQuery(fileQuery("x.yaml"))).resolves.toEqual({ content: "k: v", etag: null });
  });
});

describe("changes", () => {
  it("creates an empty file, create-only", async () => {
    let seen: { body: string; ifNoneMatch: string | null } | undefined;
    server.use(
      http.put(`${API}/files/p/new.yaml`, async ({ request }) => {
        seen = { body: await request.text(), ifNoneMatch: request.headers.get("if-none-match") };
        return HttpResponse.json({ path: "p/new.yaml", etag: '"e"', size: 0 }, { status: 201 });
      }),
    );
    await expect(createFile("p/new.yaml")).resolves.toEqual({ path: "p/new.yaml", etag: '"e"', size: 0 });
    expect(seen).toEqual({ body: "", ifNoneMatch: "*" });
  });

  it("moves with the new path in the body", async () => {
    let body: unknown;
    server.use(
      http.patch(`${API}/files/a.yaml`, async ({ request }) => {
        body = await request.json();
        return HttpResponse.json({ from: "a.yaml", to: "b.yaml" });
      }),
    );
    await expect(movePath("a.yaml", "b.yaml")).resolves.toEqual({ from: "a.yaml", to: "b.yaml" });
    expect(body).toEqual({ to: "b.yaml" });
  });

  it("deletes a file whatever its content, and a folder recursively", async () => {
    const seen: string[] = [];
    server.use(
      http.delete(`${API}/files/*`, ({ request }) => {
        const url = new URL(request.url);
        seen.push(`${url.pathname} ${url.search} ${request.headers.get("if-match")}`);
        return new HttpResponse(null, { status: 204 });
      }),
    );
    await deletePath("a.yaml", false);
    await deletePath("dir", true);
    expect(seen).toEqual(["/api/smeltd/files/a.yaml  *", "/api/smeltd/files/dir ?recursive=true null"]);
  });

  it("rejects when the server refuses", async () => {
    server.use(http.patch(`${API}/files/a.yaml`, () => apiError(409, "taken")));
    await expect(movePath("a.yaml", "b.yaml")).rejects.toMatchObject({ response: { status: 409 } });
  });
});
