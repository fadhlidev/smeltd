import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { testClient } from "@/test/query";

import { fileQuery, filesUrl, saveFile } from "./files";

startMswServer();

describe("filesUrl", () => {
  it("encodes each part but keeps the slashes", () => {
    expect(filesUrl("my dir/a#1.yaml")).toBe("/files/my%20dir/a%231.yaml");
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

describe("saveFile", () => {
  /** Answers PUT /files/p.yaml, recording the body and If-Match it got. */
  function serveSave(status = 200) {
    const seen: { body: string; ifMatch: string | null }[] = [];
    server.use(
      http.put(`${API}/files/p.yaml`, async ({ request }) => {
        seen.push({ body: await request.text(), ifMatch: request.headers.get("if-match") });
        return status === 200
          ? HttpResponse.json({ path: "p.yaml", etag: '"e2"', size: 4 })
          : HttpResponse.json({ error: { code: "x", message: "changed" } }, { status });
      }),
    );
    return seen;
  }

  it("sends the text with the ETag it was read with", async () => {
    const seen = serveSave();
    await expect(saveFile("p.yaml", "a: 1", '"e1"')).resolves.toEqual({ path: "p.yaml", etag: '"e2"', size: 4 });
    expect(seen).toEqual([{ body: "a: 1", ifMatch: '"e1"' }]);
  });

  it("saves unconditionally when no ETag is known", async () => {
    const seen = serveSave();
    await saveFile("p.yaml", "", null);
    expect(seen).toEqual([{ body: "", ifMatch: "*" }]);
  });

  it("rejects when the file changed since it was read", async () => {
    serveSave(412);
    await expect(saveFile("p.yaml", "x", '"old"')).rejects.toMatchObject({ response: { status: 412 } });
  });
});
