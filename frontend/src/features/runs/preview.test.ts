import { describe, expect, it } from "vitest";

import { PREVIEW_LIMIT, previewRequest } from "./preview";

/** A pipeline with a required `N` and an optional `M` with a default. */
const TEXT = `apiVersion: smeltd/v1
kind: Pipeline
name: p
params:
  N: { type: integer, required: true }
  M: { type: string, default: x }
nodes: []
`;

describe("previewRequest", () => {
  it("previews the node with the file's environment and the values set", () => {
    const req = previewRequest("a/p.pipeline.yaml", TEXT, { env: "dev", params: { N: "3", M: " ", Z: "1" } }, "gen", true);
    expect(req).toEqual({
      path: "a/p.pipeline.yaml",
      definition: TEXT,
      env: "dev",
      params: { N: "3" },
      node: "gen",
      errors: true,
      limit: PREVIEW_LIMIT,
    });
  });

  it("refuses while a required parameter has no value", () => {
    expect(() => previewRequest("p", TEXT, { env: null, params: {} }, "gen")).toThrow("Set N in the run settings first.");
  });
});
