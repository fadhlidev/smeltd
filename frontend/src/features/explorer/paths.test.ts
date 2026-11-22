import { describe, expect, it } from "vitest";

import {
  ROOT_ID,
  baseName,
  checkName,
  checkPath,
  filesUrl,
  isUnder,
  joinPath,
  movedPath,
  parentPath,
  renameTarget,
} from "./paths";

describe("path parts", () => {
  it("splits a nested path into folder and name", () => {
    expect(parentPath("a/b/c.yaml")).toBe("a/b");
    expect(baseName("a/b/c.yaml")).toBe("c.yaml");
  });

  it("puts top-level entries under the root", () => {
    expect(parentPath("smeltd.yaml")).toBe(ROOT_ID);
    expect(baseName("smeltd.yaml")).toBe("smeltd.yaml");
  });

  it("joins names, adding no prefix at the root", () => {
    expect(joinPath(ROOT_ID, "x.yaml")).toBe("x.yaml");
    expect(joinPath("a/b", "x.yaml")).toBe("a/b/x.yaml");
  });
});

describe("isUnder / movedPath", () => {
  it("matches the path itself and what's inside, not a sibling sharing the prefix", () => {
    expect(isUnder("a", "a")).toBe(true);
    expect(isUnder("a/b.yaml", "a")).toBe(true);
    expect(isUnder("ab/c.yaml", "a")).toBe(false);
  });

  it("moves the path and everything inside, leaving others alone", () => {
    expect(movedPath("a", "a", "z")).toBe("z");
    expect(movedPath("a/b/c.yaml", "a", "z/y")).toBe("z/y/b/c.yaml");
    expect(movedPath("ab/c.yaml", "a", "z")).toBe("ab/c.yaml");
  });
});

describe("filesUrl", () => {
  it("encodes each part but keeps the slashes", () => {
    expect(filesUrl("my dir/a#1.yaml")).toBe("/files/my%20dir/a%231.yaml");
  });
});

describe("checkPath / checkName", () => {
  it.each([
    ["", "Enter a path."],
    ["a\\b", "Use / between folders; no backslash, colon or NUL."],
    ["c:x", "Use / between folders; no backslash, colon or NUL."],
    ["a\0b", "Use / between folders; no backslash, colon or NUL."],
    ["/abs", "Write the path relative to the project, with one / between names."],
    ["a//b", "Write the path relative to the project, with one / between names."],
    ["a/", "Write the path relative to the project, with one / between names."],
    ["../x", "Names can't start with a dot."],
    ["a/.git", "Names can't start with a dot."],
  ])("refuses %j", (path, why) => {
    expect(checkPath(path)).toBe(why);
  });

  it("accepts plain relative paths", () => {
    expect(checkPath("pipelines/daily.pipeline.yaml")).toBeNull();
  });

  it("refuses a slash in a single name, else follows checkPath", () => {
    expect(checkName("a/b")).toBe("A name can't contain /.");
    expect(checkName(".x")).toBe("Names can't start with a dot.");
    expect(checkName("x.yaml")).toBeNull();
  });
});

describe("renameTarget", () => {
  it("builds the new path in the same folder, trimming spaces", () => {
    expect(renameTarget("a/b.yaml", " c.yaml ")).toEqual({ to: "a/c.yaml" });
    expect(renameTarget("b.yaml", "c.yaml")).toEqual({ to: "c.yaml" });
  });

  it("means no change for a blank or unchanged name", () => {
    expect(renameTarget("a/b.yaml", "  ")).toBeNull();
    expect(renameTarget("a/b.yaml", "b.yaml")).toBeNull();
  });

  it("explains a name the API would refuse", () => {
    expect(renameTarget("a/b.yaml", "x/y")).toEqual({ error: "A name can't contain /." });
  });
});
