import { describe, expect, it } from "vitest";

import { byWeight, countLevels, entriesFor, existing, firstToOpen, secretNames, stepBadges } from "./report";
import { CONNECTION_FILE, PIPELINE_FILE, PREVIEW, REPORT } from "./test-utils";

describe("countLevels / byWeight", () => {
  it("counts every level, zero when absent", () => {
    expect(countLevels(REPORT)).toEqual({ error: 1, warning: 2, info: 1 });
    expect(countLevels([])).toEqual({ error: 0, warning: 0, info: 0 });
  });

  it("puts errors first, then warnings, keeping report order within a level", () => {
    expect(byWeight(REPORT).map((e) => e.code)).toEqual(["skipped", "placeholder", "secret_reference", "converted"]);
    expect(REPORT[0]?.code).toBe("converted");
  });
});

describe("entriesFor", () => {
  it("gives a definition every entry from its source", () => {
    expect(entriesFor(PIPELINE_FILE, REPORT).map((e) => e.code)).toEqual(["converted", "placeholder", "secret_reference"]);
  });

  it("gives a connection only the entries naming no step", () => {
    expect(entriesFor(CONNECTION_FILE, REPORT).map((e) => e.code)).toEqual(["secret_reference"]);
  });
});

describe("stepBadges", () => {
  it("badges engine problems and placeholders on their steps", () => {
    const badges = stepBadges(PIPELINE_FILE, REPORT);
    expect(badges.get("a")).toEqual({ errors: 0, warnings: 1, messages: ["Step a looks odd"] });
    expect(badges.get("b")).toEqual({ errors: 0, warnings: 1, messages: ["Odd has no counterpart; replace it."] });
  });

  it("counts errors, adds details, and skips problems about the whole file", () => {
    const file = {
      ...PIPELINE_FILE,
      issues: [
        { severity: "error" as const, summary: "Bad", detail: "why", location: { step: "a" } },
        { severity: "error" as const, summary: "File-wide" },
      ],
    };
    const badges = stepBadges(file, []);
    expect(badges.get("a")).toEqual({ errors: 1, warnings: 0, messages: ["Bad: why"] });
    expect(badges.size).toBe(1);
  });
});

describe("secretNames", () => {
  it("lists every secret once, from secret entries only", () => {
    const twice = [...REPORT, { ...REPORT[2]!, source: "other.ktr" }];
    expect(secretNames(twice)).toEqual(["DB_PASSWORD"]);
    expect(secretNames([{ ...REPORT[0]!, message: "${secret:NOPE}" }])).toEqual([]);
  });
});

describe("existing / firstToOpen", () => {
  it("lists the paths already there", () => {
    expect(existing(PREVIEW)).toEqual(["connections/db.yaml"]);
  });

  it("opens the first definition, else the first written file, else nothing", () => {
    const written = [{ path: "connections/db.yaml" }, { path: "load.pipeline.yaml" }];
    expect(firstToOpen(written, PREVIEW.files)).toBe("load.pipeline.yaml");
    expect(firstToOpen(written, [CONNECTION_FILE])).toBe("connections/db.yaml");
    expect(firstToOpen([], [])).toBeNull();
  });
});
