import { describe, expect, it } from "vitest";

import type { GraphLink, Step } from "./graph";
import {
  copiesOf,
  errorRest,
  fanOut,
  isErrorLink,
  linkLabel,
  linkStyle,
  movementOf,
} from "./link-style";

/** A link `from` → `to` with `extra` fields. */
function link(from: string, to: string, extra: Partial<GraphLink> = {}): GraphLink {
  return { from, to, port: null, input: null, rest: {}, ...extra };
}

/** A step `id` whose entry holds `entry` besides id and type. */
function step(id: string, entry: Record<string, unknown> = {}): Step {
  return { id, type: "x", entry: { id, type: "x", ...entry } };
}

describe("linkStyle and isErrorLink", () => {
  it("reads pipeline links by kind, then port", () => {
    expect(linkStyle("Pipeline", link("a", "b"))).toBe("main");
    expect(linkStyle("Pipeline", link("a", "b", { rest: { kind: "error" } }))).toBe("error");
    expect(linkStyle("Pipeline", link("a", "b", { rest: { kind: "main" } }))).toBe("main");
    expect(linkStyle("Pipeline", link("a", "b", { port: "true" }))).toBe("yes");
    expect(linkStyle("Pipeline", link("a", "b", { port: "false" }))).toBe("no");
    expect(linkStyle("Pipeline", link("a", "b", { port: "case_1" }))).toBe("main");
  });

  it("reads workflow edges by when", () => {
    expect(linkStyle("Workflow", link("a", "b"))).toBe("main");
    expect(linkStyle("Workflow", link("a", "b", { rest: { when: "always" } }))).toBe("main");
    expect(linkStyle("Workflow", link("a", "b", { rest: { when: "on_success" } }))).toBe("yes");
    expect(linkStyle("Workflow", link("a", "b", { rest: { when: "on_failure" } }))).toBe("error");
  });

  it("ignores the other kind's key and non-string values", () => {
    expect(isErrorLink("Workflow", link("a", "b", { rest: { kind: "error" } }))).toBe(false);
    expect(isErrorLink("Pipeline", link("a", "b", { rest: { when: "on_failure" } }))).toBe(false);
    expect(isErrorLink("Pipeline", link("a", "b", { rest: { kind: 1 } }))).toBe(false);
  });

  it("builds the failure keys for each kind", () => {
    expect(errorRest("Pipeline")).toEqual({ kind: "error" });
    expect(errorRest("Workflow")).toEqual({ when: "on_failure" });
  });
});

describe("movementOf and copiesOf", () => {
  it("defaults to copy unless distribute is set", () => {
    expect(movementOf(undefined)).toBe("copy");
    expect(movementOf(step("a"))).toBe("copy");
    expect(movementOf(step("a", { movement: "copy" }))).toBe("copy");
    expect(movementOf(step("a", { movement: "distribute" }))).toBe("distribute");
    expect(movementOf(step("a", { movement: "shuffle" }))).toBe("copy");
  });

  it("counts whole copies above 1, else 1", () => {
    expect(copiesOf(step("a"))).toBe(1);
    expect(copiesOf(step("a", { copies: 4 }))).toBe(4);
    for (const bad of [0, 1, -3, 2.5, "4", null, Number.NaN]) expect(copiesOf(step("a", { copies: bad }))).toBe(1);
  });
});

describe("fanOut", () => {
  /** a feeds b and c from main, d from port t, e with rejected records. */
  const LINKS = [
    link("a", "b"),
    link("a", "c"),
    link("a", "d", { port: "t" }),
    link("a", "e", { rest: { kind: "error" } }),
    link("x", "b"),
  ];

  it("counts main links sharing the source and port", () => {
    expect(fanOut("Pipeline", LINKS, LINKS[0])).toBe(2);
    expect(fanOut("Pipeline", LINKS, LINKS[2])).toBe(1);
    expect(fanOut("Pipeline", LINKS, LINKS[4])).toBe(1);
  });

  it("never counts error links as shared", () => {
    expect(fanOut("Pipeline", LINKS, LINKS[3])).toBe(1);
    const twoErrors = [LINKS[3], link("a", "f", { rest: { kind: "error" } })];
    expect(fanOut("Pipeline", twoErrors, twoErrors[0])).toBe(1);
  });
});

describe("linkLabel", () => {
  it("names what the link carries, per kind", () => {
    expect(linkLabel("error", "Pipeline", link("a", "b"), null)).toBe("✕ error");
    expect(linkLabel("error", "Workflow", link("a", "b"), null)).toBe("✕ on failure");
    expect(linkLabel("yes", "Pipeline", link("a", "b", { port: "true" }), null)).toBe("✓ true");
    expect(linkLabel("yes", "Workflow", link("a", "b"), null)).toBe("✓ on success");
    expect(linkLabel("no", "Pipeline", link("a", "b", { port: "false" }), null)).toBe("○ false");
  });

  it("shows a plain link's port, or nothing", () => {
    expect(linkLabel("main", "Pipeline", link("a", "b"), null)).toBe("");
    expect(linkLabel("main", "Pipeline", link("a", "b", { port: "case_1" }), null)).toBe("case_1");
  });

  it("adds how a shared output hands out records", () => {
    expect(linkLabel("main", "Pipeline", link("a", "b"), "copy")).toBe("copy");
    expect(linkLabel("yes", "Pipeline", link("a", "b", { port: "true" }), "distribute")).toBe("✓ true · distribute");
  });
});
