import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { duration, RunStatus } from "./run-status";

describe("duration", () => {
  it("picks ms, seconds, or minutes and seconds", () => {
    expect(duration(0)).toBe("0 ms");
    expect(duration(999)).toBe("999 ms");
    expect(duration(1000)).toBe("1.0 s");
    expect(duration(12_345)).toBe("12.3 s");
    expect(duration(60_000)).toBe("1m 00s");
    expect(duration(245_400)).toBe("4m 05s");
  });
});

describe("RunStatus", () => {
  it("shows a word per status, with the detail in the label and tooltip", () => {
    render(<RunStatus status="failed" detail="log: boom" />);
    const s = screen.getByRole("status");
    expect(s).toHaveTextContent("Failed");
    expect(s).toHaveAccessibleName("Failed: log: boom");
    expect(s).toHaveAttribute("title", "log: boom");
  });

  it.each([
    ["queued", "Queued"],
    ["running", "Running"],
    ["cancelling", "Stopping"],
    ["succeeded", "Succeeded"],
    ["error", "Failed"],
    ["cancelled", "Stopped"],
    ["timed_out", "Timed out"],
    ["paused", "Paused"],
    ["later", "later"],
  ])("%s reads %s", (status, word) => {
    render(<RunStatus status={status} />);
    expect(screen.getByRole("status")).toHaveAccessibleName(word);
  });
});
