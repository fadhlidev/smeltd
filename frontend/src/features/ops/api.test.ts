import { describe, expect, it } from "vitest";

import {
  formatAlertTime,
  formatDuration,
  formatPercent,
  formatShortDate,
  opsSummaryQuery,
} from "./api";

describe("ops formatting helpers", () => {
  it("formats durations across milliseconds, seconds, and minutes", () => {
    expect(formatDuration(0)).toBe("0 ms");
    expect(formatDuration(450)).toBe("450 ms");
    expect(formatDuration(1500)).toBe("1.5 s");
    expect(formatDuration(125_000)).toBe("2m 5s");
  });

  it("formats percentages cleanly", () => {
    expect(formatPercent(100)).toBe("100%");
    expect(formatPercent(99.25)).toBe("99.3%");
    expect(formatPercent(0)).toBe("0%");
  });

  it("formats ISO dates and falls back on invalid values", () => {
    expect(formatShortDate("2026-12-06")).toBe("6 Dec");
    expect(formatShortDate("not-a-date")).toBe("not-a-date");
    expect(formatAlertTime("not-a-time")).toBe("not-a-time");
    expect(formatAlertTime("2026-12-06T12:30:00Z")).toContain("Dec");
  });

  it("builds a stable query key per lookback window", () => {
    expect(opsSummaryQuery(7).queryKey).toEqual(["smeltd", "ops", "summary", 7]);
    expect(opsSummaryQuery(30).queryKey).toEqual(["smeltd", "ops", "summary", 30]);
  });
});
