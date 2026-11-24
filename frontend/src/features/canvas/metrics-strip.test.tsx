import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import type { StepMetrics } from "@/features/runs";

import { MetricsStrip } from "./step-node";

/** Counters of a step with overrides. */
const metrics = (extra: Partial<StepMetrics> = {}): StepMetrics => ({
  status: "succeeded",
  records_in: 1200,
  records_out: 1200,
  records_error: 0,
  records_per_sec: 300,
  ...extra,
});

describe("MetricsStrip", () => {
  it("shows a finished step's counts, compact, and reads them out in full", () => {
    render(<MetricsStrip metrics={metrics()} />);
    const strip = screen.getByRole("status", { name: "succeeded: 1200 in, 1200 out, 0 rejected" });
    expect(strip.textContent).toBe("in 1.2Kout 1.2K");
  });

  it("adds the rate while running and rejected records when any", () => {
    render(<MetricsStrip metrics={metrics({ status: "running", records_error: 5 })} />);
    const strip = screen.getByRole("status", { name: "running: 1200 in, 1200 out, 5 rejected, 300 records/s" });
    expect(strip.textContent).toBe("in 1.2Kout 1.2Kerr 5300/s");
  });

  it("marks a failed step and words a cancelled one as stopped", () => {
    const { rerender } = render(<MetricsStrip metrics={metrics({ status: "failed" })} />);
    expect(screen.getByRole("status").className).toContain("text-destructive");
    rerender(<MetricsStrip metrics={metrics({ status: "cancelled" })} />);
    expect(screen.getByRole("status").getAttribute("aria-label")).toMatch(/^stopped:/);
  });
});
