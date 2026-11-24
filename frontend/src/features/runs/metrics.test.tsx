import { renderHook } from "@testing-library/react";
import { QueryClientProvider } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it } from "vitest";

import { smeltdKeys } from "@/lib/smeltd/query-keys";
import { testClient } from "@/test/query";

import { EMPTY_LIVE, type LiveRun } from "./live";
import { useStepMetrics } from "./metrics";
import { useRunStore } from "./run-store";

beforeEach(() => useRunStore.setState({ settings: {}, lastRun: {} }));

/** `useStepMetrics(path)` over `client`. */
function metricsOf(path: string, client = testClient()) {
  const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
  return renderHook(() => useStepMetrics(path), { wrapper }).result;
}

describe("useStepMetrics", () => {
  it("is empty before the file ran", () => {
    expect(metricsOf("a.pipeline.yaml").current.size).toBe(0);
  });

  it("shows the live counters, then the final reports, of the file's last run", () => {
    useRunStore.getState().started("a.pipeline.yaml", "r1");
    const client = testClient();
    const live: LiveRun = { ...EMPTY_LIVE, steps: { gen: { status: "running", records_in: 0, records_out: 4, records_error: 0, records_per_sec: 4 } } };
    client.setQueryData(smeltdKeys.runLive("r1"), live);
    expect(metricsOf("a.pipeline.yaml", client).current.get("gen")?.records_out).toBe(4);
    client.setQueryData(smeltdKeys.run("r1"), {
      run_id: "r1",
      status: "succeeded",
      name: "p",
      kind: "pipeline",
      started_at: "t",
      steps: [{ id: "gen", type: "t", status: "succeeded", duration_ms: 1, records_in: 0, records_out: 10, records_error: 0, records_per_sec: 10 }],
    });
    expect(metricsOf("a.pipeline.yaml", client).current.get("gen")).toMatchObject({ status: "succeeded", records_out: 10 });
    expect(metricsOf("b.pipeline.yaml", client).current.size).toBe(0);
  });
});
