import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { describe, expect, it, vi } from "vitest";

import { TooltipProvider } from "@/components/ui/tooltip";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import type { OpsSummary } from "./api";
import { OpsPage } from "./ops-page";

vi.mock("@/features/shell", () => ({
  PageHeader: ({ title, action }: { title: string; action?: React.ReactNode }) => (
    <header>
      <h1>{title}</h1>
      {action}
    </header>
  ),
}));

startMswServer();

/** Builds a populated {@link OpsSummary} fixture with optional overrides. */
function fixture(overrides: Partial<OpsSummary> = {}): OpsSummary {
  return {
    days: 7,
    sla: {
      total_runs: 20,
      succeeded: 18,
      failed: 2,
      cancelled: 0,
      active_runs: 1,
      success_rate: 90,
      p50_duration_ms: 800,
      p95_duration_ms: 4200,
      alert_count: 1,
    },
    daily_trends: [
      {
        date: "2026-12-05",
        total: 10,
        succeeded: 9,
        failed: 1,
        avg_duration_ms: 600,
        p95_duration_ms: 2100,
      },
      {
        date: "2026-12-06",
        total: 10,
        succeeded: 9,
        failed: 1,
        avg_duration_ms: 900,
        p95_duration_ms: 4200,
      },
    ],
    top_failures: [
      {
        name: "billing_sync",
        kind: "pipeline",
        failures: 2,
        total: 5,
        error_rate: 40,
        last_failed_at: "2026-12-06T10:00:00Z",
        last_run_id: "run-fail-1",
        last_error: "upstream timeout",
      },
    ],
    recent_alerts: [
      {
        id: "evt-1",
        rule_id: "rule-1",
        rule_name: "Slow run",
        run_id: "run-fail-1",
        definition_name: "billing_sync",
        triggered_at: "2026-12-06T10:01:00Z",
        message: "duration exceeded 3000ms",
      },
    ],
    ...overrides,
  };
}

/** Renders {@link OpsPage} inside the TooltipProvider and QueryClientProvider. */
function renderOps() {
  return renderWithQuery(
    <TooltipProvider>
      <OpsPage />
    </TooltipProvider>,
  );
}

describe("OpsPage", () => {
  it("renders SLA KPIs, trend chart, top failures, and recent alerts", async () => {
    const requestedDays: (string | null)[] = [];
    server.use(
      http.get(`${API}/ops/summary`, ({ request }) => {
        const d = new URL(request.url).searchParams.get("days");
        requestedDays.push(d);
        return HttpResponse.json(fixture({ days: Number(d ?? 7) }));
      }),
    );

    renderOps();

    expect(await screen.findByText("90%")).toBeInTheDocument();
    expect(screen.getByText("18 / 20 runs")).toBeInTheDocument();
    expect(screen.getByText("800 ms")).toBeInTheDocument();
    expect(screen.getByText("p95 4.2 s")).toBeInTheDocument();
    expect(screen.getByRole("img", { name: "Daily runs chart" })).toBeInTheDocument();

    // Toggle chart metric to p95 duration
    await userEvent.click(screen.getByRole("button", { name: "p95 duration" }));
    expect(screen.getByRole("img", { name: "Daily p95 duration chart" })).toBeInTheDocument();

    // Top failures & alerts link to the triggering run
    const links = screen.getAllByRole("link", { name: "billing_sync" });
    expect(links).toHaveLength(2);
    expect(links[0]).toHaveAttribute("href", "/runs?run=run-fail-1");
    expect(screen.getByText("upstream timeout")).toBeInTheDocument();
    expect(screen.getByText("Slow run")).toBeInTheDocument();
    expect(screen.getByText("duration exceeded 3000ms")).toBeInTheDocument();

    // Switch lookback window to 30d
    await userEvent.click(screen.getByRole("button", { name: "30d" }));
    await waitFor(() => expect(requestedDays).toContain("30"));
  });

  it("renders empty states when there are no runs, failures, or alerts", async () => {
    server.use(
      http.get(`${API}/ops/summary`, () =>
        HttpResponse.json(
          fixture({
            sla: {
              total_runs: 0,
              succeeded: 0,
              failed: 0,
              cancelled: 0,
              active_runs: 0,
              success_rate: 100,
              p50_duration_ms: 0,
              p95_duration_ms: 0,
              alert_count: 0,
            },
            daily_trends: [
              {
                date: "2026-12-06",
                total: 0,
                succeeded: 0,
                failed: 0,
                avg_duration_ms: 0,
                p95_duration_ms: 0,
              },
            ],
            top_failures: [],
            recent_alerts: [],
          }),
        ),
      ),
    );

    renderOps();

    expect(await screen.findByText("100%")).toBeInTheDocument();
    expect(screen.getByText("No runs in window")).toBeInTheDocument();
    expect(screen.getByText("No failures")).toBeInTheDocument();
    expect(screen.getByText("No alerts")).toBeInTheDocument();
  });

  it("shows an error state and retries when requested", async () => {
    let calls = 0;
    server.use(
      http.get(`${API}/ops/summary`, () => {
        calls += 1;
        if (calls === 1) {
          return HttpResponse.json(
            { error: { code: "internal", message: "Backend unavailable" } },
            { status: 503 },
          );
        }
        return HttpResponse.json(fixture());
      }),
    );

    renderOps();

    expect(await screen.findByText("Backend unavailable")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("90%")).toBeInTheDocument();
  });
});
