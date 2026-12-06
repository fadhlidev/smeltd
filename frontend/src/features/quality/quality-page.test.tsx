import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { describe, expect, it, vi } from "vitest";

import { TooltipProvider } from "@/components/ui/tooltip";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import type {
  ExplainErrorResponse,
  GeneratePipelineResponse,
  ProfileReport,
  QualityReport,
  QualityRule,
  SuggestMappingResponse,
} from "./api";
import { QualityPage } from "./quality-page";

vi.mock("@/features/shell", () => ({
  PageHeader: ({ title, action }: { title: string; action?: React.ReactNode }) => (
    <header>
      <h1>{title}</h1>
      {action}
    </header>
  ),
}));

startMswServer();

const SAMPLE_PROFILE: ProfileReport = {
  pipeline_path: "orders.pipeline.yaml",
  node: "clean_orders",
  row_count: 100,
  column_count: 2,
  columns: [
    {
      name: "email",
      data_type: "Utf8",
      row_count: 100,
      null_count: 5,
      null_rate: 5,
      distinct_count: 90,
      min: "a@example.com",
      max: "z@example.com",
      mean: null,
      stddev: null,
      top_values: [{ value: "a@example.com", count: 3 }],
    },
    {
      name: "amount",
      data_type: "Float64",
      row_count: 100,
      null_count: 0,
      null_rate: 0,
      distinct_count: 42,
      min: "10",
      max: "500",
      mean: 125.5,
      stddev: 40.2,
      top_values: [{ value: "100", count: 12 }],
    },
  ],
};

const SAMPLE_RULE: QualityRule = {
  id: "email-not-null",
  name: "Email required",
  kind: "not_null",
  column: "email",
  value: null,
  description: "",
};

const SAMPLE_REPORT: QualityReport = {
  id: "rep-1",
  pipeline_path: "orders.pipeline.yaml",
  node: "clean_orders",
  evaluated_at: "2026-12-07T00:00:00Z",
  total_rows: 100,
  passed: true,
  passed_rules: 1,
  failed_rules: 0,
  results: [
    {
      rule_id: "email-not-null",
      rule_name: "Email required",
      kind: "not_null",
      column: "email",
      passed: true,
      violations: 0,
      message: "ok",
    },
  ],
};

/** Renders {@link QualityPage} wrapped in TooltipProvider and QueryClientProvider. */
function renderQuality() {
  return renderWithQuery(
    <TooltipProvider>
      <QualityPage />
    </TooltipProvider>,
  );
}

describe("QualityPage", () => {
  it("profiles a pipeline node and displays column statistics", async () => {
    server.use(
      http.post(`${API}/quality/profile`, async ({ request }) => {
        const body = (await request.json()) as { pipeline_path: string; node?: string | null };
        return HttpResponse.json({
          ...SAMPLE_PROFILE,
          pipeline_path: body.pipeline_path,
          node: body.node ?? SAMPLE_PROFILE.node,
        });
      }),
    );

    renderQuality();
    expect(screen.getByText("No profile yet")).toBeInTheDocument();

    await userEvent.type(screen.getByLabelText("Pipeline"), "orders.pipeline.yaml");
    await userEvent.click(screen.getByRole("button", { name: "Profile" }));

    expect(await screen.findByText("clean_orders")).toBeInTheDocument();
    expect(screen.getByText("100 rows · 2 columns")).toBeInTheDocument();
    expect(screen.getByText("email")).toBeInTheDocument();
    expect(screen.getByText("5%")).toBeInTheDocument();
    expect(screen.getByText("125.5")).toBeInTheDocument();
  });

  it("manages reusable quality rules and evaluates them into reports", async () => {
    let rules: QualityRule[] = [{ ...SAMPLE_RULE }];
    let reports: QualityReport[] = [];

    server.use(
      http.get(`${API}/quality/rules`, () => HttpResponse.json(rules)),
      http.get(`${API}/quality/reports`, () => HttpResponse.json(reports)),
      http.post(`${API}/quality/rules`, async ({ request }) => {
        const created = (await request.json()) as QualityRule;
        rules = [...rules, created];
        return HttpResponse.json(created, { status: 201 });
      }),
      http.delete(`${API}/quality/rules/:id`, ({ params }) => {
        rules = rules.filter((r) => r.id !== params.id);
        return new HttpResponse(null, { status: 204 });
      }),
      http.post(`${API}/quality/evaluate`, async ({ request }) => {
        const body = (await request.json()) as { pipeline_path?: string };
        const rep: QualityReport = {
          ...SAMPLE_REPORT,
          pipeline_path: body.pipeline_path ?? "orders.pipeline.yaml",
        };
        reports = [rep, ...reports];
        return HttpResponse.json(rep);
      }),
    );

    renderQuality();
    await userEvent.click(screen.getByRole("tab", { name: "Rules & Reports" }));

    expect(await screen.findByText("Email required")).toBeInTheDocument();
    expect(screen.getByText("No reports yet")).toBeInTheDocument();

    // Add a new rule
    await userEvent.type(screen.getByLabelText("ID"), "amount-min");
    await userEvent.type(screen.getByLabelText("Name"), "Amount positive");
    await userEvent.selectOptions(screen.getByLabelText("Check"), "min_value");
    await userEvent.type(screen.getByLabelText("Column"), "amount");
    await userEvent.type(screen.getByLabelText("Value"), "0");
    await userEvent.click(screen.getByRole("button", { name: "Add rule" }));

    expect(await screen.findByText("Amount positive")).toBeInTheDocument();

    // Evaluate rules against a pipeline
    await userEvent.type(screen.getByLabelText("Evaluate pipeline"), "orders.pipeline.yaml");
    await userEvent.click(screen.getByRole("button", { name: "Evaluate" }));

    expect(await screen.findByText("orders.pipeline.yaml")).toBeInTheDocument();
    expect(screen.getByText("Passed")).toBeInTheDocument();

    // Delete original rule
    await userEvent.click(screen.getByRole("button", { name: "Delete Email required" }));
    await waitFor(() => expect(screen.queryByText("Email required")).not.toBeInTheDocument());
  });

  it("runs AI assist tools to generate pipeline YAML, explain errors, and suggest mappings", async () => {
    const genRes: GeneratePipelineResponse = {
      yaml: "apiVersion: smeltd/v1\nkind: Pipeline\nmetadata:\n  name: demo",
      valid: true,
      summary: "Generated pipeline",
      provider: "offline",
    };
    const explainRes: ExplainErrorResponse = {
      explanation: "Missing required column 'email' in upstream schema.",
      suggested_fixes: ["Verify the upstream node outputs 'email'."],
      provider: "offline",
    };
    const mapRes: SuggestMappingResponse = {
      mappings: [{ source: "cust_id", target: "custId", confidence: 0.96, reason: "Normalized match" }],
      provider: "offline",
    };

    server.use(
      http.post(`${API}/ai/generate-pipeline`, () => HttpResponse.json(genRes)),
      http.post(`${API}/ai/explain-error`, () => HttpResponse.json(explainRes)),
      http.post(`${API}/ai/suggest-mapping`, () => HttpResponse.json(mapRes)),
    );

    renderQuality();
    await userEvent.click(screen.getByRole("tab", { name: "AI Assist" }));

    // Generate pipeline
    await userEvent.type(screen.getByLabelText("Description"), "Read CSV and write Parquet");
    await userEvent.click(screen.getByRole("button", { name: "Generate" }));
    expect(await screen.findByText("Valid YAML")).toBeInTheDocument();
    expect(screen.getByText(/apiVersion: smeltd\/v1/)).toBeInTheDocument();

    // Explain error
    await userEvent.type(screen.getByLabelText("Error message"), "column 'email' not found");
    await userEvent.click(screen.getByRole("button", { name: "Explain" }));
    expect(
      await screen.findByText("Missing required column 'email' in upstream schema."),
    ).toBeInTheDocument();
    expect(screen.getByText("Verify the upstream node outputs 'email'.")).toBeInTheDocument();

    // Suggest mapping
    await userEvent.type(screen.getByLabelText("Source columns"), "cust_id");
    await userEvent.type(screen.getByLabelText("Target columns"), "custId");
    await userEvent.click(screen.getByRole("button", { name: "Suggest" }));
    expect(await screen.findByText("cust_id → custId")).toBeInTheDocument();
    expect(screen.getByText("96%")).toBeInTheDocument();
  });
});
