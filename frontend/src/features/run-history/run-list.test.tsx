import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { describe, expect, it, vi } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { PAGE_SIZE, type RunSummary } from "./history";
import { RunFilters, withCurrent } from "./run-filters";
import { RunList, startedBy } from "./run-list";

startMswServer();

/** A finished run `id` of `p.pipeline.yaml`, with overrides. */
function summary(id: string, extra: Partial<RunSummary> = {}): RunSummary {
  return {
    run_id: id,
    status: "succeeded",
    name: "p",
    kind: "pipeline",
    path: "p.pipeline.yaml",
    started_at: "2026-11-25T01:00:00Z",
    duration_ms: 1500,
    ...extra,
  };
}

describe("startedBy", () => {
  it("names the schedule or says by hand", () => {
    expect(startedBy(summary("a", { schedule: "nightly" }))).toBe("Schedule nightly");
    expect(startedBy(summary("a"))).toBe("By hand");
  });
});

describe("withCurrent", () => {
  it("adds the filtered value when it is gone, sorted, once", () => {
    expect(withCurrent(["b", "a"], null)).toEqual(["a", "b"]);
    expect(withCurrent(["b", "a"], "a")).toEqual(["a", "b"]);
    expect(withCurrent([], "gone")).toEqual(["gone"]);
  });
});

describe("RunList", () => {
  it("lists runs with what ran, how and how long, linking each run", async () => {
    let asked = "";
    server.use(
      http.get(`${API}/runs`, ({ request }) => {
        asked = new URL(request.url).search;
        return HttpResponse.json([
          summary("r2", { status: "running", duration_ms: null, schedule: "nightly" }),
          summary("r1", { path: null, name: "inline" }),
        ]);
      }),
    );
    renderWithQuery(<RunList filter={{ status: null, path: "p.pipeline.yaml", schedule: null }} />);

    await screen.findByRole("link", { name: "inline" });
    const rows = screen.getAllByRole("row");
    expect(rows).toHaveLength(3);
    expect(within(rows[1]).getByText("Schedule nightly")).toBeInTheDocument();
    expect(within(rows[1]).getByText("…")).toBeInTheDocument();
    expect(within(rows[1]).getByRole("link", { name: "p" })).toHaveAttribute("href", "/runs?path=p.pipeline.yaml&run=r2");
    expect(within(rows[2]).getByText("Unsaved definition")).toBeInTheDocument();
    expect(within(rows[2]).getByText("By hand")).toBeInTheDocument();
    expect(within(rows[2]).getByText("1.5 s")).toBeInTheDocument();
    expect(asked).toContain("path=p.pipeline.yaml");
    expect(screen.queryByRole("button", { name: "Load more" })).not.toBeInTheDocument();
  });

  it("reads the next page from the last run of a full one", async () => {
    const befores: (string | null)[] = [];
    server.use(
      http.get(`${API}/runs`, ({ request }) => {
        const before = new URL(request.url).searchParams.get("before");
        befores.push(before);
        if (before) return HttpResponse.json([summary("older")]);
        return HttpResponse.json(Array.from({ length: PAGE_SIZE }, (_, i) => summary(`n${i}`)));
      }),
    );
    renderWithQuery(<RunList filter={{ status: null, path: null, schedule: null }} />);

    await userEvent.click(await screen.findByRole("button", { name: "Load more" }));
    await waitFor(() => expect(screen.getAllByRole("row")).toHaveLength(PAGE_SIZE + 2));
    expect(befores).toContain(`n${PAGE_SIZE - 1}`);
    expect(screen.queryByRole("button", { name: "Load more" })).not.toBeInTheDocument();
  });

  it("says so when no run matches", async () => {
    server.use(http.get(`${API}/runs`, () => HttpResponse.json([])));
    renderWithQuery(<RunList filter={{ status: "failed", path: null, schedule: null }} />);
    expect(await screen.findByText("No runs")).toBeInTheDocument();
  });

  it("shows why the list couldn't be read", async () => {
    server.use(http.get(`${API}/runs`, () => HttpResponse.json({ error: { message: "history is broken" } }, { status: 500 })));
    renderWithQuery(<RunList filter={{ status: null, path: null, schedule: null }} />);
    expect(await screen.findByRole("alert")).toHaveTextContent("history is broken");
  });
});

describe("RunFilters", () => {
  /** Answers for the file and schedule pickers. */
  function pickers() {
    server.use(
      http.get(`${API}/files`, () =>
        HttpResponse.json({
          files: [
            { path: "p.pipeline.yaml", kind: "file" },
            { path: "notes.md", kind: "file" },
            { path: "w.workflow.yaml", kind: "file" },
          ],
        }),
      ),
      http.get(`${API}/schedules`, () => HttpResponse.json({ schedules: [{ name: "nightly", ok: true, next_runs: [], last: {} }] })),
    );
  }

  it("offers runnable files and schedules, and reports each change", async () => {
    pickers();
    const onChange = vi.fn();
    renderWithQuery(<RunFilters filter={{ status: null, path: "gone.pipeline.yaml", schedule: null }} onChange={onChange} />);

    const file = screen.getByLabelText("File");
    await waitFor(() => expect(within(file).getAllByRole("option")).toHaveLength(4));
    expect(within(file).queryByRole("option", { name: "notes.md" })).not.toBeInTheDocument();
    expect(within(file).getByRole("option", { name: "gone.pipeline.yaml" })).toBeInTheDocument();

    await userEvent.selectOptions(screen.getByLabelText("Status"), "failed");
    expect(onChange).toHaveBeenLastCalledWith({ status: "failed", path: "gone.pipeline.yaml", schedule: null });
    await userEvent.selectOptions(file, "");
    expect(onChange).toHaveBeenLastCalledWith({ status: null, path: null, schedule: null });
    const schedule = screen.getByLabelText("Schedule");
    await waitFor(() => expect(within(schedule).getByRole("option", { name: "nightly" })).toBeInTheDocument());
    await userEvent.selectOptions(schedule, "nightly");
    expect(onChange).toHaveBeenLastCalledWith({ status: null, path: "gone.pipeline.yaml", schedule: "nightly" });

    await userEvent.click(screen.getByRole("button", { name: "Clear" }));
    expect(onChange).toHaveBeenLastCalledWith({ status: null, path: null, schedule: null });
  });

  it("hides Clear while nothing is filtered", () => {
    pickers();
    renderWithQuery(<RunFilters filter={{ status: null, path: null, schedule: null }} onChange={() => {}} />);
    expect(screen.queryByRole("button", { name: "Clear" })).not.toBeInTheDocument();
  });
});
