import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { BreakpointDialog } from "./breakpoint-dialog";
import { useRunStore } from "./run-store";

beforeEach(() => useRunStore.setState({ settings: {}, lastRun: {}, breakpoints: {} }));

const PATH = "p.pipeline.yaml";

describe("BreakpointDialog", () => {
  it("sets the step's breakpoint from the field, test and value", async () => {
    const onClose = vi.fn();
    render(<BreakpointDialog path={PATH} step="adults" onClose={onClose} />);
    expect(screen.getByRole("dialog", { name: "Breakpoint on adults" })).toBeInTheDocument();
    const set = screen.getByRole("button", { name: "Set breakpoint" });
    expect(set).toBeDisabled();
    await userEvent.type(screen.getByLabelText("Field"), "age");
    await userEvent.selectOptions(screen.getByLabelText("Test"), "gt");
    await userEvent.type(screen.getByLabelText("Value"), "100");
    await userEvent.click(set);
    expect(useRunStore.getState().breakpoints[PATH]).toEqual({ adults: { step: "adults", condition: { field: "age", op: "gt", value: 100 } } });
    expect(onClose).toHaveBeenCalled();
  });

  it("opens on the current breakpoint, hides the value of empty tests, and removes it", async () => {
    useRunStore.getState().setBreakpoint(PATH, { step: "adults", condition: { field: "age", op: "in", value: [1, 2] } });
    const onClose = vi.fn();
    render(<BreakpointDialog path={PATH} step="adults" onClose={onClose} />);
    expect(screen.getByLabelText("Field")).toHaveValue("age");
    expect(screen.getByLabelText("Value")).toHaveValue("1, 2");
    await userEvent.selectOptions(screen.getByLabelText("Test"), "is empty");
    expect(screen.queryByLabelText("Value")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Remove" }));
    expect(useRunStore.getState().breakpoints[PATH]).toEqual({});
    expect(onClose).toHaveBeenCalled();
  });

  it("stays closed without a step", () => {
    render(<BreakpointDialog path={PATH} step={null} onClose={() => {}} />);
    expect(screen.queryByRole("dialog")).toBeNull();
  });
});
