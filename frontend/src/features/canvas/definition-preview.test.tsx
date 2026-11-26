import { fireEvent, screen, within } from "@testing-library/react";
import { beforeAll, describe, expect, it } from "vitest";

import { startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { DefinitionPreview } from "./definition-preview";
import { STEP_MIME } from "./palette";
import { mockCanvasLayout, PIPELINE, serveCatalog } from "./test-utils";

startMswServer();
beforeAll(mockCanvasLayout);

describe("DefinitionPreview", () => {
  it("draws the steps with their badges", async () => {
    serveCatalog();
    renderWithQuery(
      <DefinitionPreview
        content={PIPELINE}
        label="Preview"
        problems={new Map([["gen", { errors: 0, warnings: 1, messages: ["Replace it"] }]])}
      />,
    );
    const canvas = await screen.findByRole("group", { name: "Preview" });
    expect(await within(canvas).findByText("gen")).toBeInTheDocument();
    expect(within(canvas).getByText("log")).toBeInTheDocument();
    expect(await within(canvas).findByLabelText(/1 warning/)).toBeInTheDocument();
  });

  it("ignores palette drops and drags over it", async () => {
    serveCatalog();
    renderWithQuery(<DefinitionPreview content={PIPELINE} label="Preview" />);
    const canvas = await screen.findByRole("group", { name: "Preview" });
    const data = { types: [STEP_MIME], getData: () => "log_rows", dropEffect: "none" };
    expect(fireEvent.dragOver(canvas, { dataTransfer: data })).toBe(true);
    fireEvent.drop(canvas, { dataTransfer: data });
    expect(within(canvas).getAllByText("log")).toHaveLength(1);
  });

  it("says why text that is no definition can't be drawn", () => {
    renderWithQuery(<DefinitionPreview content="just: text" label="Preview" />);
    expect(screen.getByRole("alert")).toBeInTheDocument();
  });
});
