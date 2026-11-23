import { fireEvent, render, screen } from "@testing-library/react";
import type { NodeProps } from "@xyflow/react";
import { describe, expect, it, vi } from "vitest";

import type { NoteNode } from "./flow";
import { NoteNodeView } from "./note-node";

/** Renders a note saying `text`; returns the text-edit spy. */
function show(text: string) {
  const onText = vi.fn();
  const props = { data: { text, onText }, selected: false } as unknown as NodeProps<NoteNode>;
  const view = render(<NoteNodeView {...props} />);
  return { onText, view };
}

describe("NoteNodeView", () => {
  it("shows the text, or a hint when empty", () => {
    show("line one\nline two");
    expect(screen.getByText(/line one/)).toBeInTheDocument();
    show("");
    expect(screen.getByText("Double-click to write a note")).toBeInTheDocument();
  });

  it("edits on double-click and keeps the text on blur", () => {
    const { onText } = show("old");
    fireEvent.doubleClick(screen.getByText("old"));
    const box = screen.getByRole("textbox", { name: "Note text" });
    fireEvent.change(box, { target: { value: "new" } });
    fireEvent.blur(box);
    expect(onText).toHaveBeenCalledWith("new");
    expect(screen.queryByRole("textbox")).toBeNull();
  });

  it("starts on Enter, drops the edit on Escape, keeps it on Ctrl+Enter", () => {
    const { onText, view } = show("old");
    fireEvent.keyDown(view.container.firstChild as Element, { key: "Enter" });
    fireEvent.change(screen.getByRole("textbox"), { target: { value: "lost" } });
    fireEvent.keyDown(screen.getByRole("textbox"), { key: "Escape" });
    expect(onText).not.toHaveBeenCalled();
    fireEvent.keyDown(view.container.firstChild as Element, { key: "x" });
    expect(screen.queryByRole("textbox")).toBeNull();
    fireEvent.doubleClick(screen.getByText("old"));
    fireEvent.change(screen.getByRole("textbox"), { target: { value: "kept" } });
    fireEvent.keyDown(screen.getByRole("textbox"), { key: "Enter", ctrlKey: true });
    expect(onText).toHaveBeenCalledWith("kept");
  });
});
