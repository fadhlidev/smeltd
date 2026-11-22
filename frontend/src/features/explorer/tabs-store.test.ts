import { beforeEach, describe, expect, it } from "vitest";

import { useTabsStore } from "./tabs-store";

/** Current tabs and active one, for compact assertions. */
function state() {
  const { paths, active } = useTabsStore.getState();
  return { paths, active };
}

beforeEach(() => useTabsStore.setState({ paths: [], active: null }));

describe("useTabsStore", () => {
  it("opens tabs at the end and shows the last opened", () => {
    const { open } = useTabsStore.getState();
    open("a");
    open("b");
    expect(state()).toEqual({ paths: ["a", "b"], active: "b" });
  });

  it("re-opening shows the tab without duplicating it", () => {
    const { open } = useTabsStore.getState();
    open("a");
    open("b");
    open("a");
    expect(state()).toEqual({ paths: ["a", "b"], active: "a" });
  });

  it("closing the active tab shows its right neighbour, else its left one, else none", () => {
    useTabsStore.setState({ paths: ["a", "b", "c"], active: "b" });
    const { close } = useTabsStore.getState();
    close("b");
    expect(state()).toEqual({ paths: ["a", "c"], active: "c" });
    close("c");
    expect(state()).toEqual({ paths: ["a"], active: "a" });
    close("a");
    expect(state()).toEqual({ paths: [], active: null });
  });

  it("closing another tab keeps the active one; closing an unknown one changes nothing", () => {
    useTabsStore.setState({ paths: ["a", "b"], active: "b" });
    useTabsStore.getState().close("a");
    expect(state()).toEqual({ paths: ["b"], active: "b" });
    useTabsStore.getState().close("zzz");
    expect(state()).toEqual({ paths: ["b"], active: "b" });
  });

  it("follows a folder rename into every tab under it", () => {
    useTabsStore.setState({ paths: ["p/a.yaml", "q.yaml", "p/s/b.yaml"], active: "p/s/b.yaml" });
    useTabsStore.getState().moved("p", "r");
    expect(state()).toEqual({ paths: ["r/a.yaml", "q.yaml", "r/s/b.yaml"], active: "r/s/b.yaml" });
  });

  it("a rename with nothing open keeps no tab showing", () => {
    useTabsStore.getState().moved("p", "r");
    expect(state()).toEqual({ paths: [], active: null });
  });

  it("deleting a folder closes its tabs and shows the last one left", () => {
    useTabsStore.setState({ paths: ["q.yaml", "p/a.yaml", "x.yaml", "p/b.yaml"], active: "p/a.yaml" });
    useTabsStore.getState().removed("p");
    expect(state()).toEqual({ paths: ["q.yaml", "x.yaml"], active: "x.yaml" });
  });

  it("deleting something not showing keeps the active tab", () => {
    useTabsStore.setState({ paths: ["q.yaml", "p/a.yaml"], active: "q.yaml" });
    useTabsStore.getState().removed("p");
    expect(state()).toEqual({ paths: ["q.yaml"], active: "q.yaml" });
    useTabsStore.getState().removed("q.yaml");
    expect(state()).toEqual({ paths: [], active: null });
  });
});
