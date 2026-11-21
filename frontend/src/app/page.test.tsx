import { describe, expect, it, vi } from "vitest";

const redirect = vi.hoisted(() => vi.fn());
vi.mock("next/navigation", () => ({ redirect }));

import Home from "@/app/page";

describe("Home", () => {
  it("opens the project list", () => {
    Home();
    expect(redirect).toHaveBeenCalledWith("/projects");
  });
});
