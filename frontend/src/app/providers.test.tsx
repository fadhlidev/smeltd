import { useQueryClient } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { Providers } from "@/app/providers";

/** Test probe: renders whether a QueryClient is reachable from context. */
function Probe() {
  return <span>{useQueryClient() ? "has client" : "none"}</span>;
}

describe("Providers", () => {
  it("gives children a QueryClient", () => {
    render(
      <Providers>
        <Probe />
      </Providers>,
    );
    expect(screen.getByText("has client")).toBeInTheDocument();
  });
});
