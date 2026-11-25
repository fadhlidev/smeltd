import { screen, waitFor } from "@testing-library/react";
import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { Can } from "./can";

startMswServer();

describe("Can", () => {
  it("shows to strong enough roles only", async () => {
    server.use(http.get(`${API}/auth/me`, () => HttpResponse.json({ enabled: true, user: "v", role: "editor" })));
    renderWithQuery(
      <>
        <Can need="editor">
          <span>edit</span>
        </Can>
        <Can need="admin">
          <span>secrets</span>
        </Can>
      </>,
    );
    // Shown while the role is unknown, then follows it.
    expect(screen.getByText("secrets")).toBeInTheDocument();
    await waitFor(() => expect(screen.queryByText("secrets")).not.toBeInTheDocument());
    expect(screen.getByText("edit")).toBeInTheDocument();
  });
});
