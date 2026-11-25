import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

vi.mock("@/features/auth", () => ({ SignInPage: () => <p>sign in</p> }));

import LoginPage from "@/app/login/page";

describe("LoginPage", () => {
  it("shows the sign-in form", () => {
    render(<LoginPage />);
    expect(screen.getByText("sign in")).toBeInTheDocument();
  });
});
