import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { BrandLogo, BrandSymbol } from "./index";
import logoDark from "./logo-dark.svg";
import logoLight from "./logo-light.svg";
import symbolDark from "./symbol-dark.svg";
import symbolLight from "./symbol-light.svg";

/** URL an imported image resolves to (a string here, an object in Next builds). */
const url = (img: string | { src: string }) => (typeof img === "string" ? img : img.src);

describe("BrandSymbol", () => {
  it("renders a light and a dark variant, each shown in its own mode", () => {
    render(<BrandSymbol size={24} className="extra" />);
    const [light, dark] = screen.getAllByAltText("smeltd");
    expect(light).toHaveClass("dark:hidden", "extra");
    expect(dark).toHaveClass("hidden", "dark:block", "extra");
    expect(light).toHaveAttribute("src", url(symbolLight));
    expect(dark).toHaveAttribute("src", url(symbolDark));
    expect(light).toHaveAttribute("width", "24");
    expect(light).toHaveAttribute("height", "24");
  });

  it("is decorative with an empty alt", () => {
    const { container } = render(<BrandSymbol alt="" />);
    expect(screen.queryByRole("img")).toBeNull();
    expect(container.querySelectorAll("img")).toHaveLength(2);
  });
});

describe("BrandLogo", () => {
  it("keeps the 3:1 artwork ratio", () => {
    render(<BrandLogo height={40} />);
    const [light, dark] = screen.getAllByRole("img", { name: "smeltd" });
    expect(light).toHaveAttribute("width", "120");
    expect(light).toHaveAttribute("height", "40");
    expect(light).toHaveAttribute("src", url(logoLight));
    expect(dark).toHaveAttribute("src", url(logoDark));
  });

  it("defaults to 48 px tall", () => {
    render(<BrandLogo />);
    expect(screen.getAllByRole("img")[0]).toHaveAttribute("height", "48");
  });
});
