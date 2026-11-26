import Image, { type ImageProps } from "next/image";

import { cn } from "@/lib/utils";

import logoDark from "./logo-dark.svg";
import logoLight from "./logo-light.svg";
import symbolDark from "./symbol-dark.svg";
import symbolLight from "./symbol-light.svg";

/** Props shared by the brand marks. */
type MarkProps = {
  /** Accessible name; empty marks the image decorative (text next to it already names it). */
  alt?: string;
  className?: string;
};

/**
 * Renders the light-mode and dark-mode artwork of one mark side by side and
 * lets the `.dark` class pick, so the right one shows on the first paint
 * without waiting for next-themes to hydrate.
 */
function Themed({
  light,
  dark,
  width,
  height,
  alt,
  className,
}: Required<Pick<MarkProps, "alt">> &
  MarkProps & { light: ImageProps["src"]; dark: ImageProps["src"]; width: number; height: number }) {
  const common = { width, height, unoptimized: true, draggable: false } as const;
  return (
    <>
      <Image src={light} alt={alt} {...common} className={cn("dark:hidden", className)} />
      <Image src={dark} alt={alt} {...common} className={cn("hidden dark:block", className)} />
    </>
  );
}

/** The square smeltd symbol (the vessel and its molten stream), `size` px wide. */
export function BrandSymbol({ size = 32, alt = "smeltd", className }: MarkProps & { size?: number }) {
  return (
    <Themed light={symbolLight} dark={symbolDark} width={size} height={size} alt={alt} className={className} />
  );
}

/** The horizontal smeltd logo (symbol plus wordmark), `height` px tall. */
export function BrandLogo({ height = 48, alt = "smeltd", className }: MarkProps & { height?: number }) {
  return (
    <Themed light={logoLight} dark={logoDark} width={height * 3} height={height} alt={alt} className={className} />
  );
}
