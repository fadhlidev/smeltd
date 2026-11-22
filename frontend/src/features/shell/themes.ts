import { Monitor, Moon, Sun, type LucideIcon } from "lucide-react";

/** One theme choice: the next-themes value, its label and icon. */
export type ThemeOption = { value: "light" | "dark" | "system"; label: string; icon: LucideIcon };

/** Theme choices, in menu order. */
export const THEMES: readonly ThemeOption[] = [
  { value: "light", label: "Light", icon: Sun },
  { value: "dark", label: "Dark", icon: Moon },
  { value: "system", label: "System", icon: Monitor },
];
