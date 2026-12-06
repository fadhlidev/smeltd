import {
  Activity,
  Bell,
  CalendarClock,
  FolderKanban,
  Play,
  Plug,
  Puzzle,
  Settings,
  ShieldCheck,
  type LucideIcon,
} from "lucide-react";

/** One sidebar destination: where it goes, what it is called, its icon. */
export type NavItem = { href: string; label: string; icon: LucideIcon };

/** Studio's top-level areas, in sidebar order. */
export const NAV_ITEMS: readonly NavItem[] = [
  { href: "/projects", label: "Projects", icon: FolderKanban },
  { href: "/runs", label: "Runs", icon: Play },
  { href: "/ops", label: "Ops", icon: Activity },
  { href: "/quality", label: "Quality", icon: ShieldCheck },
  { href: "/schedules", label: "Schedules", icon: CalendarClock },
  { href: "/notifications", label: "Notifications", icon: Bell },
  { href: "/connections", label: "Connections", icon: Plug },
  { href: "/plugins", label: "Plugins", icon: Puzzle },
  { href: "/settings", label: "Settings", icon: Settings },
];

/**
 * True when `pathname` is the item's page or one below it (`/runs/42` keeps
 * Runs highlighted), but not a sibling that only shares a prefix (`/runsx`).
 */
export function isActive(pathname: string, href: string): boolean {
  return pathname === href || pathname.startsWith(`${href}/`);
}
