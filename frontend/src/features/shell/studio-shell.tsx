import type { ReactNode } from "react";

import { SidebarInset, SidebarProvider, SidebarTrigger } from "@/components/ui/sidebar";

import { AppSidebar } from "./app-sidebar";
import { CommandPalette } from "./command-palette";

/**
 * The frame around every Studio page: sidebar on the left, a top bar with the
 * sidebar toggle and the page's title and primary action, content below.
 * The command palette (⌘K) is mounted here so it works on every page.
 */
export function StudioShell({ sidebarFooter, children }: { sidebarFooter?: ReactNode; children: ReactNode }) {
  return (
    <SidebarProvider className="h-svh overflow-hidden">
      <AppSidebar footer={sidebarFooter} />
      <SidebarInset className="min-h-0 overflow-hidden">{children}</SidebarInset>
      <CommandPalette />
    </SidebarProvider>
  );
}

/** A page's top bar: sidebar toggle, title, and the one primary action on the right. */
export function PageHeader({ title, action }: { title: string; action?: ReactNode }) {
  return (
    <header className="flex h-14 shrink-0 items-center gap-2 border-b px-4">
      <SidebarTrigger aria-label="Toggle sidebar" />
      <h1 className="text-base font-semibold">{title}</h1>
      {action ? <div className="ml-auto">{action}</div> : null}
    </header>
  );
}
