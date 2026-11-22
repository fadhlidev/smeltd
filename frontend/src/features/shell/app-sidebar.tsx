"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import type { ReactNode } from "react";

import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarRail,
} from "@/components/ui/sidebar";

import { NAV_ITEMS, isActive } from "./nav";
import { PaletteButton } from "./palette-button";
import { ThemeMenu } from "./theme-menu";

/**
 * Studio's left navigation: product name, search (the command palette), the
 * top-level areas (current one highlighted), then the theme menu and a footer
 * slot (the engine status). Collapses to icons.
 */
export function AppSidebar({ footer }: { footer?: ReactNode }) {
  const pathname = usePathname();
  return (
    <Sidebar collapsible="icon">
      <SidebarHeader>
        <SidebarMenu>
          <SidebarMenuItem>
            <SidebarMenuButton asChild size="lg" tooltip="Smeltd Studio">
              <Link href="/projects">
                <span className="flex size-8 items-center justify-center rounded-md bg-primary font-semibold text-primary-foreground">
                  S
                </span>
                <span className="font-semibold">Smeltd Studio</span>
              </Link>
            </SidebarMenuButton>
          </SidebarMenuItem>
          <SidebarMenuItem>
            <PaletteButton />
          </SidebarMenuItem>
        </SidebarMenu>
      </SidebarHeader>
      <SidebarContent>
        <SidebarGroup>
          <SidebarGroupContent>
            <SidebarMenu>
              {NAV_ITEMS.map(({ href, label, icon: Icon }) => (
                <SidebarMenuItem key={href}>
                  <SidebarMenuButton asChild isActive={isActive(pathname, href)} tooltip={label}>
                    <Link href={href}>
                      <Icon />
                      <span>{label}</span>
                    </Link>
                  </SidebarMenuButton>
                </SidebarMenuItem>
              ))}
            </SidebarMenu>
          </SidebarGroupContent>
        </SidebarGroup>
      </SidebarContent>
      <SidebarFooter>
        <SidebarMenu>
          <SidebarMenuItem>
            <ThemeMenu />
          </SidebarMenuItem>
        </SidebarMenu>
        {footer}
      </SidebarFooter>
      <SidebarRail />
    </Sidebar>
  );
}
