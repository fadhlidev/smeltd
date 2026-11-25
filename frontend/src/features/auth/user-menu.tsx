"use client";

import { useQuery } from "@tanstack/react-query";
import { LogOut, UserRound } from "lucide-react";
import { toast } from "sonner";

import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { SidebarMenu, SidebarMenuButton, SidebarMenuItem } from "@/components/ui/sidebar";
import { errorMessage } from "@/lib/smeltd/http";

import { meQuery, signOut } from "./api";
import { go } from "./navigate";

/**
 * Sidebar button naming the signed-in user and role, with "Sign out".
 * Renders nothing while sign-in is off (no users) or unknown.
 */
export function UserMenu() {
  const { data: me } = useQuery(meQuery);
  if (!me?.enabled || !me.user) return null;

  /** Ends the session, then reloads on the sign-in page. */
  const leave = async () => {
    try {
      await signOut();
      go("/login");
    } catch (err) {
      toast.error(`Could not sign out: ${errorMessage(err)}`);
    }
  };

  return (
    <SidebarMenu>
      <SidebarMenuItem>
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <SidebarMenuButton tooltip={me.user} aria-label="Account">
          <UserRound />
          <span className="truncate">{me.user}</span>
          <span className="ml-auto text-xs text-muted-foreground">{me.role}</span>
        </SidebarMenuButton>
      </DropdownMenuTrigger>
      <DropdownMenuContent side="right" align="end">
        <DropdownMenuLabel>
          {me.user} ({me.role})
        </DropdownMenuLabel>
        <DropdownMenuSeparator />
        <DropdownMenuItem onSelect={() => void leave()}>
          <LogOut />
          Sign out
        </DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
      </SidebarMenuItem>
    </SidebarMenu>
  );
}
