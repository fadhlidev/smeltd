"use client";

import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect } from "react";

import { Skeleton } from "@/components/ui/skeleton";
import { http } from "@/lib/smeltd/http";

import { meQuery, statusOf } from "./api";
import { go, signInUrl } from "./navigate";
import { redirectOnUnauthorized } from "./redirect";

/**
 * Guards every Studio page: asks who is signed in first and sends to the
 * sign-in page on 401, here and on any later API answer. Without users
 * (sign-in off), or when the backend can't be reached, the pages show as
 * usual (the status badge tells it is offline).
 */
export function AuthGate({ children }: { children: ReactNode }) {
  const me = useQuery(meQuery);
  const unauthorized = statusOf(me.error) === 401;

  useEffect(() => redirectOnUnauthorized(http), []);
  useEffect(() => {
    if (unauthorized) go(signInUrl());
  }, [unauthorized]);

  if (me.isPending || unauthorized) {
    return (
      <div aria-busy="true" aria-label="Signing in" className="flex flex-1 flex-col gap-3 p-4">
        <Skeleton className="h-8 w-48" />
        <Skeleton className="h-32 w-full" />
      </div>
    );
  }
  return children;
}
