"use client";

import { useQuery } from "@tanstack/react-query";
import type { ReactNode } from "react";

import { type Role, meQuery } from "./api";
import { meAllows } from "./roles";

/** True when the signed-in user may do what `need` may (see {@link meAllows}). */
export function useAllows(need: Role): boolean {
  const { data } = useQuery(meQuery);
  return meAllows(data, need);
}

/** Shows `children` only to users with at least role `need` (e.g. edit buttons to editors). */
export function Can({ need, children }: { need: Role; children: ReactNode }) {
  return useAllows(need) ? children : null;
}
