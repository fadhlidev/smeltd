import type { Me, Role } from "./api";

/** Roles from weakest to strongest; each may do all the weaker ones may. */
const RANK: Record<Role, number> = { viewer: 0, editor: 1, admin: 2 };

/** True when `role` may do what `need` may. */
export function allows(role: Role, need: Role): boolean {
  return RANK[role] >= RANK[need];
}

/**
 * True when `me` may do what `need` may. Before `me` is known (or when it
 * can't be fetched) the answer is yes: the backend still refuses what isn't
 * allowed, and hiding everything on a slow answer would flicker.
 */
export function meAllows(me: Me | undefined, need: Role): boolean {
  return me === undefined || allows(me.role, need);
}
