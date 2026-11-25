import { signIn, signOut } from "@/lib/smeltd/session";

/**
 * `POST /api/session`: signs Studio in with `{ user, password }`, keeping
 * the session token in an `httpOnly` cookie the proxy turns into a bearer
 * token. `DELETE /api/session`: signs out.
 */
export async function POST(req: Request) {
  return signIn(req);
}

/** Signs out and removes the session cookie (see {@link POST}). */
export async function DELETE(req: Request) {
  return signOut(req);
}
