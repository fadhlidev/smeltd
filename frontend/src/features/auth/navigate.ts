/**
 * Full-page navigation, kept in its own module so tests can replace it
 * (jsdom can't navigate). A full load after signing in or out drops every
 * cached answer of the previous user.
 */
export function go(url: string): void {
  window.location.assign(url);
}

/** Sign-in page URL that comes back to the current page afterwards. */
export function signInUrl(here = window.location.pathname + window.location.search): string {
  return here === "/" || here.startsWith("/login") ? "/login" : `/login?next=${encodeURIComponent(here)}`;
}

/**
 * Where to go after signing in: `next` when it is a path on this site,
 * else the project list (an open redirect would let a link send the user
 * elsewhere after a real sign-in).
 */
export function safeNext(next: string | null): string {
  return next && next.startsWith("/") && !next.startsWith("//") && !next.startsWith("/\\") ? next : "/projects";
}
