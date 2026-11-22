/**
 * Pure helpers for project-relative paths (`pipelines/daily.pipeline.yaml`),
 * the form the file API uses. The root of the tree has the id {@link ROOT_ID}.
 */

/** Id of the invisible root folder of the tree; never a real path. */
export const ROOT_ID = "/";

/** Folder holding `path`, or {@link ROOT_ID} for a top-level entry. */
export function parentPath(path: string): string {
  const cut = path.lastIndexOf("/");
  return cut < 0 ? ROOT_ID : path.slice(0, cut);
}

/** Last part of `path` (`daily.pipeline.yaml`). */
export function baseName(path: string): string {
  return path.slice(path.lastIndexOf("/") + 1);
}

/** `name` inside folder `parent` (the root adds no prefix). */
export function joinPath(parent: string, name: string): string {
  return parent === ROOT_ID ? name : `${parent}/${name}`;
}

/** True when `path` is `prefix` itself or lies inside the folder `prefix`. */
export function isUnder(path: string, prefix: string): boolean {
  return path === prefix || path.startsWith(`${prefix}/`);
}

/** Where `path` ends up after `from` moved to `to`; unchanged when not under `from`. */
export function movedPath(path: string, from: string, to: string): string {
  return isUnder(path, from) ? to + path.slice(from.length) : path;
}

/** URL of `path` under `/files`, each part encoded but the slashes kept. */
export function filesUrl(path: string): string {
  return `/files/${path.split("/").map(encodeURIComponent).join("/")}`;
}

/**
 * Why the API would refuse `path`, or `null` when it is fine. Mirrors the
 * server's rules so the form can say so before sending: relative, one `/`
 * between names, no backslash, colon or NUL, no part starting with `.`.
 */
export function checkPath(path: string): string | null {
  if (!path) return "Enter a path.";
  if (/[\\:\0]/.test(path)) return "Use / between folders; no backslash, colon or NUL.";
  for (const part of path.split("/")) {
    if (!part) return "Write the path relative to the project, with one / between names.";
    if (part.startsWith(".")) return "Names can't start with a dot.";
  }
  return null;
}

/** What a rename to `value` asks for: the new path, why it can't be, or `null` for no change. */
export type RenameOutcome = { to: string } | { error: string } | null;

/**
 * Turns the name typed for `path` into its new path. Blank or unchanged
 * names mean "no change"; a name the API would refuse comes back as an error.
 */
export function renameTarget(path: string, value: string): RenameOutcome {
  const name = value.trim();
  if (!name || name === baseName(path)) return null;
  const error = checkName(name);
  return error ? { error } : { to: joinPath(parentPath(path), name) };
}

/** Like {@link checkPath} for one name, which also can't contain `/`. */
export function checkName(name: string): string | null {
  return name.includes("/") ? "A name can't contain /." : checkPath(name);
}
