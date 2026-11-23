/**
 * Canvas ⇄ YAML: reads a definition file into a {@link Graph} and writes a
 * changed graph back into the same text. The file stays the source of truth,
 * so writing edits the parsed document in place: comments, key order and the
 * entries the canvas didn't touch come out as they were.
 */
import equal from "fast-deep-equal";
import {
  type Document,
  isMap,
  isNode,
  isScalar,
  isSeq,
  parseDocument,
  type YAMLMap,
  type YAMLSeq,
} from "yaml";

import type { Graph, GraphKind, GraphLink, Note, Point, Step } from "./graph";
import { linkKey } from "./graph";

/** Keys of a pipeline vs a workflow: its steps, its links. */
const KEYS: Record<GraphKind, { steps: string; links: string }> = {
  Pipeline: { steps: "nodes", links: "links" },
  Workflow: { steps: "tasks", links: "edges" },
};

/** Either the graph a file describes, or why the canvas can't show it. */
export type ParsedGraph = { graph: Graph } | { error: string };

/** A plain object, not an array or null. */
function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/** `v` when it is a non-empty string, else `null`. */
function text(v: unknown): string | null {
  return typeof v === "string" && v !== "" ? v : null;
}

/** Reads one `nodes:`/`tasks:` entry; entries without an id or type can't be drawn. */
function readStep(entry: unknown): Step | null {
  if (!isRecord(entry)) return null;
  const id = text(entry.id);
  const type = text(entry.type);
  return id && type ? { id, type, entry } : null;
}

/** Reads one `links:`/`edges:` entry; entries without both ends can't be drawn. */
function readLink(entry: unknown): GraphLink | null {
  if (!isRecord(entry)) return null;
  const { from, to, port, input, ...rest } = entry;
  const a = text(from);
  const b = text(to);
  return a && b
    ? { from: a, to: b, port: text(port), input: text(input), rest }
    : null;
}

/** Reads `layout:` (id → `[x, y]`), skipping entries that aren't two numbers. */
function readLayout(raw: unknown): Record<string, Point> {
  const layout: Record<string, Point> = {};
  if (!isRecord(raw)) return layout;
  for (const [id, p] of Object.entries(raw)) {
    if (
      Array.isArray(p) &&
      p.length === 2 &&
      typeof p[0] === "number" &&
      typeof p[1] === "number"
    ) {
      layout[id] = { x: p[0], y: p[1] };
    }
  }
  return layout;
}

/** Reads `notes:` (`{ text, at: [x, y] }` each), skipping entries without a string text and two numbers. */
function readNotes(raw: unknown): Note[] {
  if (!Array.isArray(raw)) return [];
  return raw.flatMap((n: unknown) => {
    if (!isRecord(n) || typeof n.text !== "string") return [];
    const at = readLayout({ at: n.at }).at;
    return at ? [{ text: n.text, at }] : [];
  });
}

/**
 * Parses definition `source` into the graph the canvas draws. Fails with a
 * message when the text isn't YAML or isn't a Pipeline or Workflow; deeper
 * checks are the engine's (`/validate`), so odd entries are skipped, not refused.
 */
export function parseGraph(source: string): ParsedGraph {
  const doc = parseDocument(source);
  if (doc.errors.length > 0)
    return { error: `The YAML can't be read: ${doc.errors[0].message}` };
  const root: unknown = doc.toJS();
  const kind = isRecord(root) ? root.kind : undefined;
  if (!isRecord(root) || (kind !== "Pipeline" && kind !== "Workflow")) {
    return {
      error:
        "This file isn't a Pipeline or Workflow (its `kind:` says neither).",
    };
  }
  const keys = KEYS[kind];
  /** `v` when it is a list, else none. */
  const list = (v: unknown) => (Array.isArray(v) ? v : []);
  return {
    graph: {
      kind,
      steps: list(root[keys.steps])
        .map(readStep)
        .filter((s): s is Step => s !== null),
      links: list(root[keys.links])
        .map(readLink)
        .filter((l): l is GraphLink => l !== null),
      layout: readLayout(root.layout),
      notes: readNotes(root.notes),
    },
  };
}

/** The sequence under `key`, created (block style) when missing or not a sequence. */
function seqAt(doc: Document, key: string): YAMLSeq {
  const node = doc.get(key, true);
  if (isSeq(node)) return node;
  const seq = doc.createNode([]) as YAMLSeq;
  doc.set(key, seq);
  return seq;
}

/**
 * Sets `seq`'s entries. An empty list is written `[]`; a list that was
 * empty and now isn't becomes a block list, which reads better than
 * `[ { … }, { … } ]` on one line.
 */
function fill(seq: YAMLSeq, items: unknown[]): void {
  if (items.length === 0) seq.flow = true;
  else if (seq.items.length === 0) seq.flow = false;
  seq.items = items;
}

/** Plain value of a sequence item or map value (a parsed node of any kind, or a raw value). */
function plain(item: unknown): unknown {
  return isNode(item) ? item.toJSON() : item;
}

/**
 * Makes the step entry `item` hold `entry`, in place: keys with an equal
 * value keep their node (and comments), changed ones get a new value, gone
 * ones are dropped, new ones go last. A flow-style entry (`{ id: a }`) that
 * gains a nested value turns block style, so it stays readable.
 */
function syncEntry(doc: Document, item: unknown, entry: Record<string, unknown>): unknown {
  if (!isMap(item)) return doc.createNode(entry);
  const map = item as YAMLMap;
  if (equal(map.toJSON(), entry)) return map;
  for (const key of Object.keys(map.toJSON() as Record<string, unknown>))
    if (!(key in entry)) map.delete(key);
  for (const [key, value] of Object.entries(entry)) {
    const old = map.get(key, true);
    if (equal(plain(old), value)) continue;
    // A scalar staying a scalar keeps its node, so a comment after it stays too.
    if (isScalar(old) && (value === null || typeof value !== "object")) old.value = value;
    else map.set(key, doc.createNode(value));
  }
  if (map.flow && Object.values(entry).some((v) => typeof v === "object" && v !== null)) map.flow = false;
  return map;
}

/** Writes a link back as its entry: `from`, `to`, then `port`/`input` when set, then the rest. */
function linkEntry(link: GraphLink): Record<string, unknown> {
  return {
    from: link.from,
    to: link.to,
    ...(link.port === null ? {} : { port: link.port }),
    ...(link.input === null ? {} : { input: link.input }),
    ...link.rest,
  };
}

/**
 * The entries of a list after an edit: `wanted` keys in that order, each
 * the existing item when the list had one (first wins, so its comments
 * stay) or a new one from `create`. Items `keyOf` can't read (no id, no
 * ends) are the engine's to report, so they stay, right after the item
 * that preceded them.
 */
function arrange<T>(
  items: T[],
  wanted: string[],
  keyOf: (item: T) => string | null,
  create: (key: string) => T,
): T[] {
  const rank = new Map(wanted.map((k, i) => [k, i]));
  const found = new Map<string, T>();
  const loose = new Map<number, T[]>();
  let last = -1;
  for (const item of items) {
    const key = keyOf(item);
    if (key === null) loose.set(last, [...(loose.get(last) ?? []), item]);
    else if (rank.has(key) && !found.has(key)) {
      found.set(key, item);
      last = rank.get(key) as number;
    }
  }
  const out = [...(loose.get(-1) ?? [])];
  wanted.forEach((key, i) =>
    out.push(found.get(key) ?? create(key), ...(loose.get(i) ?? [])),
  );
  return out;
}

/**
 * Writes `graph` into definition `source` and returns the new text, in the
 * graph's order. Steps and links that still exist keep their written form
 * (comments included); gone ones are dropped, new ones added (links in flow
 * style, like `smeltd init` writes them). `layout:` holds one `[x, y]` per
 * step, in step order; a position that didn't change keeps its node (and
 * so its comment).
 * A graph equal to the one `source` holds gives `source` back byte for byte
 * (rewriting would still respace flow lists, `[0, 0]` → `[ 0, 0 ]`).
 */
export function writeGraph(source: string, graph: Graph): string {
  const current = parseGraph(source);
  if ("graph" in current && equal(current.graph, graph)) return source;
  const doc = parseDocument(source);
  const keys = KEYS[graph.kind];

  const steps = seqAt(doc, keys.steps);
  const byId = new Map(graph.steps.map((s) => [s.id, s]));
  fill(
    steps,
    arrange(
      steps.items,
      graph.steps.map((s) => s.id),
      (item) => readStep(plain(item))?.id ?? null,
      (id) => doc.createNode((byId.get(id) as Step).entry),
    ).map((item) => {
      const id = readStep(plain(item))?.id;
      const step = id === undefined ? undefined : byId.get(id);
      return step ? syncEntry(doc, item, step.entry) : item;
    }),
  );
  const links = seqAt(doc, keys.links);
  const byKey = new Map(graph.links.map((l) => [linkKey(l), l]));
  fill(
    links,
    arrange(
      links.items,
      [...byKey.keys()],
      (item) => {
        const link = readLink(plain(item));
        return link === null ? null : linkKey(link);
      },
      (key) =>
        doc.createNode(linkEntry(byKey.get(key) as GraphLink), { flow: true }),
    ),
  );

  const old = doc.get("layout", true);
  const layout = doc.createNode({}) as YAMLMap;
  for (const s of graph.steps) {
    const p = graph.layout[s.id];
    if (!p) continue;
    const at = [Math.round(p.x), Math.round(p.y)];
    const was = isMap(old) ? old.get(s.id, true) : undefined;
    layout.set(s.id, equal(plain(was), at) ? was : doc.createNode(at, { flow: true }));
  }
  if (layout.items.length > 0) doc.set("layout", layout);
  else doc.delete("layout");
  writeNotes(doc, graph.notes);
  return doc.toString();
}

/**
 * Writes `notes:` in place: a note that didn't change keeps its node (and
 * comments), a changed one has its keys updated, new ones are added. No
 * notes means no `notes:` key. Notes are matched by position in the list,
 * since they have no id.
 */
function writeNotes(doc: Document, notes: readonly Note[]): void {
  if (notes.length === 0) {
    doc.delete("notes");
    return;
  }
  const seq = seqAt(doc, "notes");
  const items = notes.map((n, i) => {
    const entry = { text: n.text, at: [Math.round(n.at.x), Math.round(n.at.y)] };
    const old: unknown = seq.items[i];
    if (!isMap(old)) return doc.createNode(entry, { flow: false });
    const map = old as YAMLMap;
    if (equal(map.toJSON(), entry)) return map;
    const text = map.get("text", true);
    if (isScalar(text)) text.value = entry.text;
    else map.set("text", entry.text);
    if (!equal(plain(map.get("at", true)), entry.at)) map.set("at", doc.createNode(entry.at, { flow: true }));
    return map;
  });
  for (const item of items)
    if (isMap(item)) {
      const at = item.get("at", true);
      if (isSeq(at)) at.flow = true;
    }
  fill(seq, items);
}
