/**
 * The graph a definition file describes, as the canvas edits it, and the
 * pure operations on it. Every edit returns a new graph (never mutates), so
 * undo history can keep old ones as they are.
 */
import equal from "fast-deep-equal";

/** Which kind of definition: a Pipeline has nodes and links, a Workflow tasks and edges. */
export type GraphKind = "Pipeline" | "Workflow";

/** A position on the canvas, in flow coordinates. */
export type Point = { x: number; y: number };

/** One node or task: its id, its type and the whole entry as written in the file. */
export type Step = {
  /** Unique id; links refer to it. */
  id: string;
  /** Registry id of the implementation, the `type:` value. */
  type: string;
  /** The full step entry (id, type and config keys), used to copy it or write it out when new. */
  entry: Record<string, unknown>;
};

/** One link (pipeline) or edge (workflow) between two steps. */
export type GraphLink = {
  /** Source step id. */
  from: string;
  /** Target step id. */
  to: string;
  /** Named output port of the source (`port:`), or `null` for its main output. */
  port: string | null;
  /** Named info input of the target (`input:`), or `null` for its main input. */
  input: string | null;
  /** Every other key of the entry (`kind`, `when`), kept as written. */
  rest: Record<string, unknown>;
};

/** A definition's steps, the links between them and where each sits on the canvas. */
export type Graph = {
  /** Pipeline or Workflow. */
  kind: GraphKind;
  /** Steps in file order. */
  steps: Step[];
  /** Links in file order. */
  links: GraphLink[];
  /** Canvas position by step id; steps without one get a place from {@link positionOf}. */
  layout: Record<string, Point>;
  /** Sticky notes in file order (`notes:`); runs ignore them. */
  notes: Note[];
};

/** A sticky note: free text placed on the canvas, top-left corner at `at`. */
export type Note = { text: string; at: Point };

/** What a copy holds: some steps, the links among them and their positions. */
export type Clip = {
  steps: Step[];
  links: GraphLink[];
  layout: Record<string, Point>;
};

/** Gap between steps placed automatically, and the offset of a paste. */
const GRID = { x: 220, y: 120, paste: 40 };

/**
 * Keys of a step entry that belong to the step itself, not to its type's
 * config: the config form leaves them alone, since its schema doesn't list them.
 */
const STEP_KEYS: Record<GraphKind, readonly string[]> = {
  Pipeline: ["id", "type", "copies", "movement", "partition_by"],
  Workflow: ["id", "type", "for_each_record", "timeout", "retry"],
};

/** The config keys of `step` (its entry without {@link STEP_KEYS}), what the config form edits. */
export function configOf(kind: GraphKind, step: Step): Record<string, unknown> {
  const own = new Set(STEP_KEYS[kind]);
  return Object.fromEntries(Object.entries(step.entry).filter(([k]) => !own.has(k)));
}

/** `value` as JSON would carry it: `undefined` entries gone (a cleared input means "leave the key out"). */
function jsonOnly(value: Record<string, unknown>): Record<string, unknown> {
  return JSON.parse(JSON.stringify(value)) as Record<string, unknown>;
}

/**
 * Sets the config keys of step `id` to `config`, keeping its step keys
 * ({@link STEP_KEYS}) as they were; config keys can't overwrite them. Keys
 * keep their place in the entry, new ones go last, so the file diff stays small.
 * Returns `graph` itself when the step is missing or nothing changes, so a
 * no-op edit adds no undo step.
 */
export function setConfig(graph: Graph, id: string, config: Record<string, unknown>): Graph {
  const at = graph.steps.findIndex((s) => s.id === id);
  if (at < 0) return graph;
  const step = graph.steps[at];
  const own = new Set(STEP_KEYS[graph.kind]);
  const wanted = jsonOnly(config);
  const entry: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(step.entry)) {
    if (own.has(k)) entry[k] = v;
    else if (k in wanted) entry[k] = wanted[k];
  }
  for (const [k, v] of Object.entries(wanted)) if (!own.has(k) && !(k in entry)) entry[k] = v;
  if (equal(entry, step.entry)) return graph;
  const steps = [...graph.steps];
  steps[at] = { ...step, entry };
  return { ...graph, steps };
}

/**
 * Identity of a link: two links with the same ends, port, input and kind
 * are the same link (the engine refuses duplicates), so this keys edges.
 */
export function linkKey(link: GraphLink): string {
  const kind = typeof link.rest.kind === "string" ? link.rest.kind : "";
  return JSON.stringify([
    link.from,
    link.to,
    link.port ?? "",
    link.input ?? "",
    kind,
  ]);
}

/**
 * Where step `id` shows: its layout entry, else a place in a simple grid by
 * file order (four per row), so a file without `layout:` still reads left to right.
 */
export function positionOf(graph: Graph, id: string): Point {
  const placed = graph.layout[id];
  if (placed) return placed;
  const at = Math.max(
    0,
    graph.steps.findIndex((s) => s.id === id),
  );
  return { x: (at % 4) * GRID.x, y: Math.floor(at / 4) * GRID.y };
}

/** `base`, or `base_2`, `base_3`, … : the first that `taken` doesn't hold. */
export function freeId(base: string, taken: ReadonlySet<string>): string {
  if (!taken.has(base)) return base;
  let n = 2;
  while (taken.has(`${base}_${n}`)) n += 1;
  return `${base}_${n}`;
}

/** Adds a new step of `type` at `at`; its id is the type name, made unique. Returns the graph and the id. */
export function addStep(
  graph: Graph,
  type: string,
  at: Point,
): { graph: Graph; id: string } {
  const id = freeId(type, new Set(graph.steps.map((s) => s.id)));
  return {
    id,
    graph: {
      ...graph,
      steps: [...graph.steps, { id, type, entry: { id, type } }],
      layout: { ...graph.layout, [id]: at },
    },
  };
}

/** Whether `to` can already reach `from` along links, so linking `from` to `to` closes a circle. */
function reaches(links: GraphLink[], from: string, to: string): boolean {
  const seen = new Set<string>();
  const stack = [to];
  while (stack.length > 0) {
    const id = stack.pop() as string;
    if (id === from) return true;
    if (seen.has(id)) continue;
    seen.add(id);
    for (const l of links) if (l.from === id) stack.push(l.to);
  }
  return false;
}

/**
 * Why `link` can't be added, or `null` when it can: a step can't link to
 * itself, the same link can't exist twice, and pipeline records can't flow
 * in a circle (workflows may loop, e.g. to retry).
 */
export function linkProblem(graph: Graph, link: GraphLink): string | null {
  if (link.from === link.to) return "A step can't link to itself.";
  const key = linkKey(link);
  if (graph.links.some((l) => linkKey(l) === key))
    return "These steps are already linked.";
  if (graph.kind === "Pipeline" && reaches(graph.links, link.from, link.to)) {
    return "Records can't flow in a circle.";
  }
  return null;
}

/** Adds `link` when {@link linkProblem} allows it; otherwise returns `graph` unchanged. */
export function connect(graph: Graph, link: GraphLink): Graph {
  return linkProblem(graph, link) === null
    ? { ...graph, links: [...graph.links, link] }
    : graph;
}

/**
 * Removes the steps `ids` with their links and positions, and the links
 * whose keys are in `linkKeys`. Returns `graph` itself when nothing goes.
 */
export function remove(
  graph: Graph,
  ids: ReadonlySet<string>,
  linkKeys: ReadonlySet<string> = new Set(),
): Graph {
  const steps = graph.steps.filter((s) => !ids.has(s.id));
  const links = graph.links.filter(
    (l) => !ids.has(l.from) && !ids.has(l.to) && !linkKeys.has(linkKey(l)),
  );
  if (
    steps.length === graph.steps.length &&
    links.length === graph.links.length
  )
    return graph;
  const layout = Object.fromEntries(
    Object.entries(graph.layout).filter(([id]) => !ids.has(id)),
  );
  return { ...graph, steps, links, layout };
}

/** Sets the positions in `moved` (by step id), rounded to whole pixels so the file stays tidy. */
export function move(graph: Graph, moved: Record<string, Point>): Graph {
  const layout = { ...graph.layout };
  for (const [id, p] of Object.entries(moved))
    layout[id] = { x: Math.round(p.x), y: Math.round(p.y) };
  return { ...graph, layout };
}

/** Copies the steps `ids`, the links running between two of them, and where they sit. */
export function copy(graph: Graph, ids: ReadonlySet<string>): Clip {
  return {
    steps: graph.steps.filter((s) => ids.has(s.id)),
    links: graph.links.filter((l) => ids.has(l.from) && ids.has(l.to)),
    layout: Object.fromEntries(
      [...ids].map((id) => [id, positionOf(graph, id)]),
    ),
  };
}

/**
 * Pastes `clip` a little below-right of where it was copied from. Steps whose
 * id is taken get a fresh one, and the pasted links follow the new ids.
 * Returns the graph and the ids of the pasted steps (to select them).
 */
export function paste(
  graph: Graph,
  clip: Clip,
): { graph: Graph; ids: string[] } {
  const taken = new Set(graph.steps.map((s) => s.id));
  const renamed = new Map<string, string>();
  for (const s of clip.steps) {
    const id = freeId(s.id, taken);
    taken.add(id);
    renamed.set(s.id, id);
  }
  /** The pasted id of copied step `id`. */
  const at = (id: string) => renamed.get(id) as string;
  const steps = clip.steps.map((s) => ({
    ...s,
    id: at(s.id),
    entry: { ...s.entry, id: at(s.id) },
  }));
  const links = clip.links.map((l) => ({
    ...l,
    from: at(l.from),
    to: at(l.to),
  }));
  const layout = { ...graph.layout };
  for (const s of clip.steps) {
    const p = clip.layout[s.id] ?? { x: 0, y: 0 };
    layout[at(s.id)] = { x: p.x + GRID.paste, y: p.y + GRID.paste };
  }
  return {
    graph: {
      ...graph,
      steps: [...graph.steps, ...steps],
      links: [...graph.links, ...links],
      layout,
    },
    ids: steps.map((s) => s.id),
  };
}

/** Adds a note saying `text` at `at` (whole pixels); returns the graph and the new note's index. */
export function addNote(graph: Graph, text: string, at: Point): { graph: Graph; index: number } {
  const note = { text, at: { x: Math.round(at.x), y: Math.round(at.y) } };
  return { graph: { ...graph, notes: [...graph.notes, note] }, index: graph.notes.length };
}

/**
 * Changes note `index`: its text, its place (rounded to whole pixels), or
 * both. Returns `graph` itself when the note is missing or nothing changes,
 * so a no-op adds no undo step.
 */
export function editNote(graph: Graph, index: number, change: { text?: string; at?: Point }): Graph {
  const old = graph.notes[index];
  if (!old) return graph;
  const at = change.at ? { x: Math.round(change.at.x), y: Math.round(change.at.y) } : old.at;
  const note = { text: change.text ?? old.text, at };
  if (equal(note, old)) return graph;
  const notes = [...graph.notes];
  notes[index] = note;
  return { ...graph, notes };
}

/** Removes the notes at `indexes`; returns `graph` itself when none of them exists. */
export function removeNotes(graph: Graph, indexes: ReadonlySet<number>): Graph {
  const notes = graph.notes.filter((_, i) => !indexes.has(i));
  return notes.length === graph.notes.length ? graph : { ...graph, notes };
}
