/**
 * Canvas test helpers: a sample catalog served over msw, a sample pipeline
 * file, and the jsdom shims the canvas library needs to draw (it measures
 * nodes before it shows them; jsdom has no layout).
 */
import { HttpResponse, http } from "msw";

import { API, server } from "@/test/msw";

import type { CatalogEntry } from "./catalog";

/** A catalog entry of `type` in `category_label`, with harmless defaults. */
export function entry(type: string, category_label: string, extra: Partial<CatalogEntry> = {}): CatalogEntry {
  return {
    type,
    category: "transform",
    category_label,
    summary: `Does ${type}.`,
    description: `Does ${type}.`,
    example: "",
    icon: "box",
    inputs: [],
    outputs: [],
    kind: "node",
    single_copy: false,
    config_schema: {},
    ...extra,
  };
}

/** The node catalog the tests serve. */
export const NODES: CatalogEntry[] = [
  entry("generate_rows", "Input", { icon: "list-plus" }),
  entry("filter_rows", "Flow", { icon: "filter", outputs: ["true", "false"] }),
  entry("stream_lookup", "Lookup", { inputs: ["lookup"] }),
  entry("log_rows", "Output", { icon: "not-a-lucide-icon" }),
];

/**
 * Serves {@link NODES} at `GET /nodes`, `tasks` at `GET /tasks`, and a
 * clean check at `POST /validate` (the editor checks every text it holds),
 * and no connections at `GET /connections` (the properties panel lists them).
 */
export function serveCatalog(tasks: CatalogEntry[] = [entry("run_pipeline", "General", { kind: "task" })]) {
  server.use(
    http.get(`${API}/nodes`, () => HttpResponse.json(NODES)),
    http.get(`${API}/tasks`, () => HttpResponse.json(tasks)),
    http.post(`${API}/validate`, () => HttpResponse.json({ valid: true, name: "hello", issues: [] })),
    http.get(`${API}/connections`, () => HttpResponse.json({ connections: [] })),
    http.get(`${API}/storages`, () => HttpResponse.json({ storages: [] })),
  );
}

/** A pipeline file with a comment, two nodes and one link. */
export const PIPELINE = `apiVersion: smeltd/v1
kind: Pipeline
name: hello
# the nodes
nodes:
  - id: gen
    type: generate_rows
    rows: 3
  - id: log
    type: log_rows
links:
  - { from: gen, to: log }
layout:
  gen: [0, 0]
  log: [240, 0]
`;

/** Resize observer that reports each watched element once, so the canvas measures its nodes. */
class MeasuringResizeObserver {
  /** Called with the observed elements. */
  private readonly callback: ResizeObserverCallback;

  /** Keeps `callback` for {@link observe}. */
  constructor(callback: ResizeObserverCallback) {
    this.callback = callback;
  }

  /** Reports `target` on the next tick. */
  observe(target: Element) {
    setTimeout(() => this.callback([{ target } as ResizeObserverEntry], this as unknown as ResizeObserver), 0);
  }

  /** Nothing to stop. */
  unobserve() {}

  /** Nothing to stop. */
  disconnect() {}
}

/** Minimal `DOMMatrixReadOnly`: only the scale the canvas reads from the viewport transform. */
class ScaleMatrix {
  /** Vertical scale. */
  m22: number;

  /** Reads the scale out of a CSS `transform` value. */
  constructor(transform?: string) {
    const scale = transform?.match(/scale\(([0-9.]+)\)/)?.[1];
    this.m22 = scale === undefined ? 1 : Number(scale);
  }
}

/**
 * Gives jsdom what the canvas library needs to render nodes and edges:
 * resize reports, a viewport matrix, element sizes and `getBBox`. Same
 * shim as the library's testing guide recommends.
 */
export function mockCanvasLayout() {
  globalThis.ResizeObserver = MeasuringResizeObserver as unknown as typeof ResizeObserver;
  (globalThis as { DOMMatrixReadOnly?: unknown }).DOMMatrixReadOnly = ScaleMatrix;
  Object.defineProperties(HTMLElement.prototype, {
    offsetHeight: { configurable: true, get: () => 40 },
    offsetWidth: { configurable: true, get: () => 150 },
  });
  (SVGElement.prototype as unknown as { getBBox: () => DOMRect }).getBBox = () => ({ x: 0, y: 0, width: 0, height: 0 }) as DOMRect;
}
