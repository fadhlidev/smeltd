<!-- BEGIN:nextjs-agent-rules -->

## This is NOT the Next.js you know

This version has breaking changes — APIs, conventions, and file structure may all differ from your training data. Read the relevant guide in `node_modules/next/dist/docs/` (resolved from this file's directory; in monorepos the `next` package may not be visible from the repo root) before writing any code. Heed deprecation notices.

This block is written and re-added by `next dev` — verify at `node_modules/next/dist/server/lib/generate-agent-files.js`. Removing it from a diff only re-creates the uncommitted change; committing it with your work keeps the tree clean.

<!-- END:nextjs-agent-rules -->

# AGENTS.md — Smeltd Studio (Next.js frontend)

Rules for AI agents and humans working in `frontend/`. Read the root `../AGENTS.md` first.

## What this is

Smeltd Studio is the visual designer and operations console for the `smeltd` engine (canvas designer, run monitor, and admin). It **never executes pipelines itself**. Every validate, preview, and run goes through the smeltd API, so results from Studio and from `smeltd run` on the CLI are always identical.

Use only Smeltd vocabulary in UI text and code: Pipeline, Workflow, Node, Task, Link, Edge, Record, Schema, Worker, Project, Environment. Files are `*.pipeline.yaml` and `*.workflow.yaml`.

## Stack (pinned in package.json — check there, don't assume)

- Next.js 16 App Router (`output: "export"` static SPA embedded into `smeltd`), React 19, TypeScript strict, Turbopack
- Static SPA in production (`frontend/out/`); dev rewrites forward `/api/v1/*` to `smeltd serve` on `:8080` (see `next.config.ts`)
- Tailwind CSS v4 (CSS-first config in `src/app/globals.css`, no `tailwind.config.js`)
- Package manager: **bun** (`bun.lock`). Do not add npm/yarn/pnpm lockfiles.
- **UI kit: shadcn/ui** (mandatory). Tailwind v4. **Icons: `lucide-react` only** (shadcn's default set). No other icon packs, emoji-as-icon, or inline SVG copies. See "UI: shadcn/ui only" below.
- **Server state + API calls: TanStack Query v5 + axios** (mandatory), with `@tanstack/react-query-devtools` in development. See "Data layer: TanStack Query + axios" below.
- Planned (add when the phase needs them, after the research check below): `@xyflow/react` (canvas), `@tanstack/react-table` + `@tanstack/react-virtual` (preview grids), `openapi-typescript` (generated API types for axios), `zod` (client-side validation).

## UI: shadcn/ui only

- Every UI primitive comes from shadcn/ui: button, input, dialog, sheet, dropdown, tabs, table, form, command, sonner toast, sidebar, resizable, and so on. Add them with the CLI and **never hand-build a primitive that shadcn ships**:
  ```bash
  bunx --bun shadcn@latest init        # once (Phase 0.3), Tailwind v4 + CSS variables
  bunx --bun shadcn@latest add button dialog sidebar command sonner resizable
  ```
- Components land in `src/components/ui/`. They are generated code we own, but keep edits minimal: style through the theme tokens in `globals.css`, and use `cn()` from `src/lib/utils.ts` (created by init). Before writing a bigger composition yourself (app shell, login, data table, settings page), check the shadcn **blocks**, the shadcn docs examples, and the registry directory first.
- Theming: shadcn CSS variables only (dark mode via `next-themes` and the `.dark` class). No hard-coded colors.
- Forms: shadcn `Form` (react-hook-form + zod resolver). Node and task config forms are generated from the type's JSON Schema with `@rjsf/core` + `@rjsf/shadcn` (validator `@rjsf/validator-ajv8` on `ajv/dist/2020`), wrapped in `src/components/forms/`. The engine marks special keys with `x-smeltd-widget` (`field`, `fields`, `sql`, `expression`, `connection`); map those to our widgets there, never by key name. Required keys come first, optional ones sit under a collapsed "Advanced".
- Canvas nodes (`@xyflow/react`) are built from shadcn primitives (Card, Badge, Tooltip, ContextMenu), and xyflow's own UI components are the first place to look.

## UX: zero-thinking UI (most important rule in this file)

The user must never stop to wonder *"what do I do here?"*, *"what's next?"*, or *"what does this button do?"*. **If the UI needs a sentence to explain itself, the design is wrong.** Fix the design, don't add text.

- **Minimal text.** No helper paragraphs, banners that explain features, or "Click here to…" copy. Labels are 1–2 words and verb-first on actions ("Run", "Save", "Add node"). Empty states get one icon, one short line, and one primary button (e.g. ▶ "New pipeline"). Never a tutorial.
- **Obvious next step.** Each screen has exactly **one primary action** (the shadcn `default` button variant). Everything else is secondary, ghost, or behind a menu. After any action, the UI moves the user on to the natural next state: create pipeline opens the canvas with the palette open, drop a node opens its config, Run opens the live run panel.
- **Self-explaining controls.** Every icon comes from lucide with a conventional meaning (Play = run, Square = stop, Save, Trash2 = delete, Plus = add, Settings2 = configure). Icon-only buttons always get a shadcn `Tooltip` showing the action name and its keyboard shortcut, plus an `aria-label`. Don't invent metaphors.
- **Direct manipulation over forms.**
  - Drag from the palette to the canvas, and drag from port to port to connect.
  - Edit inline (rename by double-click).
  - Drop a file anywhere to import it.
  - Smart defaults: new nodes start valid wherever possible, and fields are pre-filled from the upstream schema.
- **Show, don't tell.**
  - Status uses color plus an icon plus a short state word (✓ Succeeded, ✕ Failed, ◌ Running), never a sentence.
  - A node with an invalid config shows a red badge on the node itself; clicking it jumps to the field.
  - Errors appear next to the cause, in one short line, with a fix action when one exists.
- **Catch problems before Run, not after.** Studio checks the definition continuously while the user edits, so nothing surprising happens on Run.
  - On every change (debounced ~300 ms), send the current definition to the backend validation endpoint (`POST /api/v1/validate`) through a TanStack query keyed by the definition's content hash. The backend is the single source of truth for rules; don't re-implement them in the frontend.
  - Also validate node config forms instantly on the client against the JSON Schema from `GET /api/v1/schema` (with a mature JSON Schema/form library, not hand-written checks), so field errors show while typing, without a round-trip.
  - Map each returned issue to its location: red (error) or amber (warning) badge on the node or link, inline message under the field, and a count on the Run button (e.g. a red dot with "2"). Clicking an issue selects the node and focuses the field.
  - Errors disable Run with a tooltip naming the first problem; warnings don't block it. Show the summary text from the API as-is; the technical `detail` sits behind an expand toggle.
  - The same checks run before Save to disk and before scheduling.
- **Progressive disclosure.** Show the common 20% of options. The rest sits under a collapsed "Advanced" section. A node config form shows only the required fields first.
- **Safe and reversible.** Undo/redo (⌘Z / ⇧⌘Z) everywhere on the canvas, autosave with a subtle "Saved" indicator, and undo toasts instead of confirm dialogs. Confirm dialogs are only for irreversible destructive actions, and they name the object being deleted.
- **Consistency.** The same action uses the same icon, label, position, and shortcut on every screen. Layout: sidebar navigation, a top bar with the primary action on the right, and a right-side panel for properties.
- **Instant feedback.** Every click reacts within 100 ms. Use optimistic updates (TanStack Query) and skeletons instead of spinners for content. A command palette (⌘K) can reach every action.
- **Review gate.** Before you mark a UI task done, walk through it as a first-time user who has never used an ETL tool. If any step needs explanation text, redesign it. Note in the PR how you checked.

## Libraries first: never hand-roll what a mature package does

Before you write a utility, hook, widget, parser, or algorithm, search Google, GitHub, and npm for a mature package. Then check it:

- **Maintained:** it had a release in the last ~12 months.
- **Adopted:** it has real weekly downloads and stars.
- **Compatible:** it supports React 19 and the Next 16 App Router, works with SSR, and ships its own TS types.
- **Bundle size:** check with bundlephobia or pkg-size.
- **License:** compatible with Apache-2.0. GPL and AGPL are not allowed.

Read the docs **for the installed version**. Don't write APIs from memory.

Candidates to evaluate first:

| Need | Look at first |
|---|---|
| UI primitives, layout, toasts, command palette | shadcn/ui (`sidebar`, `resizable`, `sonner`, `command`) |
| Graph canvas / auto-layout | **chosen:** `@xyflow/react` + `@dagrejs/dagre` (MIT) for Arrange; `elkjs` rejected (EPL-2.0/GPL-3.0) |
| Code editors (SQL, YAML, expressions) | **chosen:** CodeMirror 6 via `@uiw/react-codemirror` (+ `@codemirror/lang-sql`, `@codemirror/lang-yaml`, problems via `@codemirror/lint`; debounce via `use-debounce`). Small, SSR-safe, themed from our CSS tokens; validation comes from the engine, not the editor |
| JSON-Schema forms | **chosen:** `@rjsf/core` + `@rjsf/shadcn` + `@rjsf/validator-ajv8` |
| YAML parse/stringify keeping comments and order | `yaml` (eemeli) |
| Data fetching / cache / server state | **fixed:** `@tanstack/react-query` + `axios` (+ `@tanstack/react-query-devtools`) |
| WebSocket (run events) | `partysocket` or native `WebSocket`, pushing into the query cache via `queryClient.setQueryData` |
| Tables / virtual scrolling | `@tanstack/react-table`, `@tanstack/react-virtual` (shadcn data-table pattern) |
| Forms / validation | `react-hook-form`, `zod`, `@hookform/resolvers` |
| Client state (undo/redo, editor state) | `zustand` (+ `zundo` for undo/redo) |
| Hotkeys | `react-hotkeys-hook` |
| Dates / cron UI | `date-fns`, `cronstrue` (human-readable cron) |
| Typed API client | `openapi-typescript` types on top of the axios instance (or an axios-based generator such as `orval`, evaluated first) |
| Auth (Phase 2 OIDC) | `better-auth` or `next-auth` (Auth.js). Don't roll our own sessions or crypto |

What we write ourselves: feature components, the canvas ⇄ YAML mapping, and API glue. Generic helpers come from the platform, `zod`, or the package above. Don't write custom debounce, deep-clone, or date math.

## Commands

```bash
bun install
bun run dev          # http://localhost:3000, needs `smeltd serve` on :8080
bun run lint
bun run typecheck    # next typegen && tsc --noEmit
bun run test         # vitest run --coverage (Phase 0.3)
bun run build        # static SPA export in out/ (embedded into `smeltd` by `make build`)
make -C .. images    # container image via podman (docker also works)
```

Before finishing any task, `bun run lint && bun run typecheck && bun run test && bun run build` must pass with no errors.

## Next.js 16 specifics (read the bundled docs when unsure)

- Docs live in `node_modules/next/dist/docs/`. Prefer them over memory: Next 16 differs from older versions.
- `middleware.ts` is deprecated and renamed to **`proxy.ts`**.
- `params` and `searchParams` are **Promises**: `const { id } = await params`.
- Use the global typed helpers `PageProps<'/route'>`, `LayoutProps<'/route'>`, `RouteContext<'/route'>` (generated by `next typegen`; no import needed).
- With Cache Components, uncached or request-time data (`fetch` without `"use cache"`, `cookies()`, `headers()`, `connection()`) must sit inside a `<Suspense>` boundary, or the build fails. Use `"use cache"` + `cacheLife` / `cacheTag` for cacheable data. Never cache run status, logs, or metrics.
- `NEXT_PUBLIC_*` vars are **inlined at build time**. Do not use them for the backend URL, or one container image can't serve multiple environments.

## Data layer: TanStack Query + axios (mandatory)

All client-side server state and API calls go through **TanStack Query v5** on top of a single **axios** instance. Don't use bare `fetch` / `useEffect` + `useState` to load data in client components. Don't use a second data library (SWR, RTK Query, Apollo) or a global store to hold server data.

```
src/lib/smeltd/
├── http.ts            # the one axios instance: baseURL "/api/smeltd", timeout, interceptors
├── errors.ts          # SmeltdApiError + normalizer for { error: { code, message } }
├── query-client.ts    # makeQueryClient(): default options (staleTime, retry policy)
├── query-keys.ts      # query key factory, e.g. smeltdKeys.runs.detail(id)
└── schema.d.ts        # generated by openapi-typescript (Phase 2)
src/app/providers.tsx  # "use client": QueryClientProvider + ReactQueryDevtools (+ ThemeProvider, Toaster)
src/features/<feature>/api.ts   # queryOptions()/mutation fns per feature, using http.ts
```

Rules:

- **One axios instance** (`src/lib/smeltd/http.ts`) with `baseURL: "/api/smeltd"` (the same-origin proxy). Interceptors only do cross-cutting work: attach auth (Phase 2.8), normalize errors into `SmeltdApiError { status, code, message }`, and handle a 401 redirect. No per-call `axios.create`. No absolute backend URLs in the browser.
- **Query client:** create it with `makeQueryClient()`. On the server, create a new one per request. In the browser, create one singleton (the TanStack Advanced SSR pattern). Mount it in `src/app/providers.tsx`, wrapped by the root layout.
- **Devtools:** `<ReactQueryDevtools initialIsOpen={false} />` from `@tanstack/react-query-devtools`, rendered only in development (it is already tree-shaken out of production builds, so don't add hacks).
- **Query definitions:** use `queryOptions({ queryKey, queryFn })` in `features/<feature>/api.ts`, and reuse them with `useQuery`, `useSuspenseQuery`, `prefetchQuery`, and `invalidateQueries`. Keys come from the key factory only. No inline string arrays scattered across components.
- **Mutations** (`useMutation`): save file, start or cancel a run, test a connection. Invalidate or update the affected keys in `onSuccess`/`onSettled`, and use optimistic updates for canvas saves. Show errors with a shadcn `sonner` toast using `error.message`.
- **SSR + hydration:** a Server Component may prefetch through the server-side client (`src/lib/smeltd/server.ts`), then pass state with `HydrationBoundary` + `dehydrate`. Inside client components, read through the same `queryOptions`.
- **Live data** (run status, logs, metrics): use WebSocket events → `queryClient.setQueryData` on the run's keys. Use `refetchInterval` polling only as a fallback when the WS is down. Never cache live data with `"use cache"`.
- **Cancellation:** pass TanStack's `signal` to axios (`http.get(url, { signal })`) so navigating away aborts requests.
- **Types:** axios generics use the types generated from OpenAPI (`schema.d.ts`). Don't use `any` and don't hand-write duplicates.
- **Client state:** form state belongs in react-hook-form. Editor/canvas UI state (selection, undo history) belongs in a small `zustand` store. Server data never goes in zustand.

## Talking to the smeltd API

- Backend base URL comes from the server-only env var `SMELTD_API_URL`, read at request time in `src/lib/env.ts`. Never hard-code hosts or ports.
- **Server Components / Server Actions** call the backend directly through helpers in `src/lib/smeltd/server.ts` (marked `import "server-only"`).
- **Client Components** call the same-origin proxy `/api/smeltd/<path>` via the axios instance + TanStack Query (never raw `fetch`), which `src/app/api/smeltd/[...path]/route.ts` forwards to `${SMELTD_API_URL}/api/v1/<path>`. No CORS, and the backend URL never reaches the browser.
- **Realtime** (run events, logs, metrics, Phase 2) uses WebSocket `/api/v1/runs/{id}/events` straight to the backend, since route handlers can't upgrade connections. Expose the public WS URL through a server-rendered config, not `NEXT_PUBLIC_*`.
- Once the backend publishes OpenAPI (Phase 2), generate types with `openapi-typescript` into `src/lib/smeltd/schema.d.ts` and use them as the axios response/request generics everywhere. Never hand-write response types that the schema already covers.
- Backend errors look like `{ "error": { "code", "message" } }`. Surface `message` to the user and branch on `code`.

## Project structure

```
src/
├── app/
│   ├── (studio)/            # designer routes: projects, pipelines, workflows (Phase 2)
│   ├── (ops)/               # runs, schedules, workers, audit (Phase 2+)
│   ├── api/smeltd/[...path]/route.ts   # proxy to smeltd API
│   ├── healthz/route.ts     # container liveness
│   ├── layout.tsx
│   └── page.tsx
├── components/
│   ├── ui/                  # shadcn/ui generated components (via CLI), no business logic
│   ├── canvas/              # xyflow graph, node renderers, link styles
│   └── forms/               # JSON-Schema-driven config forms
├── features/<feature>/      # one folder per feature: components/, hooks/, api.ts, types.ts, *.test.ts(x), index.ts (public surface)
└── lib/
    ├── env.ts               # server-only env access
    └── smeltd/              # axios instance, query client + key factory, generated types, YAML helpers
```

## Conventions

- Server Components by default. Add `"use client"` only for interactivity (canvas, editors, forms, live views), and push it as far down the tree as possible.
- Import alias `@/*` maps to `src/*`. No deep relative imports (`../../..`).
- Import order: packages, then `@/` internal, then `import type`. Separate the groups with blank lines.
- File names: `kebab-case.tsx`. Components: `PascalCase`. Hooks: `use-*.ts`.
- **Modular by feature.** Each feature folder (`runs`, `canvas`, `connections`, `schedules`, …) owns its components, hooks, query options, types, and tests. Other code imports only from `features/<f>/index.ts`; never deep-import another feature's internals. One component per file. Logic lives in hooks or pure functions, not in JSX. Promote code to `src/lib` or `src/components` only when a second feature needs it.
- **Every function, component, and hook has a TSDoc `/** … */` comment** saying what it does and why, plus non-obvious props, params, return values, and side effects. Props interfaces document each prop that isn't obvious. This is enforced by `eslint-plugin-jsdoc` (`require-jsdoc` on functions, arrow functions, and methods).
- TypeScript strict. No `any`; use `unknown` and narrow. No non-null `!` unless provably safe.
- Node config forms are **generated from the JSON Schema** served by `GET /api/v1/nodes`. Don't hand-build a dialog for each of 200+ node types. Only add a custom widget when a schema field needs one (SQL editor, field picker, connection picker).
- The canvas edits the same YAML model the CLI runs. The YAML document is the source of truth, and canvas positions are stored in the `layout:` block only.
- Accessibility: every interactive element must be keyboard reachable and labelled. The canvas needs keyboard shortcuts for add, connect, delete, and run.
- Styling: shadcn components + Tailwind utilities + shadcn CSS variables in `globals.css`. Support dark mode. No inline style objects except for dynamic canvas coordinates.

## Runtime: native and containers (Podman)

Both are first-class.

- Native: `bun run dev` (dev) or `bun run build && node .next/standalone/server.js` (prod-like; copy `public/` and `.next/static` into standalone first, the same way the Dockerfile does).
- Container (Podman locally, Docker-compatible): `output: "standalone"`, runtime `node:24-slim`, non-root UID 10001, port 3000, `HEALTHCHECK` on `/healthz`.
- All config comes from env at runtime (`SMELTD_API_URL`, `PORT`, `HOSTNAME`). Keep `.env.example` in sync when adding vars.

## Testing (mandatory, complete)

- **Stack:** Vitest + `@testing-library/react` + `@testing-library/user-event` + `jsdom`. Use MSW (`msw`) to mock the smeltd API at the HTTP layer instead of mocking axios. E2E uses Playwright against `make up` (podman compose).
- **Every function, hook, and component** ships with tests in the same change, colocated as `*.test.ts(x)` next to the file. Cover the happy path, edge cases, error and empty and loading states, and keyboard interaction.
- **Hooks with TanStack Query:** test them with a fresh `QueryClient` per test (`retry: false`) and MSW handlers. Assert both success and `SmeltdApiError` paths.
- **Components:** query by role and accessible name (`getByRole('button', { name: 'Run' })`), never by class or test id unless there's no alternative. This also verifies that labels and tooltips exist.
- **Must-have suites:**
  - canvas ⇄ YAML round-trip (property-style with many generated graphs)
  - JSON-Schema form rendering
  - the proxy route handler
  - the error normalizer
- **Coverage:** `vitest run --coverage` (v8) with thresholds of **≥ 80% lines/branches**, and higher for `src/lib`. `bun run test` runs in `make check` and CI.

## Commits

Format from root `AGENTS.md`, for example `feat(studio): ...`, `feat(canvas): ...`, `fix(proxy): ...`.
