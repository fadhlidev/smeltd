/**
 * Typed view of the Smeltd API, generated from its OpenAPI document
 * (`bun run gen:api` writes `api-types.ts`; never edit that file by hand).
 * These helpers name request and answer types for the axios generics, with
 * paths as client code writes them: relative to the proxy, without `/api/v1`.
 */
import type { components, paths } from "./api-types";

/** A named schema of the API, e.g. `Schema<"Version">`. */
export type Schema<Name extends keyof components["schemas"]> = components["schemas"][Name];

/** Prefix of every API path in the document; the proxy adds it. */
type Prefix = "/api/v1";

/** An API path as written against the proxy, e.g. `"/files/{path}"`. */
export type ApiPath = paths extends Record<infer P, unknown>
  ? P extends `${Prefix}${infer Rest}`
    ? Rest
    : never
  : never;

/** HTTP methods an operation can have. */
export type Method = "get" | "put" | "post" | "delete" | "patch";

/** The operation `method` on `path`; `never` when the path lacks it. */
type Operation<P extends ApiPath, M extends Method> = paths[`${Prefix}${P}`][M];

/** JSON body of the first 2xx answer of `content`-carrying responses. */
type JsonOf<R> = R extends { content: { "application/json": infer B } } ? B : never;

/**
 * Body of the successful answer of `method path`, for `http.get<Answer<...>>`.
 * Picks the 200, 201 or 202 answer, whichever the operation has.
 */
export type Answer<P extends ApiPath, M extends Method> =
  Operation<P, M> extends { responses: infer R }
    ? R extends { 200: infer A }
      ? JsonOf<A>
      : R extends { 201: infer A }
        ? JsonOf<A>
        : R extends { 202: infer A }
          ? JsonOf<A>
          : never
    : never;

/** JSON request body of `method path`, for `http.post<..., ..., Body<...>>`. */
export type Body<P extends ApiPath, M extends Method> =
  Operation<P, M> extends { requestBody?: infer B } ? JsonOf<NonNullable<B>> : never;
