import { AxiosError } from "axios";
import { describe, expect, it, vi } from "vitest";

import { STATUS_REFRESH_MS, backendStatusQuery, fetchBackendStatus } from "@/features/system";
import { http } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

describe("fetchBackendStatus", () => {
  it("returns name and version from GET /version", async () => {
    const get = vi.spyOn(http, "get").mockResolvedValue({ data: { name: "smeltd", version: "0.1.0" } });
    const signal = new AbortController().signal;
    await expect(fetchBackendStatus(signal)).resolves.toEqual({ ok: true, name: "smeltd", version: "0.1.0" });
    expect(get).toHaveBeenCalledWith("/version", { signal });
  });

  it("turns failures into an offline status instead of rejecting", async () => {
    vi.spyOn(http, "get").mockRejectedValue(new AxiosError("Network Error", "ERR_NETWORK"));
    await expect(fetchBackendStatus()).resolves.toEqual({ ok: false, error: "Network Error" });
  });
});

describe("backendStatusQuery", () => {
  it("uses the version key, polls, and fetches through fetchBackendStatus", async () => {
    expect(backendStatusQuery.queryKey).toEqual(smeltdKeys.version());
    expect(backendStatusQuery.refetchInterval).toBe(STATUS_REFRESH_MS);
    vi.spyOn(http, "get").mockResolvedValue({ data: { name: "smeltd", version: "1.2.3" } });
    const queryFn = backendStatusQuery.queryFn as (ctx: { signal: AbortSignal }) => Promise<unknown>;
    await expect(queryFn({ signal: new AbortController().signal })).resolves.toEqual({
      ok: true,
      name: "smeltd",
      version: "1.2.3",
    });
  });
});
