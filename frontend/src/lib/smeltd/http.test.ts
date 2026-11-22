import { AxiosError, AxiosHeaders, type AxiosResponse } from "axios";
import { describe, expect, it } from "vitest";

import { API_BASE, HTTP_TIMEOUT_MS, errorMessage, http } from "@/lib/smeltd/http";

/** Builds an axios error carrying a response with `status` and `data`. */
function responseError(status: number, data: unknown): AxiosError {
  const config = { headers: new AxiosHeaders() };
  const response = { status, data, statusText: "", headers: {}, config } as AxiosResponse;
  return new AxiosError("Request failed", "ERR_BAD_RESPONSE", config, undefined, response);
}

describe("http", () => {
  it("talks to the same-origin proxy with a timeout", () => {
    expect(http.defaults.baseURL).toBe(API_BASE);
    expect(http.defaults.timeout).toBe(HTTP_TIMEOUT_MS);
  });
});

describe("errorMessage", () => {
  it("prefers the backend error envelope message", () => {
    const err = responseError(422, { error: { code: "invalid", message: "bad pipeline" } });
    expect(errorMessage(err)).toBe("bad pipeline");
  });

  it("reads the envelope from a body that arrived as text", () => {
    expect(errorMessage(responseError(404, '{"error":{"code":"not_found","message":"gone"}}'))).toBe("gone");
  });

  it("falls back to the HTTP status when the body has no message", () => {
    expect(errorMessage(responseError(503, "down"))).toBe("HTTP 503");
    expect(errorMessage(responseError(500, { error: { message: "" } }))).toBe("HTTP 500");
    expect(errorMessage(responseError(500, null))).toBe("HTTP 500");
  });

  it("uses the transport message when there is no response", () => {
    expect(errorMessage(new AxiosError("Network Error", "ERR_NETWORK"))).toBe("Network Error");
  });

  it("handles plain errors and non-Error throws", () => {
    expect(errorMessage(new TypeError("boom"))).toBe("boom");
    expect(errorMessage("nope")).toBe("request failed");
  });
});
