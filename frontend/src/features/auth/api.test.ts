import { AxiosError, AxiosHeaders, type AxiosResponse } from "axios";
import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { API, server, startMswServer } from "@/test/msw";
import { testClient } from "@/test/query";

import { codeOf, eventsTicket, meQuery, signIn, signOut, statusOf } from "./api";

startMswServer();

/** An axios error answered with `status` and `data`. */
function answered(status: number, data: unknown): AxiosError {
  const config = { headers: new AxiosHeaders() };
  const response = { status, data, statusText: "", headers: {}, config } as AxiosResponse;
  return new AxiosError("Request failed", "ERR_BAD_RESPONSE", config, undefined, response);
}

describe("statusOf / codeOf", () => {
  it("read the status and the envelope code of an answered request", () => {
    const err = answered(409, { error: { code: "auth_off", message: "off" } });
    expect(statusOf(err)).toBe(409);
    expect(codeOf(err)).toBe("auth_off");
  });

  it("give nothing for other errors or bodies", () => {
    expect(statusOf(new Error("x"))).toBeUndefined();
    expect(codeOf(new Error("x"))).toBeUndefined();
    expect(codeOf(answered(500, "text"))).toBeUndefined();
    expect(codeOf(answered(500, { error: { code: 7 } }))).toBeUndefined();
    expect(statusOf(new AxiosError("down"))).toBeUndefined();
  });
});

describe("meQuery", () => {
  it("asks the backend who is signed in", async () => {
    server.use(http.get(`${API}/auth/me`, () => HttpResponse.json({ enabled: true, user: "ana", role: "editor" })));
    await expect(testClient().fetchQuery(meQuery)).resolves.toEqual({ enabled: true, user: "ana", role: "editor" });
  });
});

describe("signIn / signOut", () => {
  it("calls the backend login and logout routes directly", async () => {
    let body: unknown;
    let signedOut = false;
    server.use(
      http.post(`${API}/auth/login`, async ({ request }) => {
        body = await request.json();
        return HttpResponse.json({ token: "tok", user: "ana", role: "admin" });
      }),
      http.post(`${API}/auth/logout`, () => {
        signedOut = true;
        return new HttpResponse(null, { status: 204 });
      }),
    );
    await expect(signIn("ana", "pw")).resolves.toEqual({ user: "ana", role: "admin" });
    expect(body).toEqual({ user: "ana", password: "pw" });
    await signOut();
    expect(signedOut).toBe(true);
  });

  it("rejects with the refusal", async () => {
    server.use(http.post(`${API}/auth/login`, () => HttpResponse.json({ error: { code: "wrong" } }, { status: 401 })));
    await expect(signIn("ana", "x")).rejects.toMatchObject({ response: { status: 401 } });
  });
});

describe("eventsTicket", () => {
  it("returns the ticket", async () => {
    server.use(http.post(`${API}/auth/ticket`, () => HttpResponse.json({ ticket: "t" })));
    await expect(eventsTicket()).resolves.toBe("t");
  });

  it("returns null while sign-in is off", async () => {
    server.use(http.post(`${API}/auth/ticket`, () => HttpResponse.json({}, { status: 409 })));
    await expect(eventsTicket()).resolves.toBeNull();
  });

  it("rejects on other failures", async () => {
    server.use(http.post(`${API}/auth/ticket`, () => HttpResponse.json({}, { status: 403 })));
    await expect(eventsTicket()).rejects.toMatchObject({ response: { status: 403 } });
  });
});
