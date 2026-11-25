import type { AxiosError, AxiosInstance } from "axios";

import { API_BASE } from "@/lib/smeltd/http";

import { go, signInUrl } from "./navigate";

/**
 * Makes every API answer of 401 (session gone or never there) send the
 * browser to the sign-in page. Only requests through the API proxy count:
 * a 401 from Studio's own sign-in route is a wrong password, shown in place.
 * Returns the function that removes the hook.
 */
export function redirectOnUnauthorized(client: AxiosInstance): () => void {
  const id = client.interceptors.response.use(undefined, (err: AxiosError) => {
    if (err.response?.status === 401 && (err.config?.baseURL ?? API_BASE) === API_BASE) go(signInUrl());
    return Promise.reject(err);
  });
  return () => client.interceptors.response.eject(id);
}
