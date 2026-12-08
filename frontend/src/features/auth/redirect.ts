import type { AxiosError, AxiosInstance } from "axios";

import { API_BASE } from "@/lib/smeltd/http";

import { LOGIN_URL } from "./api";
import { go, signInUrl } from "./navigate";

/**
 * Makes every API answer of 401 (session gone or never there) send the
 * browser to the sign-in page. A 401 from `POST /auth/login` is a wrong
 * password shown in place, so it does not trigger a redirect.
 * Returns the function that removes the hook.
 */
export function redirectOnUnauthorized(client: AxiosInstance): () => void {
  const id = client.interceptors.response.use(undefined, (err: AxiosError) => {
    const isLogin = err.config?.url === LOGIN_URL || err.config?.url?.endsWith(LOGIN_URL);
    if (err.response?.status === 401 && !isLogin && (err.config?.baseURL ?? API_BASE) === API_BASE) {
      go(signInUrl());
    }
    return Promise.reject(err);
  });
  return () => client.interceptors.response.eject(id);
}
