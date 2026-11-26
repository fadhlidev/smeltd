"use client";

import { useQuery } from "@tanstack/react-query";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { type FormEvent, useState } from "react";

import { BrandLogo } from "@/components/brand";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { errorMessage } from "@/lib/smeltd/http";

import { codeOf, meQuery, signIn, statusOf } from "./api";
import { go, safeNext } from "./navigate";

/**
 * The sign-in page: user name and password. On success the browser loads
 * the page it came from (`?next=`). When the server has no users, it says
 * sign-in is off and links back into Studio instead.
 */
export function SignInPage() {
  const next = safeNext(useSearchParams().get("next"));
  const me = useQuery(meQuery);
  const [user, setUser] = useState("");
  const [password, setPassword] = useState("");
  const [problem, setProblem] = useState<string | null>(null);
  const [off, setOff] = useState(false);
  const [busy, setBusy] = useState(false);

  /** Signs in; shows why when the server refuses. */
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setProblem(null);
    try {
      await signIn(user, password);
      go(next);
    } catch (err) {
      if (codeOf(err) === "auth_off") setOff(true);
      else setProblem(statusOf(err) === 401 ? "Wrong user name or password." : errorMessage(err));
      setBusy(false);
    }
  };

  const signInOff = off || me.data?.enabled === false;
  return (
    <main className="flex min-h-svh items-center justify-center p-4">
      <div className="w-full max-w-sm space-y-6 rounded-lg border bg-card p-6 text-card-foreground">
        <BrandLogo height={40} alt="" className="mx-auto" />
        <div className="space-y-1">
          <h1 className="text-xl font-semibold">Sign in to Smeltd Studio</h1>
          {me.data?.enabled && me.data.user ? (
            <p className="text-sm text-muted-foreground">Signed in as {me.data.user}; sign in again to switch.</p>
          ) : null}
        </div>
        {signInOff ? (
          <div className="space-y-4">
            <p role="status" className="text-sm text-muted-foreground">
              Sign-in is off: this server has no users, so everyone gets in. Add one with{" "}
              <code className="font-mono">smeltd user add</code>.
            </p>
            <Button asChild className="w-full">
              <Link href={next}>Open Studio</Link>
            </Button>
          </div>
        ) : (
          <form onSubmit={(e) => void submit(e)} className="space-y-4">
            <div className="space-y-2">
              <Label htmlFor="sign-in-user">User name</Label>
              <Input
                id="sign-in-user"
                autoComplete="username"
                required
                autoFocus
                value={user}
                onChange={(e) => setUser(e.target.value)}
              />
            </div>
            <div className="space-y-2">
              <Label htmlFor="sign-in-password">Password</Label>
              <Input
                id="sign-in-password"
                type="password"
                autoComplete="current-password"
                required
                value={password}
                onChange={(e) => setPassword(e.target.value)}
              />
            </div>
            {problem ? (
              <p role="alert" className="text-sm text-destructive">
                {problem}
              </p>
            ) : null}
            <Button type="submit" className="w-full" disabled={busy}>
              {busy ? "Signing in…" : "Sign in"}
            </Button>
          </form>
        )}
      </div>
    </main>
  );
}
