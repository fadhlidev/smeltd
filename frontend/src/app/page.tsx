import { Suspense } from "react";

import { BackendStatusBadge } from "@/components/backend-status";

/** Studio home. Placeholder until the canvas lands in Phase 2. */
export default function Home() {
  return (
    <main className="mx-auto flex w-full max-w-3xl flex-1 flex-col gap-8 px-8 py-24">
      <h1 className="text-4xl font-semibold tracking-tight">Smeltd Studio</h1>
      <Suspense fallback={<span role="status" className="text-sm text-zinc-500">Connecting…</span>}>
        <BackendStatusBadge />
      </Suspense>
    </main>
  );
}
