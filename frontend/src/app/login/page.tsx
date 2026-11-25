import { Suspense } from "react";

import { SignInPage } from "@/features/auth";

/** `/login`: outside the Studio frame, so it shows before anyone is signed in. */
export default function LoginPage() {
  return (
    <Suspense>
      <SignInPage />
    </Suspense>
  );
}
