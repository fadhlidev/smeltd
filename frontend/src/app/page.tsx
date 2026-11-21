import { redirect } from "next/navigation";

/** Studio has no landing page: the root opens the project list. */
export default function Home() {
  redirect("/projects");
}
