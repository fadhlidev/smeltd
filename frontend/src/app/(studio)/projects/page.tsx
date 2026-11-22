import { ProjectWorkspace } from "@/features/explorer";
import { PageHeader } from "@/features/shell";

/** The project: its files in the explorer and the open ones as tabs. */
export default function ProjectsPage() {
  return (
    <>
      <PageHeader title="Projects" />
      <ProjectWorkspace />
    </>
  );
}
