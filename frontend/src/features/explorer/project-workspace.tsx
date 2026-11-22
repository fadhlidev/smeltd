import { Explorer } from "./explorer";
import { FileTabs } from "./file-tabs";

/**
 * The project area: the explorer on the left, the open files as tabs on the
 * right. Below `md` they stack.
 */
export function ProjectWorkspace() {
  return (
    <div className="flex min-h-0 flex-1 flex-col md:flex-row">
      <aside aria-label="Explorer" className="flex max-h-[40vh] flex-col border-b md:max-h-none md:w-72 md:border-r md:border-b-0">
        <Explorer />
      </aside>
      <section aria-label="Editor" className="flex min-h-0 min-w-0 flex-1 flex-col">
        <FileTabs />
      </section>
    </div>
  );
}
