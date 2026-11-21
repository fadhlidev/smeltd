import { NAV_ITEMS } from "./nav";
import { PageHeader } from "./studio-shell";
import { SectionEmpty } from "./section-empty";

/**
 * A top-level area that has no content yet (filled in Phase 2): its header and
 * an empty state using the area's sidebar icon.
 */
export function SectionPage({ href, empty }: { href: string; empty: string }) {
  const item = NAV_ITEMS.find((nav) => nav.href === href);
  if (!item) throw new Error(`unknown section ${href}`);
  return (
    <>
      <PageHeader title={item.label} />
      <SectionEmpty icon={item.icon} title={empty} />
    </>
  );
}
