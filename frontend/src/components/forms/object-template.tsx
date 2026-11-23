"use client";

/**
 * Layout of a config form's top level: the keys the type requires first,
 * the optional ones under a collapsed "Advanced" section, so the form starts
 * with what must be filled in. Nested objects keep the theme's own layout.
 */
import { generateTemplates } from "@rjsf/shadcn";
import type { ObjectFieldTemplateProps } from "@rjsf/utils";
import { ChevronRight } from "lucide-react";

import { Button } from "@/components/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";

/** The theme's own object layout, used below the top level. */
const ThemeObject = generateTemplates().ObjectFieldTemplate as (props: ObjectFieldTemplateProps) => React.ReactNode;

/** Splits the properties into required (in schema order) and optional ones. */
export function splitRequired<P extends { name: string }>(properties: readonly P[], required: readonly string[] | undefined) {
  const must = new Set(required ?? []);
  return { main: properties.filter((p) => must.has(p.name)), advanced: properties.filter((p) => !must.has(p.name)) };
}

/**
 * The object layout: at the top level, required keys then "Advanced"
 * (open from the start when nothing is required, so the form is never
 * empty); deeper down, the theme's layout.
 */
export function ConfigObjectTemplate(props: ObjectFieldTemplateProps) {
  const { properties, schema, fieldPathId } = props;
  if (fieldPathId.path.length > 0) return <ThemeObject {...props} />;
  const { main, advanced } = splitRequired(properties, schema.required);
  /** One property, hidden ones kept in the DOM like the theme does. */
  const row = (p: (typeof properties)[number]) => (
    <div key={p.name} className={p.hidden ? "hidden" : "w-full"}>
      {p.content}
    </div>
  );
  return (
    <div className="flex flex-col gap-3">
      {main.map(row)}
      {advanced.length > 0 && (
        <Collapsible defaultOpen={main.length === 0} className="flex flex-col gap-3">
          <CollapsibleTrigger asChild>
            <Button type="button" variant="ghost" size="sm" className="group w-fit px-1">
              <ChevronRight className="transition-transform group-data-[state=open]:rotate-90" />
              Advanced
            </Button>
          </CollapsibleTrigger>
          <CollapsibleContent className="flex flex-col gap-3">{advanced.map(row)}</CollapsibleContent>
        </Collapsible>
      )}
    </div>
  );
}
