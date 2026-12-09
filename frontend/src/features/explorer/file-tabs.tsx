"use client";

import { X } from "lucide-react";

import { Button } from "@/components/ui/button";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";

import { FileView } from "./file-view";
import { baseName } from "./paths";
import { useTabsStore } from "./tabs-store";

/**
 * The open files as tabs, each with a close button, and the active file's
 * content below. Middle-click also closes a tab. Shows a hint when no file is
 * open.
 */
export function FileTabs() {
  const { paths, active, open, close } = useTabsStore();
  if (active === null) {
    return (
      <p className="m-auto text-sm text-muted-foreground">Open a file from the explorer.</p>
    );
  }
  return (
    <Tabs value={active} onValueChange={open} className="min-h-0 flex-1 gap-0">
      <TabsList variant="line" aria-label="Open files" className="h-9 w-full justify-start overflow-x-auto rounded-none border-b px-1">
        {paths.map((path) => (
          <div key={path} className="flex items-center" onAuxClick={(e) => e.button === 1 && close(path)}>
            <TabsTrigger value={path} title={path} className="flex-none px-2">
              {baseName(path)}
            </TabsTrigger>
            <Button variant="ghost" size="icon-xs" aria-label={`Close ${baseName(path)}`} onClick={() => close(path)}>
              <X />
            </Button>
          </div>
        ))}
      </TabsList>
      <TabsContent value={active} className="flex min-h-0 flex-1 flex-col overflow-hidden">
        <FileView path={active} />
      </TabsContent>
    </Tabs>
  );
}
