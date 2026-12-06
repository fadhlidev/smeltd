"use client";

/**
 * Plugin Manager page (`/plugins`): install, enable/disable, uninstall WASM
 * plugins, and browse the plugin registry catalog.
 */
import { useState } from "react";

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { AlertCircle, Plus, Power, Puzzle, Trash2 } from "lucide-react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Empty, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Skeleton } from "@/components/ui/skeleton";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { PageHeader } from "@/features/shell";
import { errorMessage } from "@/lib/smeltd/http";
import { smeltdKeys } from "@/lib/smeltd/query-keys";

import { pluginCatalogQuery, pluginsQuery, togglePlugin, uninstallPlugin } from "./api";
import { InstallPluginDialog } from "./install-dialog";

/** Main Studio Plugin Manager page under `/plugins`. */
export function PluginsPage() {
  const qc = useQueryClient();
  const [installOpen, setInstallOpen] = useState(false);
  const installed = useQuery(pluginsQuery());
  const catalog = useQuery(pluginCatalogQuery());

  const toggle = useMutation({
    mutationFn: ({ id, enabled }: { id: string; enabled: boolean }) => togglePlugin(id, enabled),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: smeltdKeys.plugins() });
    },
    onError: (err) => toast.error(errorMessage(err)),
  });

  const remove = useMutation({
    mutationFn: (id: string) => uninstallPlugin(id),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: smeltdKeys.plugins() });
      toast.success("Plugin uninstalled");
    },
    onError: (err) => toast.error(errorMessage(err)),
  });

  return (
    <>
      <PageHeader
        title="Plugins"
        action={
          <Button type="button" onClick={() => setInstallOpen(true)}>
            <Plus className="size-4" />
            Install
          </Button>
        }
      />
      <main className="flex flex-1 flex-col gap-6 p-4 md:p-6">
        <section aria-label="Installed plugins" className="rounded-lg border bg-card p-4">
          <h2 className="mb-3 text-sm font-medium">Installed</h2>
          {installed.isPending ? (
            <Skeleton className="h-32 w-full rounded-lg" />
          ) : installed.isError ? (
            <Empty className="py-6">
              <EmptyHeader>
                <EmptyMedia variant="icon">
                  <AlertCircle />
                </EmptyMedia>
                <EmptyTitle>{errorMessage(installed.error)}</EmptyTitle>
              </EmptyHeader>
              <Button type="button" onClick={() => void installed.refetch()}>
                Retry
              </Button>
            </Empty>
          ) : installed.data.length === 0 ? (
            <Empty className="py-6">
              <EmptyHeader>
                <EmptyMedia variant="icon">
                  <Puzzle />
                </EmptyMedia>
                <EmptyTitle>No plugins installed</EmptyTitle>
              </EmptyHeader>
              <Button type="button" onClick={() => setInstallOpen(true)}>
                <Plus className="size-4" />
                Install
              </Button>
            </Empty>
          ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Plugin</TableHead>
                  <TableHead>Kind</TableHead>
                  <TableHead>Version</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead className="text-right">Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {installed.data.map((plugin) => (
                  <TableRow key={plugin.id}>
                    <TableCell>
                      <div className="flex flex-col">
                        <span className="font-medium">{plugin.name}</span>
                        <span className="text-xs text-muted-foreground">{plugin.id}</span>
                      </div>
                    </TableCell>
                    <TableCell>
                      <Badge variant="outline">{plugin.kind}</Badge>
                    </TableCell>
                    <TableCell className="tabular-nums">v{plugin.version}</TableCell>
                    <TableCell>
                      <Badge variant={plugin.enabled ? "default" : "secondary"}>
                        {plugin.enabled ? "Enabled" : "Disabled"}
                      </Badge>
                    </TableCell>
                    <TableCell className="text-right">
                      <div className="flex justify-end gap-1">
                        <Tooltip>
                          <TooltipTrigger asChild>
                            <Button
                              type="button"
                              size="icon"
                              variant="ghost"
                              aria-label={
                                plugin.enabled
                                  ? `Disable ${plugin.name}`
                                  : `Enable ${plugin.name}`
                              }
                              onClick={() =>
                                toggle.mutate({ id: plugin.id, enabled: !plugin.enabled })
                              }
                            >
                              <Power className="size-4" />
                            </Button>
                          </TooltipTrigger>
                          <TooltipContent>
                            {plugin.enabled ? "Disable" : "Enable"}
                          </TooltipContent>
                        </Tooltip>
                        <Tooltip>
                          <TooltipTrigger asChild>
                            <Button
                              type="button"
                              size="icon"
                              variant="ghost"
                              aria-label={`Uninstall ${plugin.name}`}
                              onClick={() => remove.mutate(plugin.id)}
                            >
                              <Trash2 className="size-4" />
                            </Button>
                          </TooltipTrigger>
                          <TooltipContent>Uninstall</TooltipContent>
                        </Tooltip>
                      </div>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </section>

        <section aria-label="Plugin registry" className="rounded-lg border bg-card p-4">
          <h2 className="mb-3 text-sm font-medium">Registry</h2>
          {catalog.isPending ? (
            <Skeleton className="h-24 w-full rounded-lg" />
          ) : catalog.data && catalog.data.length > 0 ? (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Plugin</TableHead>
                  <TableHead>Kind</TableHead>
                  <TableHead>Version</TableHead>
                  <TableHead>Description</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {catalog.data.map((item) => (
                  <TableRow key={item.id}>
                    <TableCell className="font-medium">{item.name}</TableCell>
                    <TableCell>
                      <Badge variant="outline">{item.kind}</Badge>
                    </TableCell>
                    <TableCell className="tabular-nums">v{item.version}</TableCell>
                    <TableCell className="text-xs text-muted-foreground">
                      {item.description}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          ) : (
            <Empty className="py-4">
              <EmptyHeader>
                <EmptyTitle>Registry empty</EmptyTitle>
              </EmptyHeader>
            </Empty>
          )}
        </section>
      </main>

      <InstallPluginDialog open={installOpen} onOpenChange={setInstallOpen} />
    </>
  );
}
