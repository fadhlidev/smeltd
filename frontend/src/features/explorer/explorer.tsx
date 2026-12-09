"use client";

import { useQuery } from "@tanstack/react-query";
import { FilePlus, FileUp, FolderTree, GitBranch, Layers, Search } from "lucide-react";
import { useMemo, useState } from "react";
import { toast } from "sonner";

import { Button } from "@/components/ui/button";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { InputGroup, InputGroupAddon, InputGroupInput } from "@/components/ui/input-group";
import { Skeleton } from "@/components/ui/skeleton";
import { Can } from "@/features/auth";
import { ImportDialog } from "@/features/import";
import { errorMessage } from "@/lib/smeltd/http";

import { fileTreeQuery } from "./api";
import { DeleteDialog } from "./delete-dialog";
import { FileTree } from "./file-tree";
import { NewFileDialog, type NewFileKind } from "./new-file-dialog";
import { ROOT_ID, renameTarget } from "./paths";
import { useTabsStore } from "./tabs-store";
import { buildTree, searchTree, type TreeNode } from "./tree";
import { useFileActions } from "./use-file-actions";

/**
 * The project explorer: a search field, a "new file" button and the file
 * tree, plus the dialogs its actions open. Loads the tree through TanStack
 * Query; every change refreshes it.
 */
export function Explorer() {
  const { data, error, isPending } = useQuery(fileTreeQuery);
  const [query, setQuery] = useState("");
  const [newIn, setNewIn] = useState<string | null>(null);
  const [newKind, setNewKind] = useState<NewFileKind | undefined>(undefined);
  const [toDelete, setToDelete] = useState<TreeNode | null>(null);
  const [importing, setImporting] = useState(false);

  /** Opens the guided new-file dialog in `folder` with optional preset `kind`. */
  const openNew = (folder: string, kind?: NewFileKind) => {
    setNewKind(kind);
    setNewIn(folder);
  };
  const { active, open } = useTabsStore();
  const actions = useFileActions();
  const nodes = useMemo(() => buildTree(data ?? []), [data]);
  const search = useMemo(() => searchTree(nodes, query), [nodes, query]);

  /** Applies a rename typed in the tree, or explains why it can't be done. */
  const rename = (node: TreeNode, value: string) => {
    const target = renameTarget(node.path, value);
    if (target === null) return;
    if ("error" in target) toast.error(target.error);
    else actions.move.mutate({ from: node.path, to: target.to });
  };

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="flex items-center gap-1 border-b p-2">
        <InputGroup className="h-7">
          <InputGroupAddon>
            <Search />
          </InputGroupAddon>
          <InputGroupInput
            type="search"
            aria-label="Search files"
            placeholder="Search files"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
          />
        </InputGroup>
        <Button variant="ghost" size="icon-sm" aria-label="New file" title="New pipeline, workflow, or file" onClick={() => openNew(ROOT_ID)}>
          <FilePlus />
        </Button>
        <Can need="editor">
          <Button variant="ghost" size="icon-sm" aria-label="Import" title="Import" onClick={() => setImporting(true)}>
            <FileUp />
          </Button>
        </Can>
      </div>
      <div className="min-h-0 flex-1 overflow-auto">
        {isPending ? (
          <div role="status" aria-label="Loading files" className="flex flex-col gap-1 p-2">
            <Skeleton className="h-6" />
            <Skeleton className="h-6 w-3/4" />
            <Skeleton className="h-6 w-1/2" />
          </div>
        ) : error ? (
          <ExplorerEmpty title="Can't load the files" text={errorMessage(error)} />
        ) : nodes.size === 1 ? (
          <div className="flex flex-col items-center gap-3 p-4 text-center">
            <ExplorerEmpty title="No files yet" text="Start with a pipeline or workflow." />
            <div className="flex flex-wrap justify-center gap-2">
              <Button size="sm" onClick={() => openNew(ROOT_ID, "pipeline")}>
                <Layers className="size-3.5" /> New Pipeline
              </Button>
              <Button size="sm" variant="outline" onClick={() => openNew(ROOT_ID, "workflow")}>
                <GitBranch className="size-3.5" /> New Workflow
              </Button>
            </div>
          </div>
        ) : search?.visible.size === 0 ? (
          <ExplorerEmpty title="No match" text={`No file or folder name contains "${query.trim()}".`} />
        ) : (
          <FileTree
            nodes={nodes}
            search={search}
            active={active}
            onOpen={open}
            onRename={rename}
            onDelete={setToDelete}
            onNewFile={(folder) => openNew(folder)}
          />
        )}
      </div>
      <NewFileDialog
        folder={newIn}
        initialKind={newKind}
        onClose={() => setNewIn(null)}
        onCreate={(path, content) => actions.create.mutate({ path, content }, { onSuccess: () => setNewIn(null) })}
      />
      <ImportDialog
        open={importing}
        onClose={() => setImporting(false)}
        onImported={(path) => {
          setImporting(false);
          open(path);
        }}
      />
      <DeleteDialog
        node={toDelete}
        onCancel={() => setToDelete(null)}
        onConfirm={(node) => {
          setToDelete(null);
          actions.remove.mutate({ path: node.path, folder: node.folder });
        }}
      />
    </div>
  );
}

/** A small empty state inside the explorer panel. */
function ExplorerEmpty({ title, text }: { title: string; text: string }) {
  return (
    <Empty className="p-4">
      <EmptyHeader>
        <EmptyMedia variant="icon">
          <FolderTree />
        </EmptyMedia>
        <EmptyTitle>{title}</EmptyTitle>
        <EmptyDescription>{text}</EmptyDescription>
      </EmptyHeader>
    </Empty>
  );
}
