/** Public surface of the explorer feature: the project's files as a tree and open tabs. */
export { fileQuery, fileTreeQuery, type FileContent } from "./api";
export { Explorer } from "./explorer";
export { FileTabs } from "./file-tabs";
export { ProjectWorkspace } from "./project-workspace";
export { useTabsStore, type TabsState } from "./tabs-store";
