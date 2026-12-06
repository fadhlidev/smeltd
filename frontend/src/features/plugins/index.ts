/**
 * Public surface of the Studio Plugin Manager feature.
 */
export {
  installPlugin,
  pluginCatalogQuery,
  pluginsQuery,
  togglePlugin,
  uninstallPlugin,
  type CatalogPlugin,
  type InstallPluginRequest,
  type InstalledPlugin,
} from "./api";
export { PluginsPage } from "./plugins-page";
