// Pi extension: re-exports the baked-in @amaster.ai/pi-memory extension so the bridge can
// ship it inside the worker image and symlink it into the writable Pi agent dir at startup.
// The dependency is installed under this directory's node_modules at image build time
// (npm ci), so no runtime npm download is needed — the pod has no registry access.
//
// pi-memory defaults to <resolveHome()>/memories/{MEMORY.md,USER.md}. pi-shared's
// resolveHome() uses PI_AGENT_HOME, not PI_CODING_AGENT_DIR; worker Pods set
// PI_AGENT_HOME=/workspace/.pi/agent so the default store is on the workspace PVC.
// An explicit pi-memory.dataDir overrides this default and may be outside the PVC.
export { default } from "@amaster.ai/pi-memory/extension";
