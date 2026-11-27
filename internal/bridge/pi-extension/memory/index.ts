// Pi extension: re-exports the baked-in @amaster.ai/pi-memory extension so the bridge can
// ship it inside the worker image and symlink it into the writable Pi agent dir at startup.
// The dependency is installed under this directory's node_modules at image build time
// (npm ci), so no runtime npm download is needed — the pod has no registry access.
//
// The memory store lives at <agentDir>/memories/{MEMORY.md,USER.md} (pi-shared's
// resolveHome() honors PI_CODING_AGENT_DIR, which the worker sets to
// /workspace/.pi/agent), so curated memory persists with the workspace across restarts.
export { default } from "@amaster.ai/pi-memory/extension";
