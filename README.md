# piworker

The **PiWorker** operator runs the [Pi coding agent](https://pi.dev) in headless RPC mode and
exposes an authenticated WebSocket endpoint through an internal Kubernetes Service.

## Architecture

```mermaid
flowchart TB
    subgraph cluster["Kubernetes cluster"]
        subgraph sys["piworker-system"]
            ctrl["Controller manager"]
        end
        subgraph agents["agents namespace"]
            workload["Worker pod"]
            bridge["Bridge (Go)"]
            pi["Pi coding agent"]
            litellm["LiteLLM proxy"]
            service["ClusterIP Service"]
        end
        creator["PiWorker creator"]
        pvc["Longhorn PVC<br/>workspace + agent configuration"]

        creator -- "creates PiWorker CR" --> ctrl
        ctrl -- "reconciles" --> workload
        ctrl -- "provisions" --> pvc
        workload --> bridge --> pi
        workload -. "mounts /workspace" .-> pvc
        pi -- "model traffic" --> litellm --> llm["upstream LLMs"]
        client["In-cluster client"] -- "bearer token" --> service --> bridge
    end
```


## Built with

- **Go 1.26** — the controller manager and the bridge binary
  ([controller-runtime](https://pkg.go.dev/sigs.k8s.io/controller-runtime) +
  [Kubebuilder](https://book.kubebuilder.io/) scaffolding).
- **Kubebuilder** — CRD generation, controller scaffolding, RBAC markers, envtest.
- **Kustomize** — deployment manifests (`config/`), per-environment patches.
- **Docker / BuildKit** — two images: an Alpine-based controller (`Dockerfile`) and a
  Node-based worker (`Dockerfile.worker`).
- **Node.js 22 + `@earendil-works/pi-coding-agent`** — the real Pi coding agent baked
  into the worker image, plus a baked-in LiteLLM provider extension.
- **LiteLLM** — OpenAI-compatible proxy the agent routes model traffic through.
- **Longhorn** — a per-PiWorker ReadWriteOnce PVC persists the agent workspace and
  configuration.
- **envtest** — controller behavior tests against a local Kubernetes API server (`make test`).

## Description

Each `PiWorker` custom resource makes the operator reconcile a hardened, single-replica
workload that runs:

1. the real `pi --mode rpc` coding agent (JSONL over stdin/stdout), and
2. a small Go **bridge** (`cmd/bridge`) that maps that JSONL protocol to an authenticated
   WebSocket endpoint at `/v1/rpc`.

The agent routes model traffic through a **LiteLLM** OpenAI-compatible proxy. The bridge
exposes the agent via an internal ClusterIP Service. The operator publishes
`ws://<service>.<namespace>.svc:8080/v1/rpc` in `.status.endpoint`; it does not create
an Ingress or provide a public endpoint. This `ws://` connection is plaintext, including
the bearer token; use trusted networking and appropriate transport encryption.

Pi's RPC protocol is bidirectional JSONL, not JSON-RPC; the bridge is a transparent transport
and does not reinterpret Pi commands or events. One WebSocket text frame is one Pi command
JSON object; one Pi stdout JSONL record becomes one outbound text frame. See the
[Pi RPC mode docs](https://pi.dev/docs/latest/rpc).

### Why two images

- `Dockerfile` builds the **controller manager** (Alpine-based, reconciles resources).
- `Dockerfile.worker` builds the **worker image** (the bridge binary + the pinned
  `@earendil-works/pi-coding-agent` + Node + tools + a baked-in LiteLLM provider
  extension). The controller uses the operator-configured image by default; trusted
  PiWorker authors can override it with `spec.workerImage`.

### Prerequisites

- Go 1.26+
- Docker (or Podman)
- A Kubernetes cluster with Longhorn installed and a working StorageClass named `longhorn`
  for automatically provisioned workspaces. Its capacity and provisioning must be available.
- A reachable **LiteLLM** proxy exposing the OpenAI-compatible `/v1` API.

### Configuration

The manager requires `--worker-image` (set via `WORKER_IMAGE` in
`config/manager/manager.yaml`):

- `--worker-image` — the worker image built from `Dockerfile.worker`.
- `--worker-image-pull-secret` (optional) — name of a same-namespace
  `kubernetes.io/dockerconfigjson` Secret the worker Pod uses to pull the worker image.
- `--ingress-domain` and `--ingress-tls-secret` are accepted only as deprecated no-ops
  for compatibility with existing manager deployments.
Legacy NFS manager arguments are no longer supported; remove them from external deployment
manifests before starting the new manager, or it will fail to start.


### Building the two images

Replace these example image references with your registry and new tags:

```sh
CONTROLLER_IMG=registry.example.com/piworker-controller:v1
WORKER_IMG=registry.example.com/piworker-worker:v1

# Controller manager image (Dockerfile)
make docker-build docker-push IMG="$CONTROLLER_IMG"

# Worker image (Dockerfile.worker). This first builds the Linux bridge in bin/bridge.
make docker-build-worker docker-push-worker WORKER_IMG="$WORKER_IMG"
```

On an arm64 host building for an amd64 cluster, add `PLATFORM=linux/amd64` to both build
commands and also add `BRIDGE_GOARCH=amd64` to the worker build command.

Use new, distinct image tags when releasing changes. Before deploying, set `WORKER_IMAGE` in
`config/manager/manager.yaml` to the intended worker image.
An explicit `spec.workerImage` takes precedence over that manager default and must also be
updated where used. `make deploy IMG=...` changes the controller image, not `WORKER_IMAGE`.

Before deploying or recreating a workload from an older installation, stop writers and back up
any data you need to keep while it is still accessible, including hidden files and any existing
memory. A Deployment update replaces the worker Pod and disconnects existing clients; the old
`/home/pi` emptyDir disappears with the Pod. Back up memory stored there (and any custom memory
location) **before release or Pod replacement**. Memory is not automatically migrated to the
new default location. Stop the old manager and clean up your old workspace resources yourself
before deploying the new manager or recreating the PiWorker. Old workspace data is **not
automatically transferred**. An ephemeral workspace can disappear when its Pod is removed, so
back it up first. Do not delete a retained Longhorn claim or its namespace if you intend to reuse
its data; PVC retention is not a backup.

For a private controller image, create `piworker-system` and the manager image pull Secret in
that namespace before deployment, as described in [Getting Started](#getting-started). Install
the CRD and deploy the controller with the new controller tag:

```sh
make install
make deploy IMG="$CONTROLLER_IMG"
kubectl rollout status deployment/piworker-controller-manager -n piworker-system
```

The manager manifest uses the `controller:latest` Kustomize placeholder so `make deploy IMG=...`
can substitute the chosen image. Worker Pods use `IfNotPresent`, so reusing a mutable tag may
leave an old image running. `make install` regenerates CRD/RBAC manifests; `make deploy` also
updates `config/manager/kustomization.yaml`. Both may download build tools.

### Verifying the worker runtime

The worker installs Pi **1.6.1** on Node.js 22 (Pi requires >=22.19.0); the LiteLLM
extension dependencies currently pin Pi **1.4.0**. It includes `bash`, `git`, `ripgrep`, `fd-find` (Debian's
`fdfind`, recognized by Pi), and CA certificates so search tools need no runtime download.
Project-specific tools such as Python, compilers, or browsers are not required for RPC startup.

The existing smoke script requires those versions to match, so its version check currently
fails until the image and extension dependency pins are aligned. Once aligned, build and test
the real Pi subprocess without network access or real model credentials:

```sh
make docker-build-worker WORKER_IMG=piworker-worker:pi-1.4.0-rpc-test

docker run --rm --network=none --read-only --cap-drop=ALL \
  --security-opt=no-new-privileges \
  --tmpfs /tmp:rw,nosuid,nodev,mode=1777 \
  --tmpfs /home/pi:rw,nosuid,nodev,uid=10001,gid=10001 \
  --tmpfs /workspace:rw,nosuid,nodev,uid=10001,gid=10001 \
  --mount "type=bind,src=$PWD/hack/test-worker-rpc.mjs,dst=/rpc-smoke.mjs,readonly" \
  --entrypoint node piworker-worker:pi-1.4.0-rpc-test /rpc-smoke.mjs
```

The smoke test runs as the image's non-root user, loads the baked-in LiteLLM extension,
checks model discovery and RPC with and without explicit provider/model flags, and executes
the preinstalled tools through RPC `bash`. A loopback-only mock verifies that Pi sends the
configured model and file-backed API key and consumes a streamed response. No real LiteLLM
service, paid model, or Kubernetes ingress is exercised.

### Running Pi directly inside a worker Pod

The controller sets `PI_CODING_AGENT_DIR`, `PI_AGENT_HOME`, `PI_LITELLM_BASE_URL`,
`PI_LITELLM_MODEL`, and `PI_LITELLM_API_KEY_FILE` on the worker container so `kubectl exec`
shells and the bridge's RPC subprocess share the same configuration. API keys remain in mounted
Secret files; `/login` is not needed for this LiteLLM provider.

For an existing Pod created by an older controller, configure the current shell manually
(replace the two placeholders with the PiWorker spec values):

```sh
export PI_CODING_AGENT_DIR=/workspace/.pi/agent
export PI_AGENT_HOME=/workspace/.pi/agent
export PI_LITELLM_BASE_URL='<spec.litellm.baseURL>'
export PI_LITELLM_MODEL='<spec.model>'
export PI_LITELLM_API_KEY_FILE=/secrets/litellm/api-key
pi --provider litellm --model "$PI_LITELLM_MODEL"
```

The permanent fix requires deploying the updated **controller**, which reconciles the new
container environment and rolls an eligible worker Pod. Follow the backup and old-resource
cleanup instructions above before deployment or recreation. Rebuilding only the worker image
does not change an existing Pod's environment. If a PiWorker explicitly sets `spec.workerImage`,
update that field when releasing a new worker image; it overrides the manager default.

### Creating a PiWorker

The LiteLLM API key is provided **inline** in the spec; the controller copies it into a
controller-owned Secret (deleted with the `PiWorker`) and projects that Secret into the worker
Pod as a file — no `kubectl create secret` for it is needed. The client bearer token is
**auto-generated** by the controller into an owned Secret and exposed in
`.status.bearerTokenSecretRef`.

Create the `agents` namespace if it does not exist. If the worker image lives in a private
registry, create a `kubernetes.io/dockerconfigjson` pull Secret in that namespace. Substitute
your registry server, username and password for these examples:

```sh
kubectl create namespace agents
REGISTRY_SERVER=registry.example.com
REGISTRY_USER=example-user
# Set REGISTRY_PASSWORD securely in your shell first.
kubectl create secret docker-registry pull-secret -n agents \
  --docker-server="$REGISTRY_SERVER" \
  --docker-username="$REGISTRY_USER" \
  --docker-password="$REGISTRY_PASSWORD"
```

Protect the registry credentials; command arguments may be visible to local users.

Apply a `PiWorker`:

```yaml
apiVersion: ubi.pi.dev/v1alpha1
kind: PiWorker
metadata:
  name: my-agent
  namespace: agents
spec:
  model: glm-5.3-flash
  litellm:
    baseURL: http://litellm-proxy.default.svc:4000/v1
    apiKey: sk-litellm-REPLACE-ME      # inline; projected into the Pod via an owned Secret
  auth: {}
```

The worker image and pull Secret default to the manager flags above; override them per CR with
`spec.workerImage` / `spec.workerImagePullSecret`.

Read the generated endpoint, Service name, and auto-generated bearer token:

```sh
kubectl get piworker my-agent -n agents -o jsonpath='{.status.endpoint}'
# ws://<service>.agents.svc:8080/v1/rpc

SERVICE=$(kubectl get piworker my-agent -n agents -o jsonpath='{.status.serviceName}')
TOKEN_SECRET=$(kubectl get piworker my-agent -n agents -o jsonpath='{.status.bearerTokenSecretRef.name}')
TOKEN=$(kubectl get secret "$TOKEN_SECRET" -n agents -o jsonpath='{.data.token}' | base64 -d)
```

From a client with access to cluster Service DNS and networking, connect to `.status.endpoint`
with a WebSocket client that sends `Authorization: Bearer <token>`. For local development,
authorized `kubectl` users can instead forward the Service in a separate terminal:

```sh
kubectl port-forward -n agents "service/$SERVICE" 8080:8080
# Connect to ws://127.0.0.1:8080/v1/rpc with Authorization: Bearer <token>.
```

Each direction carries native Pi JSONL (one command/event per message). For example, send
`{"id":"req-1","type":"get_state"}` and read the response. Direct RPC `bash` remains supported.
The ClusterIP endpoint is not directly reachable by clients outside the cluster. External access
requires an independently managed, secured proxy or tunnel. The operator does not configure one.
The Service uses plaintext `ws://`, so the token and RPC data are unencrypted on that hop; protect
it with trusted networking and transport encryption as appropriate, including between any proxy
and the Service. A port-forward is for authorized local access, not a public TLS endpoint.

During reconciliation the operator checks the deterministic legacy Ingress name and the name
previously recorded in `.status.ingressName`, deleting either if controlled by the PiWorker.
Other Ingresses are not deleted automatically. Existing operator-managed public URLs stop working;
switch clients to the internal Service or arrange your own secured access before upgrading.
`spec.ingress` is retained but ignored, and `.status.host` and `.status.ingressName` are legacy
fields that are cleared after cleanup. The existing bearer-token Secret is retained; read its
reference from status rather than assuming a name.

### Security boundary

A `PiWorker` runs an agent that executes **arbitrary code in its own workspace**. Treat each
instance as a remote-code-execution sandbox:

- The workload runs non-root, read-only root fs, dropped capabilities, RuntimeDefault seccomp,
  and no Kubernetes service-account token.
- The bridge checks a bearer token before WebSocket upgrade. A `?token=` query parameter is
  also accepted and takes precedence over the header; prefer the header because URLs can be
  logged. A token holder can send RPC `bash` commands, so protect the token as a code-execution
  credential. Although the bridge has Origin checks, the operator does not pass
  `spec.auth.allowedOrigins` to it: configurable browser Origin restrictions are currently
  unsupported. With its default configuration the bridge rejects requests carrying an Origin
  header; non-browser clients without one are allowed. Do not rely on the CR field to protect
  a separately exposed route.
- One active session per pod (a Pi session is stateful and owns one subprocess).
- The 2Gi `/tmp` emptyDir size limit is subject to kubelet eviction and filesystem accounting;
  it is not a guaranteed hard per-write quota. Node disk pressure may cause earlier eviction.
- The bridge appends a constitution to the Pi system prompt. Its 100 MiB per-file and ten
  repeated-operation limits are prompt instructions, not enforced security or resource quotas;
  the agent can disobey them. They do not restrict direct RPC `bash` commands.
- Restrict worker egress to DNS and the LiteLLM endpoint via a NetworkPolicy in production.

### Workspace persistence

By default, the operator provisions a **Longhorn** PVC in the PiWorker's namespace and mounts it
at `/workspace`. The claim uses StorageClass `longhorn`, `ReadWriteOnce`, and a request of `1Gi`
for a newly created PVC unless `spec.workspace.storage` specifies another positive Kubernetes
storage quantity (for example `10Gi`). Changes to an existing automatic PVC's requested size
only support expansion, not shrinking; expansion also requires support from the StorageClass
and storage provider. Omitting `storage` does not reset an existing PVC to `1Gi`.

The automatic claim survives deletion of the PiWorker and is reused when a PiWorker with the
**same name in the same namespace** is recreated. Its name is `pww-` followed by the first 56
hex characters of the SHA-256 hash of the full PiWorker name; it is also reported in status.
The PVC's identity matters: do not replace, delete or manually pre-create it. Selecting a
user-provided PVC or a subPath is not supported. Pi's writable agent configuration is in
`/workspace/.pi/agent`. The worker Pod sets both `PI_CODING_AGENT_DIR` and `PI_AGENT_HOME` to
that directory. The baked-in pi-memory extension uses pi-shared's `resolveHome()`, which reads
`PI_AGENT_HOME`, not `PI_CODING_AGENT_DIR`. Without an explicit `pi-memory.dataDir`, its default
files are `/workspace/.pi/agent/memories/MEMORY.md` and
`/workspace/.pi/agent/memories/USER.md`, on the workspace PVC. An explicit `pi-memory.dataDir`
still overrides the default; a custom path outside the PVC is not guaranteed to persist. Other
memory or dreaming extensions using pi-shared's `resolveHome()` are also affected by
`PI_AGENT_HOME`; paths that interpolate this variable may resolve differently. Existing memory
is not automatically migrated; see the backup warning above.

This memory persistence is separate from Pi session persistence: the bridge still starts Pi with
`--no-session`, so its sessions are not persisted or restored. The Deployment uses `Recreate` to
avoid overlap during a rollout; it is not a distributed lock. RWO allows multiple Pods on the
same node, and manual Pod deletion or forced node cleanup can still cause overlapping writers.

**Retention is not a backup.** Deleting the PVC or its backing Longhorn volume, or deleting
its namespace, can destroy the workspace; the PV's reclaim policy determines what happens to
the backing storage after claim deletion. Storage failure, administrative actions, or lost
Longhorn replicas can also cause data loss. Back up and test restoration separately before
upgrades and routinely thereafter. Do not delete the namespace or claim while expecting the
operator to preserve its contents.

Longhorn workspaces are not automatically shared with other frontends or synchronized with
previous shared directories.

## Getting Started

Use the prerequisites, two-image build, configuration, and deployment instructions above.
The current `config/manager/manager.yaml` expects a `pull-secret` in `piworker-system` for
its own controller image and sets `WORKER_IMAGE_PULL_SECRET` to `pull-secret` for worker Pods.
For private images, create the corresponding registry Secrets separately in `piworker-system`
and every PiWorker namespace. For example, before deploying a private controller image, create
the namespace if needed and use your registry credentials:

```sh
kubectl create namespace piworker-system
REGISTRY_SERVER=registry.example.com
REGISTRY_USER=example-user
# Set REGISTRY_PASSWORD securely in your shell first.
kubectl create secret docker-registry pull-secret -n piworker-system \
  --docker-server="$REGISTRY_SERVER" \
  --docker-username="$REGISTRY_USER" \
  --docker-password="$REGISTRY_PASSWORD"
```

Command arguments may expose credentials to local users. If a pull Secret is not needed, adjust
the manager's `imagePullSecrets` and `WORKER_IMAGE_PULL_SECRET` configuration. The deployer
needs permission to install cluster-scoped CRDs and RBAC as well as namespaced resources.

For the sample, create the `agents` namespace, set `model`, `litellm.baseURL` and
`litellm.apiKey` in `config/samples/ubi_v1alpha1_piworker.yaml`, and create the worker pull
Secret there if needed. The inline key is readable in the PiWorker spec. Then apply and inspect:

```sh
kubectl apply -k config/samples/
kubectl get piworker my-agent -n agents -o yaml
kubectl get pvc -n agents
kubectl get pods -n agents
```

The YAML output includes the inline API key; handle it as sensitive data. Check the PiWorker's
`Ready` and `WorkspaceReady` conditions and `.status.workspacePVCName`; inspect the Pod and
PVC events if provisioning or startup is pending. See [Creating a PiWorker](#creating-a-piworker)
for the token and connection commands.

To run the repository's Go/envtest suite:

```sh
make test
```

This target regenerates manifests and code, runs `go fmt` and `go vet`, may download tools and
Kubernetes envtest binaries, and writes `cover.out`. Run it in an appropriate working tree.

### To Uninstall
**Delete the instances (CRs) from the cluster:**

```sh
kubectl delete -k config/samples/
```

**Delete the APIs(CRDs) from the cluster:**

```sh
make uninstall
```

**UnDeploy the controller from the cluster:**

```sh
make undeploy
```

## Project Distribution

Following the options to release and provide this solution to the users.

### By providing a bundle with all YAML files

1. Set `WORKER_IMAGE` and pull Secret settings in `config/manager/manager.yaml`, then build
   the installer for the published controller image:

```sh
make build-installer IMG="$CONTROLLER_IMG"
```

This target regenerates manifests and code, updates `config/manager/kustomization.yaml`, and
writes `dist/install.yaml` with the Kustomize resources. It does not install Longhorn or create
registry pull Secrets.

2. Using the installer

Users can just run 'kubectl apply -f <URL for YAML BUNDLE>' to install
the project, i.e.:

```sh
kubectl apply -f https://raw.githubusercontent.com/<org>/piworker/<tag or branch>/dist/install.yaml
```

### By providing a Helm Chart

1. Build the chart using the optional helm plugin

```sh
kubebuilder edit --plugins=helm/v2-alpha
```

2. See that a chart was generated under 'dist/chart', and users
can obtain this solution from there.

**NOTE:** If you change the project, you need to update the Helm Chart
using the same command above to sync the latest changes. Furthermore,
if you create webhooks, you need to use the above command with
the '--force' flag and manually ensure that any custom configuration
previously added to 'dist/chart/values.yaml' or 'dist/chart/manager/manager.yaml'
is manually re-applied afterwards.

## Contributing
// TODO(user): Add detailed information on how you would like others to contribute to this project

**NOTE:** Run `make help` for more information on all potential `make` targets

More information can be found via the [Kubebuilder Documentation](https://book.kubebuilder.io/introduction.html)

## License

Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

