/*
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
*/

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// SecretKeySelector references a key in a same-namespace Secret. The controller never reads
// the Secret value; kubelet projects it into the worker Pod.
type SecretKeySelector struct {
	// name of the Secret holding the credential.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// key inside the Secret that holds the credential value.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Key string `json:"key"`
}

// LiteLLMSpec configures the OpenAI-compatible LiteLLM proxy the Pi agent routes model
// traffic through. The API key is provided inline and projected into the worker Pod from a
// controller-owned Secret that is garbage-collected with this PiWorker.
type LiteLLMSpec struct {
	// baseURL is the OpenAI-compatible LiteLLM endpoint, e.g. http://litellm-proxy:4000/v1.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=2048
	BaseURL string `json:"baseURL"`

	// apiKey is the LiteLLM API key value (e.g. sk-litellm-...). The controller projects it
	// into the worker Pod via a controller-owned Secret that is deleted with this PiWorker.
	// The value is never placed in the Pod env or argv — only the mounted file is read at
	// request time. Note the key is stored in the PiWorker spec and is therefore visible to
	// anyone who can read PiWorker objects.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	APIKey string `json:"apiKey"`
}

// PiAuthSpec configures client authentication to the bridge's internal WebSocket endpoint.
// The bearer token is auto-generated in an owned Secret and exposed in
// .status.bearerTokenSecretRef; it gates who may drive the agent.
type PiAuthSpec struct {
	// allowedOrigins is currently not passed to the worker by the operator and cannot be
	// used to configure browser Origin restrictions. The bridge's default rejects browser
	// connections with an Origin header; non-browser clients without Origin are allowed.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	AllowedOrigins []string `json:"allowedOrigins,omitempty"`
}

// IngressSpec is retained for compatibility with older PiWorker resources. It is ignored;
// the operator no longer creates public ingress routes.
type IngressSpec struct {
	// className is a deprecated, ignored IngressClass name.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	ClassName *string `json:"className,omitempty"`

	// tlsSecretName is a deprecated, ignored TLS Secret name.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	TLSSecretName string `json:"tlsSecretName,omitempty"`
}

// WorkspaceSpec describes the agent's working directory. Defaults to an ephemeral emptyDir
// that is erased when the Pod is recreated.
type WorkspaceSpec struct {
	// persistentVolumeClaimName, when set, mounts an existing same-namespace PVC at
	// /workspace for durable work. When omitted an emptyDir is used.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	PersistentVolumeClaimName string `json:"persistentVolumeClaimName,omitempty"`

	// subPath, when set, mounts only this subdirectory within the PVC at /workspace
	// instead of the PVC root. The subdirectory must already exist on the backing volume;
	// subPath does not auto-create it. Use this to share one PVC across PiWorkers, each
	// pinned to a different subdirectory. Has no effect when persistentVolumeClaimName is
	// unset (emptyDir workspace) or with operator-wide NFS (which bakes the per-PiWorker
	// subdirectory into the volume path directly).
	// +optional
	// +kubebuilder:validation:MaxLength=253
	SubPath string `json:"subPath,omitempty"`
}

// PiWorkerSpec defines the desired state of PiWorker
type PiWorkerSpec struct {
	// model is the LiteLLM model name the agent uses, e.g. "gpt-4.1" or "claude-sonnet-4".
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Model string `json:"model"`

	// litellm configures the OpenAI-compatible LiteLLM endpoint and credentials.
	// +kubebuilder:validation:Required
	LiteLLM LiteLLMSpec `json:"litellm"`

	// auth configures client authentication to the internal agent endpoint.
	// +kubebuilder:validation:Required
	Auth PiAuthSpec `json:"auth"`

	// ingress is deprecated and ignored. Retained for compatibility with older resources.
	// +optional
	Ingress IngressSpec `json:"ingress,omitempty"`

	// workspace configures the agent working directory.
	// +optional
	Workspace WorkspaceSpec `json:"workspace,omitempty"`

	// workerImage overrides the operator-configured worker image for this PiWorker. When
	// omitted, the manager --worker-image default applies. Setting this lets a PiWorker
	// author run an arbitrary container image in the agent Pod, so the PiWorker namespace
	// must be trusted.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	WorkerImage string `json:"workerImage,omitempty"`

	// workerImagePullSecret, when set together with workerImage, is the name of a
	// same-namespace Secret of type kubernetes.io/dockerconfigjson the worker Pod uses to
	// pull workerImage from a private registry. When omitted the manager
	// --worker-image-pull-secret default applies.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	WorkerImagePullSecret string `json:"workerImagePullSecret,omitempty"`

	// resources optionally overrides compute resources for the worker Pod. The controller
	// applies conservative defaults when omitted.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
}

// PiWorkerStatus defines the observed state of PiWorker.
type PiWorkerStatus struct {
	// observedGeneration is the generation most recently reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// host is a deprecated legacy public hostname. It is no longer populated.
	// +optional
	Host string `json:"host,omitempty"`

	// endpoint is the internal WebSocket URL: ws://<service>.<namespace>.svc:8080/v1/rpc.
	// It uses plaintext; the bearer token and traffic are not encrypted on this connection.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// workloadName is the name of the managed Deployment.
	// +optional
	WorkloadName string `json:"workloadName,omitempty"`

	// serviceName is the name of the managed Service.
	// +optional
	ServiceName string `json:"serviceName,omitempty"`

	// ingressName is a deprecated legacy Ingress name. It is no longer populated.
	// +optional
	IngressName string `json:"ingressName,omitempty"`

	// bearerTokenSecretRef is the controller-owned Secret/key holding the auto-generated
	// client bearer token. Clients present it as `Authorization: Bearer <token>` to the
	// internal endpoint. Retrieve it with:
	//   kubectl get secret <name> -n <ns> -o jsonpath='{.data.<key>}' | base64 -d
	// +optional
	BearerTokenSecretRef SecretKeySelector `json:"bearerTokenSecretRef,omitempty"`

	// conditions represent the current state of the PiWorker resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=piw
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Endpoint",type=string,JSONPath=`.status.endpoint`,priority=10

// PiWorker is the Schema for the piworkers API
type PiWorker struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of PiWorker
	// +required
	Spec PiWorkerSpec `json:"spec"`

	// status defines the observed state of PiWorker
	// +optional
	Status PiWorkerStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// PiWorkerList contains a list of PiWorker
type PiWorkerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []PiWorker `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &PiWorker{}, &PiWorkerList{})
		return nil
	})
}
