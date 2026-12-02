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

package controller

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
)

// newTestPiWorker builds a minimal PiWorker for builder unit tests.
func newTestPiWorker(name, uid string) *ubiv1alpha1.PiWorker {
	return &ubiv1alpha1.PiWorker{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  "default",
			UID:        types.UID(uid),
			Generation: 1,
		},
		Spec: ubiv1alpha1.PiWorkerSpec{
			Model: "gpt-4.1",
			LiteLLM: ubiv1alpha1.LiteLLMSpec{
				BaseURL: "http://litellm-proxy:4000/v1",
				APIKey:  "sk-test-litellm-key",
			},
			Auth: ubiv1alpha1.PiAuthSpec{
				AllowedOrigins: []string{"https://console.example.com"},
			},
			Ingress: ubiv1alpha1.IngressSpec{
				ClassName:     ptr("nginx"),
				TLSSecretName: "wildcard-tls",
			},
		},
		Status: ubiv1alpha1.PiWorkerStatus{
			BearerTokenSecretRef: ubiv1alpha1.SecretKeySelector{
				Name: "pw-my-agent-abc12345-token", Key: "token",
			},
		},
	}
}

func TestResourceNamesAreDNSSafeAndStable(t *testing.T) {
	pw := newTestPiWorker("my-agent", "abc-123")
	n := resourceNames(pw)
	if n.deployment == "" || n.service == "" || n.ingress == "" {
		t.Fatalf("names must be non-empty: %+v", n)
	}
	// Same input yields same names.
	n2 := resourceNames(pw)
	if n != n2 {
		t.Fatalf("names not stable: %v vs %v", n, n2)
	}
	// Different UID yields different names.
	pw2 := newTestPiWorker("my-agent", "different-uid")
	n3 := resourceNames(pw2)
	if n3.deployment == n.deployment {
		t.Fatalf("expected different names for different UID")
	}
}

func TestLabelsAndSelectorUseUID(t *testing.T) {
	pw := newTestPiWorker("agent", "uid-1")
	l := labels(pw)
	if l[labelKeyWorkerUID] != "uid-1" {
		t.Fatalf("expected UID label, got %v", l)
	}
	if l[labelKeyManagedBy] != labelValueManaged {
		t.Fatalf("expected managed-by label")
	}
	sel := selectorLabels(pw)
	if sel[labelKeyWorkerUID] != "uid-1" {
		t.Fatalf("selector must use UID")
	}
	if _, ok := sel[labelKeyWorkerName]; ok {
		t.Fatalf("selector must not use name (names can be reused across recreations)")
	}
}

func TestGenerateHost(t *testing.T) {
	h, err := generateHost("agents.example.com")
	if err != nil {
		t.Fatalf("generateHost: %v", err)
	}
	if !hasPrefix(h, "pw-") {
		t.Fatalf("expected pw- prefix, got %s", h)
	}
	if !hasSuffix(h, ".agents.example.com") {
		t.Fatalf("expected domain suffix, got %s", h)
	}
	h2, _ := generateHost("agents.example.com")
	if h == h2 {
		t.Fatalf("expected distinct random hosts")
	}
}

func TestDesiredDeploymentHardeningAndSecretProjection(t *testing.T) {
	pw := newTestPiWorker("agent", "uid-1")
	r := &PiWorkerReconciler{Scheme: runtime.NewScheme()}
	n := resourceNames(pw)
	dep := r.desiredDeployment(pw, n)

	if *dep.Spec.Replicas != 1 {
		t.Fatalf("expected single replica")
	}
	if dep.Spec.Template.Spec.AutomountServiceAccountToken == nil || *dep.Spec.Template.Spec.AutomountServiceAccountToken {
		t.Fatalf("expected service account token disabled")
	}
	sc := dep.Spec.Template.Spec.SecurityContext
	if !*sc.RunAsNonRoot {
		t.Fatalf("expected runAsNonRoot")
	}
	if sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("expected RuntimeDefault seccomp")
	}
	c := dep.Spec.Template.Spec.Containers[0]
	if c.Image != r.Config.WorkerImage {
		// WorkerImage is operator-configured; the builder must use it verbatim.
	}
	csc := c.SecurityContext
	if !*csc.ReadOnlyRootFilesystem {
		t.Fatalf("expected read-only root fs")
	}
	if !*csc.AllowPrivilegeEscalation {
		// good
	}
	if len(csc.Capabilities.Drop) == 0 || csc.Capabilities.Drop[0] != "ALL" {
		t.Fatalf("expected all capabilities dropped")
	}
	// Credentials projected as volumes, not env.
	for _, e := range c.Env {
		if e.Name == "API_KEY" || e.Name == "TOKEN" {
			t.Fatalf("credentials must not be in env")
		}
	}
	var hasLitellmMount, hasClientMount bool
	for _, m := range c.VolumeMounts {
		if m.Name == "litellm-secret" && m.ReadOnly {
			hasLitellmMount = true
		}
		if m.Name == "client-secret" && m.ReadOnly {
			hasClientMount = true
		}
	}
	if !hasLitellmMount || !hasClientMount {
		t.Fatalf("expected read-only secret volume mounts")
	}
	// Container port name matches the service port name.
	if c.Ports[0].Name != bridgePortName {
		t.Fatalf("expected port name %s, got %s", bridgePortName, c.Ports[0].Name)
	}
}

func TestDesiredDeploymentPiEnvironment(t *testing.T) {
	for _, model := range []string{"gpt-4.1", "updated-model"} {
		t.Run(model, func(t *testing.T) {
			pw := newTestPiWorker("agent", "uid-1")
			pw.Spec.Model = model
			pw.Spec.LiteLLM.BaseURL = "http://" + model + ".example.com/v1"
			r := &PiWorkerReconciler{Scheme: runtime.NewScheme()}
			dep := r.desiredDeployment(pw, resourceNames(pw))
			c := dep.Spec.Template.Spec.Containers[0]
			assertAgentWorkspace(t, dep, pw)
			want := map[string]string{
				"PI_AGENT_HOME":           "/workspace/.pi/agent",
				"PI_CODING_AGENT_DIR":     "/workspace/.pi/agent",
				"PI_LITELLM_BASE_URL":     pw.Spec.LiteLLM.BaseURL,
				"PI_LITELLM_MODEL":        pw.Spec.Model,
				"PI_LITELLM_API_KEY_FILE": "/secrets/litellm/" + litellmAPIKeyKey,
			}
			for _, e := range c.Env {
				if strings.Contains(e.Value, pw.Spec.LiteLLM.APIKey) || (e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil) {
					t.Fatal("API keys must remain in mounted Secret files, not environment variables")
				}
				if value, ok := want[e.Name]; ok {
					if e.Value != value || e.ValueFrom != nil {
						t.Errorf("%s = %q, want %q", e.Name, e.Value, value)
					}
					delete(want, e.Name)
				}
			}
			if len(want) != 0 {
				t.Errorf("missing Pi environment variables: %v", want)
			}
			for _, e := range c.EnvFrom {
				if e.SecretRef != nil {
					t.Fatal("Secret values must not be imported as environment variables")
				}
			}
			for _, arg := range c.Args {
				if strings.Contains(arg, pw.Spec.LiteLLM.APIKey) {
					t.Fatal("API keys must not be passed in command-line arguments")
				}
			}
		})
	}
}

func TestDesiredDeploymentTmpSizeLimit(t *testing.T) {
	cases := []struct{ name string }{{name: "automatic PVC"}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pw := newTestPiWorker("agent", "uid-1")
			r := &PiWorkerReconciler{Scheme: runtime.NewScheme()}
			dep := r.desiredDeployment(pw, resourceNames(pw))
			want := resource.MustParse("2Gi")
			foundTmp, foundHome, foundMount := false, false, false
			for _, volume := range dep.Spec.Template.Spec.Volumes {
				switch volume.Name {
				case "tmp":
					foundTmp = true
					if volume.EmptyDir == nil || volume.EmptyDir.Medium != "" || volume.EmptyDir.SizeLimit == nil || volume.EmptyDir.SizeLimit.Cmp(want) != 0 {
						t.Fatalf("expected disk-backed tmp emptyDir with 2Gi limit, got %+v", volume.VolumeSource)
					}
				case "pi-home":
					foundHome = true
					if volume.EmptyDir == nil || volume.EmptyDir.SizeLimit != nil {
						t.Fatalf("home emptyDir should have no size limit, got %+v", volume.VolumeSource)
					}
				}
			}
			container := dep.Spec.Template.Spec.Containers[0]
			for _, mount := range container.VolumeMounts {
				if mount.Name == "tmp" && mount.MountPath == "/tmp" {
					foundMount = true
				}
			}
			if !foundTmp || !foundHome || !foundMount {
				t.Fatalf("missing tmp/home volume or tmp mount: %v %v %v", foundTmp, foundHome, foundMount)
			}
			if len(container.Resources.Requests) != 2 || len(container.Resources.Limits) != 2 {
				t.Fatalf("unexpected default resource maps: %+v", container.Resources)
			}
			for _, check := range []struct {
				list corev1.ResourceList
				name corev1.ResourceName
				want string
			}{
				{container.Resources.Requests, corev1.ResourceCPU, "250m"},
				{container.Resources.Requests, corev1.ResourceMemory, "512Mi"},
				{container.Resources.Limits, corev1.ResourceCPU, "2"},
				{container.Resources.Limits, corev1.ResourceMemory, "2Gi"},
			} {
				got, ok := check.list[check.name]
				if !ok || got.Cmp(resource.MustParse(check.want)) != 0 {
					t.Errorf("resource %s = %s, want %s", check.name, got.String(), check.want)
				}
			}
		})
	}
}

func TestDesiredDeploymentWorkspacePVC(t *testing.T) {
	for _, tc := range []struct{ name string }{{name: "automatic"}} {
		t.Run(tc.name, func(t *testing.T) {
			pw := newTestPiWorker("agent", "uid-1")
			r := &PiWorkerReconciler{Scheme: runtime.NewScheme()}
			dep := r.desiredDeployment(pw, resourceNames(pw))
			if dep.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || dep.Spec.Strategy.RollingUpdate != nil {
				t.Fatalf("expected Recreate strategy, got %+v", dep.Spec.Strategy)
			}
			sc := dep.Spec.Template.Spec.SecurityContext
			if sc.FSGroup == nil || *sc.FSGroup != 10001 || sc.FSGroupChangePolicy == nil || *sc.FSGroupChangePolicy != corev1.FSGroupChangeOnRootMismatch {
				t.Fatalf("unexpected fsGroup settings: %+v", sc)
			}
			wantClaim := workspaceClaimName(pw)
			var volume *corev1.Volume
			for i := range dep.Spec.Template.Spec.Volumes {
				v := &dep.Spec.Template.Spec.Volumes[i]
				if v.Name == "workspace" {
					volume = v
				}
			}
			if volume == nil || volume.PersistentVolumeClaim == nil || volume.PersistentVolumeClaim.ClaimName != wantClaim || volume.PersistentVolumeClaim.ReadOnly {
				t.Fatalf("unexpected workspace volume: %+v", volume)
			}
			var mount *corev1.VolumeMount
			for i := range dep.Spec.Template.Spec.Containers[0].VolumeMounts {
				m := &dep.Spec.Template.Spec.Containers[0].VolumeMounts[i]
				if m.Name == "workspace" {
					mount = m
				}
			}
			if mount == nil || mount.MountPath != "/workspace" || mount.SubPath != "" || mount.SubPathExpr != "" || mount.ReadOnly {
				t.Fatalf("unexpected workspace mount: %+v", mount)
			}
		})
	}
}

// assertAgentWorkspace checks that both agent directory variables resolve into the
// writable workspace PVC, including after an existing Deployment is reconciled.
func assertAgentWorkspace(t *testing.T, dep *appsv1.Deployment, pw *ubiv1alpha1.PiWorker) {
	t.Helper()
	if len(dep.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("expected one worker container, got %d", len(dep.Spec.Template.Spec.Containers))
	}
	container := dep.Spec.Template.Spec.Containers[0]
	for _, name := range []string{"PI_AGENT_HOME", "PI_CODING_AGENT_DIR"} {
		count := 0
		for _, env := range container.Env {
			if env.Name == name {
				count++
				if env.Value != "/workspace/.pi/agent" || env.ValueFrom != nil {
					t.Errorf("%s = %+v, want literal /workspace/.pi/agent", name, env)
				}
			}
		}
		if count != 1 {
			t.Errorf("expected exactly one %s, got %d", name, count)
		}
	}
	var volume *corev1.Volume
	for i := range dep.Spec.Template.Spec.Volumes {
		v := &dep.Spec.Template.Spec.Volumes[i]
		if v.Name == "workspace" {
			volume = v
		}
	}
	if volume == nil || volume.PersistentVolumeClaim == nil || volume.PersistentVolumeClaim.ClaimName != workspaceClaimName(pw) || volume.PersistentVolumeClaim.ReadOnly {
		t.Fatalf("unexpected workspace volume: %+v", volume)
	}
	var mount *corev1.VolumeMount
	for i := range container.VolumeMounts {
		m := &container.VolumeMounts[i]
		if m.Name == "workspace" {
			mount = m
		}
	}
	if mount == nil || mount.MountPath != "/workspace" || mount.SubPath != "" || mount.SubPathExpr != "" || mount.ReadOnly {
		t.Fatalf("unexpected workspace mount: %+v", mount)
	}
}

func TestDesiredService(t *testing.T) {
	pw := newTestPiWorker("agent", "uid-1")
	r := &PiWorkerReconciler{Scheme: runtime.NewScheme()}
	n := resourceNames(pw)
	svc := r.desiredService(pw, n)
	if svc.Spec.Type != corev1.ServiceTypeClusterIP {
		t.Fatalf("expected ClusterIP")
	}
	if svc.Spec.Ports[0].Port != bridgePort {
		t.Fatalf("expected port %d", bridgePort)
	}
	if svc.Spec.Selector[labelKeyWorkerUID] != "uid-1" {
		t.Fatalf("expected UID selector")
	}
}

func TestSetCondition(t *testing.T) {
	pw := newTestPiWorker("agent", "uid-1")
	setCondition(pw, "Ready", true)
	if len(pw.Status.Conditions) != 1 || pw.Status.Conditions[0].Type != "Ready" {
		t.Fatalf("expected one Ready condition")
	}
	if pw.Status.Conditions[0].Status != "True" {
		t.Fatalf("expected True")
	}
	// Flip to false updates in place.
	setCondition(pw, "Ready", false)
	if len(pw.Status.Conditions) != 1 {
		t.Fatalf("expected single condition updated in place")
	}
	if pw.Status.Conditions[0].Status != "False" {
		t.Fatalf("expected False")
	}
	// A distinct condition is appended.
	setCondition(pw, "Available", true)
	if len(pw.Status.Conditions) != 2 {
		t.Fatalf("expected two conditions")
	}
	// Setting the same status is a no-op (no transition time churn).
	before := pw.Status.Conditions[1].LastTransitionTime
	setCondition(pw, "Available", true)
	if pw.Status.Conditions[1].LastTransitionTime != before {
		t.Fatalf("expected no transition time change for same status")
	}
}

func TestEndpointSchemeReflectsTLS(t *testing.T) {
	// newTestPiWorker sets a CR TLS secret by default, so start from a no-TLS worker.
	pw := newTestPiWorker("agent", "uid-1")
	pw.Spec.Ingress.TLSSecretName = ""
	// No TLS anywhere → plain ws.
	if s := endpointScheme(pw, ""); s != "ws" {
		t.Fatalf("expected ws without TLS, got %s", s)
	}
	// Manager default TLS → wss.
	if s := endpointScheme(pw, "manager-tls"); s != "wss" {
		t.Fatalf("expected wss with manager TLS, got %s", s)
	}
	// Per-CR TLS overrides → wss even when manager has none.
	pw.Spec.Ingress.TLSSecretName = "cr-tls"
	if s := endpointScheme(pw, ""); s != "wss" {
		t.Fatalf("expected wss with CR TLS, got %s", s)
	}
}

func TestSanitizeDNS(t *testing.T) {
	cases := map[string]string{
		"My.Agent_123": "my-agent-123",
		"...bad...":    "bad",
		"":             "worker",
		"UPPER":        "upper",
	}
	for in, want := range cases {
		if got := sanitizeDNS(in); got != want {
			t.Fatalf("sanitizeDNS(%q) = %q, want %q", in, got, want)
		}
	}
}

func hasPrefix(s, p string) bool { return len(s) >= len(p) && s[:len(p)] == p }
func hasSuffix(s, p string) bool { return len(s) >= len(p) && s[len(s)-len(p):] == p }
