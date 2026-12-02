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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

var workspacePVCTestContext = context.Background()

func workspacePVCTestWorker() *ubiv1alpha1.PiWorker {
	return &ubiv1alpha1.PiWorker{ObjectMeta: metav1.ObjectMeta{Name: "test-worker", Namespace: "test-ns", UID: "worker-uid"}}
}

func workspacePVCTestClaim(pw *ubiv1alpha1.PiWorker) *corev1.PersistentVolumeClaim {
	class := workspaceStorageClass
	mode := corev1.PersistentVolumeFilesystem
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: workspaceClaimName(pw), Namespace: pw.Namespace, UID: "claim-uid",
			Labels:      map[string]string{labelKeyManagedBy: labelValueManaged},
			Annotations: map[string]string{workspaceNameAnnotation: pw.Name, workspaceVersionAnnotation: workspaceVersion},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &class, VolumeMode: &mode,
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Gi")}},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound, Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Gi")}},
	}
}

// The fake API server does not allocate UIDs. Assign one on creation to model the API server.
type workspacePVCTestClient struct {
	client.Client
	creates, updates, deletes    int
	getErr, createErr, updateErr error
	beforeUpdate                 func(context.Context, client.Object) error
}

func (c *workspacePVCTestClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if c.getErr != nil {
		return c.getErr
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *workspacePVCTestClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	c.creates++
	if c.createErr != nil {
		return c.createErr
	}
	if obj.GetUID() == "" {
		obj.SetUID(types.UID("created-uid"))
	}
	return c.Client.Create(ctx, obj, opts...)
}
func (c *workspacePVCTestClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	c.updates++
	if c.updateErr != nil {
		return c.updateErr
	}
	if c.beforeUpdate != nil {
		if err := c.beforeUpdate(ctx, obj); err != nil {
			return err
		}
	}
	return c.Client.Update(ctx, obj, opts...)
}
func (c *workspacePVCTestClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	c.deletes++
	return c.Client.Delete(ctx, obj, opts...)
}
func workspacePVCTestReconciler(t *testing.T, objects ...client.Object) (*PiWorkerReconciler, *workspacePVCTestClient) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := &workspacePVCTestClient{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()}
	return &PiWorkerReconciler{Client: c, Scheme: scheme}, c
}
func workspaceWantError(t *testing.T, err error, reason string) {
	t.Helper()
	var workspaceErr *workspaceError
	if !errors.As(err, &workspaceErr) || workspaceErr.Reason != reason {
		t.Fatalf("got error %v, want workspaceError %s", err, reason)
	}
	if workspaceErr.Error() == "" || workspaceErr.Error() != workspaceErr.Message {
		t.Fatalf("error message not exposed: %+v", workspaceErr)
	}
}
func workspaceWantRequest(t *testing.T, pvc *corev1.PersistentVolumeClaim, size string) {
	t.Helper()
	got := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	want := resource.MustParse(size)
	if got.Cmp(want) != 0 {
		t.Fatalf("storage request = %s, want %s", got.String(), want.String())
	}
}

func TestWorkspacePVCName(t *testing.T) {
	pw := workspacePVCTestWorker()
	pw.Name = strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63)
	sum := sha256.Sum256([]byte(pw.Name))
	want := "pww-" + hex.EncodeToString(sum[:])[:56]
	if got := workspaceClaimName(pw); got != want || len(got) != 60 {
		t.Fatalf("name = %q, want %q", got, want)
	}
	pw.UID = "another-uid"
	if got := workspaceClaimName(pw); got != want {
		t.Fatalf("name depends on CR UID: %q", got)
	}
	pw.Name += "x"
	if workspaceClaimName(pw) == want {
		t.Fatal("name ignores suffix of long CR name")
	}
}

func TestWorkspacePVCCreate(t *testing.T) {
	for _, tc := range []struct{ storage, expected string }{{"", "1Gi"}, {"5Gi", "5Gi"}} {
		t.Run(fmt.Sprintf("storage=%s", tc.storage), func(t *testing.T) {
			pw := workspacePVCTestWorker()
			pw.Name = strings.Repeat("long-worker-", 15)
			pw.Spec.Workspace.Storage = tc.storage
			r, c := workspacePVCTestReconciler(t)
			pvc, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
			if err != nil || ready || pvc == nil {
				t.Fatalf("create got pvc=%v ready=%t err=%v", pvc, ready, err)
			}
			if pvc.Namespace != pw.Namespace || pvc.Name != workspaceClaimName(pw) || pvc.UID != "created-uid" || len(pvc.OwnerReferences) != 0 {
				t.Fatalf("incorrect metadata: %+v", pvc.ObjectMeta)
			}
			if pvc.Labels[labelKeyManagedBy] != labelValueManaged || pvc.Annotations[workspaceNameAnnotation] != pw.Name || pvc.Annotations[workspaceVersionAnnotation] != workspaceVersion {
				t.Fatalf("incorrect identity markers: %+v", pvc.ObjectMeta)
			}
			if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "longhorn" || pvc.Spec.VolumeMode == nil || *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem || !reflect.DeepEqual(pvc.Spec.AccessModes, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}) {
				t.Fatalf("incorrect PVC spec: %+v", pvc.Spec)
			}
			workspaceWantRequest(t, pvc, tc.expected)
			if pw.Status.WorkspacePVCName != pvc.Name || pw.Status.WorkspacePVCUID != string(pvc.UID) || c.creates != 1 || c.updates != 0 {
				t.Fatalf("status=%+v creates=%d updates=%d", pw.Status, c.creates, c.updates)
			}
			stored := &corev1.PersistentVolumeClaim{}
			if err := c.Get(workspacePVCTestContext, client.ObjectKeyFromObject(pvc), stored); err != nil {
				t.Fatal(err)
			}
			workspaceWantRequest(t, stored, tc.expected)
		})
	}
}

func TestWorkspacePVCExistingAndIdentity(t *testing.T) {
	pw := workspacePVCTestWorker()
	pvc := workspacePVCTestClaim(pw)
	r, c := workspacePVCTestReconciler(t, pvc)
	got, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if err != nil || !ready || got == nil || pw.Status.WorkspacePVCName != pvc.Name || pw.Status.WorkspacePVCUID != string(pvc.UID) {
		t.Fatalf("existing result pvc=%v ready=%t status=%+v err=%v", got, ready, pw.Status, err)
	}
	if c.creates != 0 || c.updates != 0 || c.deletes != 0 {
		t.Fatalf("existing PVC modified: %+v", c)
	}
	// Omitted storage must not reduce an existing request, even on a new CR UID.
	pw.UID = "recreated-worker"
	got, ready, err = r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if err != nil || !ready {
		t.Fatalf("reconnect: ready=%v err=%v", ready, err)
	}
	workspaceWantRequest(t, got, "2Gi")
}

func TestWorkspacePVCConflictsAreNeverAdopted(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*corev1.PersistentVolumeClaim)
	}{
		{"missing managed label", func(p *corev1.PersistentVolumeClaim) { delete(p.Labels, labelKeyManagedBy) }},
		{"wrong managed label", func(p *corev1.PersistentVolumeClaim) { p.Labels[labelKeyManagedBy] = "someone-else" }},
		{"missing name", func(p *corev1.PersistentVolumeClaim) { delete(p.Annotations, workspaceNameAnnotation) }},
		{"wrong name", func(p *corev1.PersistentVolumeClaim) { p.Annotations[workspaceNameAnnotation] = "another-worker" }},
		{"missing version", func(p *corev1.PersistentVolumeClaim) { delete(p.Annotations, workspaceVersionAnnotation) }},
		{"wrong version", func(p *corev1.PersistentVolumeClaim) { p.Annotations[workspaceVersionAnnotation] = "2" }},
		{"no UID", func(p *corev1.PersistentVolumeClaim) { p.UID = "" }},
		{"owner", func(p *corev1.PersistentVolumeClaim) {
			p.OwnerReferences = []metav1.OwnerReference{{Name: "someone", UID: "uid"}}
		}},
		{"deleting", func(p *corev1.PersistentVolumeClaim) {
			now := metav1.NewTime(time.Now())
			p.DeletionTimestamp = &now
			p.Finalizers = []string{"test/finalizer"}
		}},
		{"nil class", func(p *corev1.PersistentVolumeClaim) { p.Spec.StorageClassName = nil }},
		{"wrong class", func(p *corev1.PersistentVolumeClaim) { v := "other"; p.Spec.StorageClassName = &v }},
		{"nil mode", func(p *corev1.PersistentVolumeClaim) { p.Spec.VolumeMode = nil }},
		{"block mode", func(p *corev1.PersistentVolumeClaim) { v := corev1.PersistentVolumeBlock; p.Spec.VolumeMode = &v }},
		{"missing access modes", func(p *corev1.PersistentVolumeClaim) { p.Spec.AccessModes = nil }},
		{"multiple access modes", func(p *corev1.PersistentVolumeClaim) {
			p.Spec.AccessModes = append(p.Spec.AccessModes, corev1.ReadWriteMany)
		}},
		{"wrong access mode", func(p *corev1.PersistentVolumeClaim) {
			p.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}
		}},
		{"missing request", func(p *corev1.PersistentVolumeClaim) { delete(p.Spec.Resources.Requests, corev1.ResourceStorage) }},
		{"zero request", func(p *corev1.PersistentVolumeClaim) {
			p.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("0")
		}},
		{"negative request", func(p *corev1.PersistentVolumeClaim) {
			p.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("-1Gi")
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pw := workspacePVCTestWorker()
			pvc := workspacePVCTestClaim(pw)
			tc.mutate(pvc)
			r, c := workspacePVCTestReconciler(t, pvc)
			before := &corev1.PersistentVolumeClaim{}
			if err := c.Get(workspacePVCTestContext, client.ObjectKeyFromObject(pvc), before); err != nil {
				t.Fatal(err)
			}
			_, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
			workspaceWantError(t, err, "WorkspaceConflict")
			if ready || c.creates != 0 || c.updates != 0 || c.deletes != 0 || pw.Status.WorkspacePVCName != "" || pw.Status.WorkspacePVCUID != "" {
				t.Fatalf("conflicting claim was adopted or modified: ready=%v status=%+v client=%+v", ready, pw.Status, c)
			}
			stored := &corev1.PersistentVolumeClaim{}
			if err := c.Get(workspacePVCTestContext, client.ObjectKeyFromObject(pvc), stored); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(before, stored) {
				t.Fatal("conflicting PVC changed")
			}
		})
	}
}

func TestWorkspacePVCRecordedIdentity(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		statusName, statusUID string
		present               bool
		pvcUID                types.UID
		reason                string
	}{
		{"lost", "expected", "claim-uid", false, "", "WorkspaceLost"},
		{"replaced", "expected", "old-uid", true, "new-uid", "WorkspaceReplaced"},
		{"missing observed uid", "expected", "old-uid", true, "", "WorkspaceReplaced"},
		{"recorded name mismatch", "other", "old-uid", true, "claim-uid", "WorkspaceReplaced"},
		{"partial name", "expected", "", false, "", "WorkspaceLost"},
		{"partial uid", "", "old-uid", false, "", "WorkspaceLost"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pw := workspacePVCTestWorker()
			name := tc.statusName
			if name == "expected" {
				name = workspaceClaimName(pw)
			}
			pw.Status.WorkspacePVCName, pw.Status.WorkspacePVCUID = name, tc.statusUID
			var objects []client.Object
			if tc.present {
				pvc := workspacePVCTestClaim(pw)
				pvc.UID = tc.pvcUID
				objects = append(objects, pvc)
			}
			r, c := workspacePVCTestReconciler(t, objects...)
			_, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
			workspaceWantError(t, err, tc.reason)
			if ready || c.creates != 0 || c.updates != 0 || c.deletes != 0 {
				t.Fatalf("lost/replaced claim was changed: %+v", c)
			}
		})
	}
}

func TestWorkspacePVCIsNamespaceScoped(t *testing.T) {
	pw := workspacePVCTestWorker()
	other := workspacePVCTestClaim(pw)
	other.Namespace = "different-ns"
	r, c := workspacePVCTestReconciler(t, other)
	got, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if err != nil || ready || got == nil || got.Namespace != pw.Namespace || c.creates != 1 {
		t.Fatalf("same-name PVC in another namespace affected creation: pvc=%v ready=%v err=%v", got, ready, err)
	}
}

func TestWorkspacePVCInvalidConfiguration(t *testing.T) {
	for _, tc := range []struct{ name, size string }{
		{"invalid quantity", "garbage"}, {"zero", "0"}, {"negative", "-1Gi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pw := workspacePVCTestWorker()
			pw.Spec.Workspace.Storage = tc.size
			r, c := workspacePVCTestReconciler(t)
			_, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
			workspaceWantError(t, err, "InvalidWorkspace")
			if ready || c.creates != 0 || c.updates != 0 || c.deletes != 0 {
				t.Fatal("invalid configuration wrote a PVC")
			}
		})
	}
}

func TestWorkspacePVCIdentityRecordedBeforeResizeFailure(t *testing.T) {
	for _, tc := range []struct {
		name, size, reason string
		failUpdate         bool
	}{
		{name: "shrink", size: "1Gi", reason: "WorkspaceShrinkForbidden"},
		{name: "update failure", size: "4Gi", failUpdate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pw := workspacePVCTestWorker()
			pw.Spec.Workspace.Storage = tc.size
			pvc := workspacePVCTestClaim(pw)
			r, c := workspacePVCTestReconciler(t, pvc)
			updateErr := errors.New("expansion failed")
			if tc.failUpdate {
				c.updateErr = updateErr
			}
			_, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
			if tc.reason != "" {
				workspaceWantError(t, err, tc.reason)
			} else if !errors.Is(err, updateErr) {
				t.Fatalf("expansion error = %v", err)
			}
			if ready || pw.Status.WorkspacePVCName != pvc.Name || pw.Status.WorkspacePVCUID != string(pvc.UID) {
				t.Fatalf("verified identity missing after resize failure: ready=%v status=%+v", ready, pw.Status)
			}
			if err := c.Client.Delete(workspacePVCTestContext, pvc); err != nil {
				t.Fatal(err)
			}
			_, ready, err = r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
			workspaceWantError(t, err, "WorkspaceLost")
			if ready || c.creates != 0 {
				t.Fatal("lost retained PVC was recreated")
			}
		})
	}
}

func TestWorkspacePVCExpansion(t *testing.T) {
	pw := workspacePVCTestWorker()
	pw.Spec.Workspace.Storage = "4Gi"
	pvc := workspacePVCTestClaim(pw)
	pvc.Labels["unrelated"] = "preserve"
	pvc.Annotations["test/keep"] = "value"
	r, c := workspacePVCTestReconciler(t, pvc)
	got, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if err != nil || ready || got == nil || c.updates != 1 {
		t.Fatalf("expansion ready=%v err=%v updates=%d", ready, err, c.updates)
	}
	workspaceWantRequest(t, got, "4Gi")
	stored := &corev1.PersistentVolumeClaim{}
	if err := c.Get(workspacePVCTestContext, client.ObjectKeyFromObject(pvc), stored); err != nil {
		t.Fatal(err)
	}
	workspaceWantRequest(t, stored, "4Gi")
	if stored.Labels["unrelated"] != "preserve" || stored.Annotations["test/keep"] != "value" || stored.UID != pvc.UID {
		t.Fatal("expansion changed unrelated metadata")
	}
	_, ready, err = r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if err != nil || ready || c.updates != 1 {
		t.Fatalf("pending expansion ready=%v err=%v updates=%d", ready, err, c.updates)
	}
	pw.Spec.Workspace.Storage = ""
	_, ready, err = r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if err != nil || ready || c.updates != 1 {
		t.Fatalf("omitted storage while expanding ready=%v err=%v updates=%d", ready, err, c.updates)
	}
	pw.Spec.Workspace.Storage = "4Gi"
	stored.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("4Gi")
	if err := c.Status().Update(workspacePVCTestContext, stored); err != nil {
		t.Fatal(err)
	}
	_, ready, err = r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if err != nil || !ready || c.updates != 1 {
		t.Fatalf("completed expansion ready=%v err=%v updates=%d", ready, err, c.updates)
	}
	pw.Spec.Workspace.Storage = "3Gi"
	_, ready, err = r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	workspaceWantError(t, err, "WorkspaceShrinkForbidden")
	if ready || c.updates != 1 {
		t.Fatalf("shrink unexpectedly updated claim: ready=%v", ready)
	}
	pw.Spec.Workspace.Storage = ""
	got, ready, err = r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if err != nil || !ready || c.updates != 1 {
		t.Fatalf("omitted size ready=%v err=%v", ready, err)
	}
	workspaceWantRequest(t, got, "4Gi")
}

func TestWorkspacePVCPendingAndCapacity(t *testing.T) {
	for _, tc := range []struct {
		phase          corev1.PersistentVolumeClaimPhase
		size, capacity string
		ready          bool
	}{
		{corev1.ClaimPending, "2Gi", "2Gi", false},
		{corev1.ClaimBound, "2Gi", "1Gi", false},
		{corev1.ClaimBound, "2Gi", "", false},
		{corev1.ClaimBound, "2Gi", "2Gi", true},
		{corev1.ClaimBound, "", "", false},
		{corev1.ClaimBound, "", "1Gi", false},
		{corev1.ClaimBound, "", "2Gi", true},
	} {
		t.Run(fmt.Sprintf("%s-%s-%s", tc.phase, tc.size, tc.capacity), func(t *testing.T) {
			pw := workspacePVCTestWorker()
			pw.Spec.Workspace.Storage = tc.size
			pvc := workspacePVCTestClaim(pw)
			pvc.Status.Phase = tc.phase
			pvc.Status.Capacity = corev1.ResourceList{}
			if tc.capacity != "" {
				pvc.Status.Capacity[corev1.ResourceStorage] = resource.MustParse(tc.capacity)
			}
			r, c := workspacePVCTestReconciler(t, pvc)
			_, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
			if err != nil || ready != tc.ready || c.updates != 0 {
				t.Fatalf("ready=%v err=%v updates=%d", ready, err, c.updates)
			}
		})
	}
}

func TestWorkspacePVCCreateRaceIsRetryable(t *testing.T) {
	pw := workspacePVCTestWorker()
	r, c := workspacePVCTestReconciler(t)
	c.createErr = apierrors.NewAlreadyExists(schema.GroupResource{Resource: "persistentvolumeclaims"}, workspaceClaimName(pw))
	_, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if ready || !apierrors.IsAlreadyExists(err) || pw.Status.WorkspacePVCName != "" || pw.Status.WorkspacePVCUID != "" {
		t.Fatalf("create race ready=%v status=%+v err=%v", ready, pw.Status, err)
	}
}

func TestWorkspacePVCApiErrors(t *testing.T) {
	for _, stage := range []string{"get", "create", "update"} {
		t.Run(stage, func(t *testing.T) {
			pw := workspacePVCTestWorker()
			pw.Spec.Workspace.Storage = "4Gi"
			var objects []client.Object
			if stage == "update" {
				objects = append(objects, workspacePVCTestClaim(pw))
			}
			r, c := workspacePVCTestReconciler(t, objects...)
			failure := errors.New("simulated API failure")
			switch stage {
			case "get":
				c.getErr = failure
			case "create":
				c.createErr = failure
			case "update":
				c.updateErr = failure
			}
			_, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
			if ready || !errors.Is(err, failure) || c.deletes != 0 {
				t.Fatalf("stage=%s ready=%v err=%v", stage, ready, err)
			}
			if stage == "update" {
				stored := &corev1.PersistentVolumeClaim{}
				if err := c.Client.Get(workspacePVCTestContext, client.ObjectKeyFromObject(objects[0]), stored); err != nil {
					t.Fatal(err)
				}
				workspaceWantRequest(t, stored, "2Gi")
			}
		})
	}
}

func TestWorkspacePVCExpansionUsesOptimisticConcurrency(t *testing.T) {
	pw := workspacePVCTestWorker()
	pw.Spec.Workspace.Storage = "4Gi"
	pvc := workspacePVCTestClaim(pw)
	r, c := workspacePVCTestReconciler(t, pvc)
	c.beforeUpdate = func(ctx context.Context, _ client.Object) error {
		newer := &corev1.PersistentVolumeClaim{}
		if err := c.Client.Get(ctx, client.ObjectKeyFromObject(pvc), newer); err != nil {
			return err
		}
		newer.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("8Gi")
		return c.Client.Update(ctx, newer)
	}
	_, ready, err := r.reconcileWorkspacePVC(workspacePVCTestContext, pw)
	if ready || !apierrors.IsConflict(err) {
		t.Fatalf("expected retryable conflict: ready=%v err=%v", ready, err)
	}
	stored := &corev1.PersistentVolumeClaim{}
	if err := c.Get(workspacePVCTestContext, client.ObjectKeyFromObject(pvc), stored); err != nil {
		t.Fatal(err)
	}
	workspaceWantRequest(t, stored, "8Gi")
}
