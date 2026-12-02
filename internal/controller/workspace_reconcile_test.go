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
	"errors"
	"fmt"
	"reflect"
	"testing"

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// Model API-server UID allocation for PVCs and Deployments; fake.Client leaves UIDs empty.
type reconcileUIDClient struct {
	client.Client
	next    int
	nextDep int
}

func (c *reconcileUIDClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if pvc, ok := obj.(*corev1.PersistentVolumeClaim); ok && pvc.UID == "" {
		c.next++
		pvc.UID = types.UID(fmt.Sprintf("fake-pvc-uid-%d", c.next))
	}
	if dep, ok := obj.(*appsv1.Deployment); ok && dep.UID == "" {
		c.nextDep++
		dep.UID = types.UID(fmt.Sprintf("fake-deployment-uid-%d", c.nextDep))
	}
	return c.Client.Create(ctx, obj, opts...)
}

func newWorkspaceIntegration(t *testing.T, objects ...client.Object) (*PiWorkerReconciler, *reconcileUIDClient) {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{ubiv1alpha1.AddToScheme, appsv1.AddToScheme, corev1.AddToScheme, networkingv1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	c := &reconcileUIDClient{Client: fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&ubiv1alpha1.PiWorker{}, &appsv1.Deployment{}, &corev1.PersistentVolumeClaim{}).
		WithIndex(&ubiv1alpha1.PiWorker{}, workspacePVCIndex, workspacePVCIndexValues).
		WithObjects(objects...).Build()}
	return &PiWorkerReconciler{Client: c, Scheme: s, Config: Config{WorkerImage: "test:latest"}}, c
}

func workspaceIntegrationWorker() *ubiv1alpha1.PiWorker {
	pw := newTestPiWorker("reconcile-workspace", "worker-uid-1")
	pw.Status = ubiv1alpha1.PiWorkerStatus{}
	return pw
}

func workspaceIntegrationRun(t *testing.T, r *PiWorkerReconciler, pw *ubiv1alpha1.PiWorker) ctrl.Result {
	t.Helper()
	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pw)})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return result
}

func workspaceIntegrationGet[T client.Object](t *testing.T, c client.Client, key client.ObjectKey, obj T) T {
	t.Helper()
	if err := c.Get(context.Background(), key, obj); err != nil {
		t.Fatal(err)
	}
	return obj
}

func workspaceIntegrationCondition(t *testing.T, pw *ubiv1alpha1.PiWorker, condition string, status metav1.ConditionStatus, reason string) {
	t.Helper()
	got := meta.FindStatusCondition(pw.Status.Conditions, condition)
	if got == nil || got.Status != status || (reason != "" && got.Reason != reason) {
		t.Fatalf("%s condition = %+v, want status %s reason %s", condition, got, status, reason)
	}
}

func workspaceIntegrationReadyDeployment(t *testing.T, c client.Client, key client.ObjectKey) {
	t.Helper()
	dep := workspaceIntegrationGet(t, c, key, &appsv1.Deployment{})
	dep.Status = appsv1.DeploymentStatus{ObservedGeneration: dep.Generation, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1,
		Conditions: []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue}}}
	if err := c.Status().Update(context.Background(), dep); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceReconcilePendingBoundAndIdempotent(t *testing.T) {
	ctx := context.Background()
	pw := workspaceIntegrationWorker()
	r, c := newWorkspaceIntegration(t, pw)
	workspaceIntegrationRun(t, r, pw)
	key := client.ObjectKeyFromObject(pw)
	got := workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	pvcKey := client.ObjectKey{Namespace: pw.Namespace, Name: workspaceClaimName(pw)}
	pvc := workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	if pvc.UID == "" || got.Status.WorkspacePVCUID != string(pvc.UID) || got.Status.WorkspacePVCName != pvc.Name || len(pvc.OwnerReferences) != 0 {
		t.Fatalf("PVC identity/ownership: pvc=%+v status=%+v", pvc.ObjectMeta, got.Status)
	}
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "longhorn" || pvc.Spec.VolumeMode == nil || *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem || !reflect.DeepEqual(pvc.Spec.AccessModes, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}) {
		t.Fatalf("PVC spec: %+v", pvc.Spec)
	}
	q := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if q.Cmp(resource.MustParse("1Gi")) != 0 {
		t.Fatalf("initial request = %s", q.String())
	}
	depKey := client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(pw).deployment}
	dep := workspaceIntegrationGet(t, c, depKey, &appsv1.Deployment{})
	if dep.UID == "" || !workspaceReferencesClaim(dep.Spec.Template.Spec.Volumes, pvc.Name) {
		t.Fatal("Deployment missing UID or PVC")
	}
	workspaceIntegrationReadyDeployment(t, c, depKey)
	workspaceIntegrationRun(t, r, pw)
	got = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	workspaceIntegrationCondition(t, got, "WorkspaceReady", metav1.ConditionFalse, "WorkspacePending")
	workspaceIntegrationCondition(t, got, "Ready", metav1.ConditionFalse, "")
	// envtest and fake do not run a storage provisioner: explicitly simulate binding
	// and capacity, and verify insufficient capacity still blocks readiness.
	pvc.Status.Phase = corev1.ClaimBound
	pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("512Mi")}
	if err := c.Status().Update(ctx, pvc); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, pw)
	got = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	workspaceIntegrationCondition(t, got, "WorkspaceReady", metav1.ConditionFalse, "WorkspacePending")
	pvc = workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	pvc.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("1Gi")
	if err := c.Status().Update(ctx, pvc); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, pw)
	got = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	workspaceIntegrationCondition(t, got, "WorkspaceReady", metav1.ConditionTrue, "WorkspaceReady")
	workspaceIntegrationCondition(t, got, "Ready", metav1.ConditionTrue, "")
	pvc = workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	dep = workspaceIntegrationGet(t, c, depKey, &appsv1.Deployment{})
	beforePVC, beforeDep, beforeWorker := pvc.ResourceVersion, dep.ResourceVersion, got.ResourceVersion
	workspaceIntegrationRun(t, r, pw)
	pvc = workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	dep = workspaceIntegrationGet(t, c, depKey, &appsv1.Deployment{})
	got = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	if pvc.ResourceVersion != beforePVC || dep.ResourceVersion != beforeDep || got.ResourceVersion != beforeWorker || c.next != 1 {
		t.Fatalf("reconcile was not idempotent: pvc %s/%s dep %s/%s worker %s/%s creates %d", beforePVC, pvc.ResourceVersion, beforeDep, dep.ResourceVersion, beforeWorker, got.ResourceVersion, c.next)
	}

	// Expansion changes the request but readiness waits for provisioned capacity.
	got.Spec.Workspace.Storage = "2Gi"
	if err := c.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, pw)
	got = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	workspaceIntegrationCondition(t, got, "WorkspaceReady", metav1.ConditionFalse, "WorkspacePending")
	workspaceIntegrationCondition(t, got, "Ready", metav1.ConditionFalse, "")
	pvc = workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	q = pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if q.Cmp(resource.MustParse("2Gi")) != 0 || pvc.UID != types.UID(got.Status.WorkspacePVCUID) {
		t.Fatalf("expansion request or UID incorrect: %s %s", q.String(), pvc.UID)
	}
	pvc.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("2Gi")
	if err := c.Status().Update(ctx, pvc); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, pw)
	got = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	workspaceIntegrationCondition(t, got, "Ready", metav1.ConditionTrue, "")
	got.Spec.Workspace.Storage = "1Gi"
	if err := c.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, pw)
	got = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	workspaceIntegrationCondition(t, got, "WorkspaceReady", metav1.ConditionFalse, "WorkspaceShrinkForbidden")
	pvc = workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	q = pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if q.Cmp(resource.MustParse("2Gi")) != 0 {
		t.Fatalf("PVC shrunk to %s", q.String())
	}
}

// Fail only writes that attempt to record a PVC identity; the earlier token status
// write succeeds, isolating the safety barrier under test.
type workspaceFailIdentityClient struct {
	client.Client
	fail     bool
	attempts int
}

type workspaceFailIdentityWriter struct {
	client.SubResourceWriter
	owner *workspaceFailIdentityClient
}

func (c *workspaceFailIdentityClient) Status() client.SubResourceWriter {
	return &workspaceFailIdentityWriter{SubResourceWriter: c.Client.Status(), owner: c}
}

func (w *workspaceFailIdentityWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if pw, ok := obj.(*ubiv1alpha1.PiWorker); ok && pw.Status.WorkspacePVCUID != "" && w.owner.fail {
		w.owner.attempts++
		return errors.New("simulated PVC identity status failure")
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func TestWorkspaceReconcileIdentityStatusFailureBlocksDeployment(t *testing.T) {
	ctx := context.Background()
	pw := workspaceIntegrationWorker()
	r, c := newWorkspaceIntegration(t, pw)
	fault := &workspaceFailIdentityClient{Client: c, fail: true}
	r.Client = fault
	for i := 0; i < 2; i++ {
		result := workspaceIntegrationRun(t, r, pw)
		if !result.Requeue {
			t.Fatal("identity status failure must requeue")
		}
		got := workspaceIntegrationGet(t, c, client.ObjectKeyFromObject(pw), &ubiv1alpha1.PiWorker{})
		if got.Status.WorkspacePVCUID != "" || got.Status.WorkspacePVCName != "" {
			t.Fatalf("failed status write persisted identity: %+v", got.Status)
		}
		if err := c.Get(ctx, client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(pw).deployment}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
			t.Fatalf("Deployment created without durable PVC UID: %v", err)
		}
	}
	pvc := workspaceIntegrationGet(t, c, client.ObjectKey{Namespace: pw.Namespace, Name: workspaceClaimName(pw)}, &corev1.PersistentVolumeClaim{})
	if pvc.UID == "" || c.next != 1 || fault.attempts < 2 {
		t.Fatalf("failure not exercised: pvc=%s creates=%d attempts=%d", pvc.UID, c.next, fault.attempts)
	}
	fault.fail = false
	workspaceIntegrationRun(t, r, pw)
	got := workspaceIntegrationGet(t, c, client.ObjectKeyFromObject(pw), &ubiv1alpha1.PiWorker{})
	if got.Status.WorkspacePVCUID != string(pvc.UID) {
		t.Fatalf("identity not persisted on retry: %+v", got.Status)
	}
	dep := workspaceIntegrationGet(t, c, client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(pw).deployment}, &appsv1.Deployment{})
	if dep.UID == "" || !workspaceReferencesClaim(dep.Spec.Template.Spec.Volumes, pvc.Name) {
		t.Fatal("retry did not create Deployment with observed PVC")
	}
}

func TestWorkspaceReconcileRecreatedWorkerShrinkPersistsIdentity(t *testing.T) {
	ctx := context.Background()
	old := workspaceIntegrationWorker()
	old.Spec.Workspace.Storage = "2Gi"
	r, c := newWorkspaceIntegration(t, old)
	workspaceIntegrationRun(t, r, old)
	pvcKey := client.ObjectKey{Namespace: old.Namespace, Name: workspaceClaimName(old)}
	pvc := workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	dep := workspaceIntegrationGet(t, c, client.ObjectKey{Namespace: old.Namespace, Name: resourceNames(old).deployment}, &appsv1.Deployment{})
	if err := c.Delete(ctx, dep); err != nil {
		t.Fatal(err)
	}
	old = workspaceIntegrationGet(t, c, client.ObjectKeyFromObject(old), &ubiv1alpha1.PiWorker{})
	if err := c.Delete(ctx, old); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, old)
	if err := c.Get(ctx, client.ObjectKeyFromObject(old), &ubiv1alpha1.PiWorker{}); !apierrors.IsNotFound(err) {
		t.Fatalf("old worker still exists: %v", err)
	}
	newPW := workspaceIntegrationWorker()
	newPW.UID = "worker-uid-recreated"
	newPW.Spec.Workspace.Storage = "1Gi"
	if err := c.Create(ctx, newPW); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, newPW)
	got := workspaceIntegrationGet(t, c, client.ObjectKeyFromObject(newPW), &ubiv1alpha1.PiWorker{})
	workspaceIntegrationCondition(t, got, "WorkspaceReady", metav1.ConditionFalse, "WorkspaceShrinkForbidden")
	if got.Status.WorkspacePVCName != pvc.Name || got.Status.WorkspacePVCUID != string(pvc.UID) {
		t.Fatalf("shrink failure lost retained PVC identity: %+v", got.Status)
	}
	stored := workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	quantity := stored.Spec.Resources.Requests[corev1.ResourceStorage]
	if quantity.Cmp(resource.MustParse("2Gi")) != 0 || stored.UID != pvc.UID || c.next != 1 {
		t.Fatalf("retained PVC changed: %+v", stored)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: newPW.Namespace, Name: resourceNames(newPW).deployment}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("created workload with rejected shrink: %v", err)
	}
	// The persisted identity must prevent a later missing PVC from being silently recreated.
	if err := c.Delete(ctx, stored); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, newPW)
	got = workspaceIntegrationGet(t, c, client.ObjectKeyFromObject(newPW), &ubiv1alpha1.PiWorker{})
	workspaceIntegrationCondition(t, got, "WorkspaceReady", metav1.ConditionFalse, "WorkspaceLost")
	if got.Status.WorkspacePVCUID != string(pvc.UID) || c.next != 1 {
		t.Fatalf("lost claim identity or silently recreated PVC: %+v creates=%d", got.Status, c.next)
	}
}

func TestWorkspaceReconcileLostOrReplacedStopsDeployment(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		t.Run(fmt.Sprintf("replacement=%v", replacement), func(t *testing.T) {
			ctx := context.Background()
			pw := workspaceIntegrationWorker()
			r, c := newWorkspaceIntegration(t, pw)
			workspaceIntegrationRun(t, r, pw)
			key := client.ObjectKey{Namespace: pw.Namespace, Name: workspaceClaimName(pw)}
			pvc := workspaceIntegrationGet(t, c, key, &corev1.PersistentVolumeClaim{})
			oldUID := pvc.UID
			if err := c.Delete(ctx, pvc); err != nil {
				t.Fatal(err)
			}
			if replacement {
				pvc.ResourceVersion, pvc.UID = "", "replacement-uid"
				if err := c.Create(ctx, pvc); err != nil {
					t.Fatal(err)
				}
			}
			workspaceIntegrationRun(t, r, pw)
			got := workspaceIntegrationGet(t, c, client.ObjectKeyFromObject(pw), &ubiv1alpha1.PiWorker{})
			reason := "WorkspaceLost"
			if replacement {
				reason = "WorkspaceReplaced"
			}
			workspaceIntegrationCondition(t, got, "WorkspaceReady", metav1.ConditionFalse, reason)
			workspaceIntegrationCondition(t, got, "Ready", metav1.ConditionFalse, "")
			if got.Status.WorkspacePVCUID != string(oldUID) {
				t.Fatalf("lost original UID: %+v", got.Status)
			}
			dep := workspaceIntegrationGet(t, c, client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(pw).deployment}, &appsv1.Deployment{})
			if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 0 {
				t.Fatalf("unsafe workload still active: %+v", dep.Spec.Replicas)
			}
			stored := &corev1.PersistentVolumeClaim{}
			err := c.Get(ctx, key, stored)
			if replacement && (err != nil || stored.UID != "replacement-uid") {
				t.Fatalf("replacement altered: %v %v", stored.UID, err)
			}
			if !replacement && !apierrors.IsNotFound(err) {
				t.Fatalf("missing claim silently recreated: %v", err)
			}
			if c.next != 1 {
				t.Fatalf("unexpected automatic PVC creates: %d", c.next)
			}
		})
	}
}

// Change the owner after the controller's authoritative read but before its patch.
type workspaceReconcileOwnerRaceClient struct {
	client.Client
	raced    bool
	patchErr error
}

func (c *workspaceReconcileOwnerRaceClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*appsv1.Deployment); ok && !c.raced {
		c.raced = true
		current := &appsv1.Deployment{}
		if err := c.Client.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
			return err
		}
		current.OwnerReferences[0].UID = "foreign-worker"
		if err := c.Client.Update(ctx, current); err != nil {
			return err
		}
		err := c.Client.Patch(ctx, obj, patch, opts...)
		c.patchErr = err
		return err
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestWorkspaceReconcileDeploymentOwnerRaceUsesOptimisticLock(t *testing.T) {
	ctx := context.Background()
	pw := workspaceIntegrationWorker()
	r, c := newWorkspaceIntegration(t, pw)
	workspaceIntegrationRun(t, r, pw)
	depKey := client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(pw).deployment}
	before := workspaceIntegrationGet(t, c, depKey, &appsv1.Deployment{})
	if before.UID == "" {
		t.Fatal("fake Deployment must have an API-style UID")
	}
	current := workspaceIntegrationGet(t, c, client.ObjectKeyFromObject(pw), &ubiv1alpha1.PiWorker{})
	current.Spec.Model = "new-model"
	if err := c.Update(ctx, current); err != nil {
		t.Fatal(err)
	}
	race := &workspaceReconcileOwnerRaceClient{Client: c}
	r.Client = race
	result := workspaceIntegrationRun(t, r, pw)
	if !result.Requeue || !race.raced || !apierrors.IsConflict(race.patchErr) {
		t.Fatalf("expected retryable owner-race conflict: result=%+v raced=%v err=%v", result, race.raced, race.patchErr)
	}
	after := workspaceIntegrationGet(t, c, depKey, &appsv1.Deployment{})
	if after.OwnerReferences[0].UID != "foreign-worker" || !reflect.DeepEqual(before.Spec, after.Spec) {
		t.Fatalf("modified foreign Deployment: before=%+v after=%+v", before.Spec, after.Spec)
	}
	workspaceIntegrationRun(t, r, pw)
	after = workspaceIntegrationGet(t, c, depKey, &appsv1.Deployment{})
	if after.OwnerReferences[0].UID != "foreign-worker" || !reflect.DeepEqual(before.Spec, after.Spec) {
		t.Fatal("retry changed foreign Deployment")
	}
}

func TestWorkspaceReconcileInvalidConfiguration(t *testing.T) {
	for _, tc := range []struct{ name, storage string }{
		{"invalid quantity", "not-a-quantity"},
		{"zero storage", "0"},
		{"negative storage", "-1Gi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pw := workspaceIntegrationWorker()
			pw.Spec.Workspace.Storage = tc.storage
			r, c := newWorkspaceIntegration(t, pw)
			workspaceIntegrationRun(t, r, pw)
			got := workspaceIntegrationGet(t, c, client.ObjectKeyFromObject(pw), &ubiv1alpha1.PiWorker{})
			workspaceIntegrationCondition(t, got, "WorkspaceReady", metav1.ConditionFalse, "InvalidWorkspace")
			err := c.Get(context.Background(), client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(pw).deployment}, &appsv1.Deployment{})
			if !apierrors.IsNotFound(err) || c.next != 0 {
				t.Fatalf("invalid storage created workload or claim: %v creates %d", err, c.next)
			}
		})
	}
}

func TestWorkspacePVCWatchMapsAutomaticClaim(t *testing.T) {
	a := workspaceIntegrationWorker()
	b := workspaceIntegrationWorker()
	b.Name = "another-worker"
	b.UID = "worker-b"
	c := a.DeepCopy()
	c.Namespace = "elsewhere"
	c.UID = "worker-c"
	r, _ := newWorkspaceIntegration(t, a, b, c)
	for _, tc := range []struct {
		namespace, claim string
		names            []string
	}{
		{a.Namespace, workspaceClaimName(a), []string{a.Name}},
		{a.Namespace, workspaceClaimName(b), []string{b.Name}},
		{c.Namespace, workspaceClaimName(c), []string{c.Name}},
		{a.Namespace, "unrelated", nil},
	} {
		requests := r.mapWorkspacePVC(context.Background(), &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: tc.namespace, Name: tc.claim}})
		actual := map[string]bool{}
		for _, req := range requests {
			if req.Namespace != tc.namespace {
				t.Fatalf("wrong namespace: %+v", req)
			}
			actual[req.Name] = true
		}
		if len(actual) != len(tc.names) || len(requests) != len(tc.names) {
			t.Fatalf("mapped %s/%s to %v, want %v", tc.namespace, tc.claim, requests, tc.names)
		}
		for _, name := range tc.names {
			if !actual[name] {
				t.Fatalf("missing %s from %v", name, requests)
			}
		}
	}
}

func TestWorkspaceReconcileDeletionAndSameNameRecreation(t *testing.T) {
	ctx := context.Background()
	pw := workspaceIntegrationWorker()
	r, c := newWorkspaceIntegration(t, pw)
	workspaceIntegrationRun(t, r, pw)
	key := client.ObjectKeyFromObject(pw)
	pvcKey := client.ObjectKey{Namespace: pw.Namespace, Name: workspaceClaimName(pw)}
	pvc := workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	pvcUID := pvc.UID
	depKey := client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(pw).deployment}
	dep := workspaceIntegrationGet(t, c, depKey, &appsv1.Deployment{})
	dep.Status.Replicas = 1
	if err := c.Status().Update(ctx, dep); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "simulated-old-pod", Namespace: pw.Namespace, Labels: map[string]string{labelKeyWorkerUID: string(pw.UID)}}, Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "workspace", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name}}}}}}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	current := workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	if !controllerutil.ContainsFinalizer(current, workspaceProtectionFinalizer) {
		t.Fatal("missing protection finalizer")
	}
	if err := c.Delete(ctx, current); err != nil {
		t.Fatal(err)
	}
	result := workspaceIntegrationRun(t, r, pw)
	if result.RequeueAfter == 0 {
		t.Fatal("deletion did not requeue")
	}
	dep = workspaceIntegrationGet(t, c, depKey, &appsv1.Deployment{})
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 0 {
		t.Fatal("deletion did not scale Deployment to zero")
	}
	workspaceIntegrationRun(t, r, pw)
	current = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	if !controllerutil.ContainsFinalizer(current, workspaceProtectionFinalizer) {
		t.Fatal("finalizer removed while replicas remain")
	}
	dep.Status.ObservedGeneration, dep.Status.Replicas = dep.Generation, 0
	if err := c.Status().Update(ctx, dep); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, pw)
	current = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	if !controllerutil.ContainsFinalizer(current, workspaceProtectionFinalizer) {
		t.Fatal("finalizer removed while pod remains")
	}
	if err := c.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, pw)
	if err := c.Get(ctx, key, &ubiv1alpha1.PiWorker{}); !apierrors.IsNotFound(err) {
		t.Fatalf("worker not deleted after cleanup: %v", err)
	}
	pvc = workspaceIntegrationGet(t, c, pvcKey, &corev1.PersistentVolumeClaim{})
	if pvc.UID != pvcUID {
		t.Fatal("retained PVC changed during deletion")
	}
	newPW := workspaceIntegrationWorker()
	newPW.UID = "worker-uid-2"
	if err := c.Create(ctx, newPW); err != nil {
		t.Fatal(err)
	}
	workspaceIntegrationRun(t, r, newPW)
	newPW = workspaceIntegrationGet(t, c, key, &ubiv1alpha1.PiWorker{})
	if newPW.Status.WorkspacePVCName != pvc.Name || newPW.Status.WorkspacePVCUID != string(pvcUID) || c.next != 1 {
		t.Fatalf("recreated worker did not reuse PVC: %+v creates=%d", newPW.Status, c.next)
	}
	newDep := workspaceIntegrationGet(t, c, client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(newPW).deployment}, &appsv1.Deployment{})
	if !workspaceReferencesClaim(newDep.Spec.Template.Spec.Volumes, pvc.Name) {
		t.Fatal("recreated worker did not mount retained PVC")
	}
}
