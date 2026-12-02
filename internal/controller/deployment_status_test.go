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
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type staleDeploymentCache struct {
	client.Client
	deployment *appsv1.Deployment
}

func (c *staleDeploymentCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if dep, ok := obj.(*appsv1.Deployment); ok && key == client.ObjectKeyFromObject(c.deployment) {
		c.deployment.DeepCopyInto(dep)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

type defaultingDeploymentClient struct {
	client.Client
}

func (c *defaultingDeploymentClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if dep, ok := obj.(*appsv1.Deployment); ok {
		// Simulate an API-server default being restored in its patch response.
		dep.Spec.Template.Spec.EnableServiceLinks = ptr(true)
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestDeploymentDefaultOnlyPatchDoesNotBlockReadiness(t *testing.T) {
	pw := newCleanupWorker()
	builder := &PiWorkerReconciler{Config: Config{WorkerImage: "piworker-worker:test"}}
	n := resourceNames(pw)
	dep := builder.desiredDeployment(pw, n)
	prepareCleanupDeployment(pw, dep)
	dep.Spec.Template.Spec.EnableServiceLinks = ptr(true)
	r, c := newCleanupReconciler(t, pw, dep)
	r.Client = &defaultingDeploymentClient{Client: c}
	desired := r.desiredDeployment(pw, n)
	desired.OwnerReferences = []metav1.OwnerReference{cleanupOwnerReference(pw)}
	changed, err := r.createOrUpdateWithResult(cleanupCtx, desired, &appsv1.Deployment{})
	if err != nil {
		t.Fatal(err)
	}
	if changed {
		t.Fatal("an API-default-only patch was treated as a new rollout")
	}
}

func TestReadyWaitsWhenDeploymentCacheIsStale(t *testing.T) {
	pw := newCleanupWorker()
	pw.Status.WorkloadName = resourceNames(pw).deployment
	r := &PiWorkerReconciler{}
	dep := r.desiredDeployment(pw, resourceNames(pw))
	prepareCleanupDeployment(pw, dep)
	dep.Generation = 7
	dep.Status.ObservedGeneration = 7
	dep.Status.Replicas = 1
	dep.Status.UpdatedReplicas = 1
	dep.Status.AvailableReplicas = 1
	dep.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue}}
	for i := range dep.Spec.Template.Spec.Volumes {
		if dep.Spec.Template.Spec.Volumes[i].Name == "tmp" {
			dep.Spec.Template.Spec.Volumes[i].EmptyDir.SizeLimit = nil
		}
	}
	r, c := newCleanupReconciler(t, pw, dep)
	// Create the claim before reconciliation so readiness is not blocked by PVC creation.
	if _, _, err := r.reconcileWorkspacePVC(cleanupCtx, pw); err != nil {
		t.Fatal(err)
	}
	cached := &appsv1.Deployment{}
	if err := c.Get(cleanupCtx, client.ObjectKeyFromObject(dep), cached); err != nil {
		t.Fatal(err)
	}
	r.Client = &staleDeploymentCache{Client: c, deployment: cached}
	r.APIReader = c
	_, got := reconcileCleanup(t, r, pw)
	workspace := meta.FindStatusCondition(got.Status.Conditions, "WorkspaceReady")
	if workspace == nil || workspace.Status != metav1.ConditionTrue {
		t.Fatalf("WorkspaceReady = %#v, want True", workspace)
	}
	assertCleanupConditions(t, got, false)
	ready := meta.FindStatusCondition(got.Status.Conditions, "Ready")
	if ready == nil || ready.Status != metav1.ConditionFalse {
		t.Fatalf("stale cached Deployment yielded Ready = %#v", ready)
	}
	updated := &appsv1.Deployment{}
	if err := c.Get(cleanupCtx, client.ObjectKeyFromObject(dep), updated); err != nil {
		t.Fatal(err)
	}
	for _, volume := range updated.Spec.Template.Spec.Volumes {
		if volume.Name == "tmp" && volume.EmptyDir != nil && volume.EmptyDir.SizeLimit != nil {
			return
		}
	}
	t.Fatal("expected actual Deployment to receive the tmp limit")
}

func TestReadyWaitsForUpdatedDeployment(t *testing.T) {
	cases := []struct {
		name              string
		observed          int64
		replicas, updated int32
		want              metav1.ConditionStatus
	}{
		{name: "generation not observed", observed: 6, replicas: 1, updated: 1, want: metav1.ConditionFalse},
		{name: "old pod still available", observed: 7, replicas: 1, updated: 0, want: metav1.ConditionFalse},
		{name: "old pod still terminating", observed: 7, replicas: 2, updated: 1, want: metav1.ConditionFalse},
		{name: "rollout complete", observed: 7, replicas: 1, updated: 1, want: metav1.ConditionTrue},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pw := newCleanupWorker()
			pw.Status.WorkloadName = resourceNames(pw).deployment
			r := &PiWorkerReconciler{}
			dep := r.desiredDeployment(pw, resourceNames(pw))
			prepareCleanupDeployment(pw, dep)
			dep.Generation = 7
			dep.Status.ObservedGeneration = tc.observed
			dep.Status.Replicas = tc.replicas
			dep.Status.UpdatedReplicas = tc.updated
			dep.Status.AvailableReplicas = 1
			dep.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue}}
			r, c := newCleanupReconciler(t, pw, dep)
			if err := c.Get(cleanupCtx, client.ObjectKeyFromObject(pw), pw); err != nil {
				t.Fatal(err)
			}
			if err := r.updateStatus(cleanupCtx, pw, nil, false); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(cleanupCtx, client.ObjectKeyFromObject(pw), pw); err != nil {
				t.Fatal(err)
			}
			ready := meta.FindStatusCondition(pw.Status.Conditions, "Ready")
			if ready == nil || ready.Status != tc.want {
				t.Fatalf("Ready = %#v, want %s", ready, tc.want)
			}
		})
	}
}
