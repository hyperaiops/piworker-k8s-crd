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
	"testing"

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

var workspaceTestContext = context.Background()

func workspaceTestWorker(deleting bool) *ubiv1alpha1.PiWorker {
	pw := &ubiv1alpha1.PiWorker{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "agents", UID: types.UID("current-uid")}}
	if deleting {
		now := metav1.Now()
		pw.DeletionTimestamp = &now
		pw.Finalizers = []string{workspaceProtectionFinalizer, "other.example/finalizer"}
	}
	return pw
}

func workspaceTestReconciler(t *testing.T, objects ...client.Object) *PiWorkerReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{ubiv1alpha1.AddToScheme, appsv1.AddToScheme, corev1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return &PiWorkerReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build(), Scheme: scheme}
}

func workspaceTestFetchWorker(t *testing.T, r *PiWorkerReconciler, pw *ubiv1alpha1.PiWorker) *ubiv1alpha1.PiWorker {
	t.Helper()
	got := &ubiv1alpha1.PiWorker{}
	if err := r.Get(workspaceTestContext, client.ObjectKeyFromObject(pw), got); err != nil {
		t.Fatal(err)
	}
	return got
}

func workspaceTestDeployment(pw *ubiv1alpha1.PiWorker, replicas int32) *appsv1.Deployment {
	controller := true
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: resourceNames(pw).deployment, Namespace: pw.Namespace, UID: "deployment-uid", Generation: 2,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: ubiv1alpha1.GroupVersion.String(), Kind: "PiWorker", Name: pw.Name, UID: pw.UID, Controller: &controller}}},
		Spec: appsv1.DeploymentSpec{Replicas: &replicas}, Status: appsv1.DeploymentStatus{ObservedGeneration: 2},
	}
}

func workspaceTestVolume(claim string) corev1.Volume {
	return corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}}
}

func workspaceTestRS(pw *ubiv1alpha1.PiWorker, replicas int32, claim string) *appsv1.ReplicaSet {
	return &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "set", Namespace: pw.Namespace, Generation: 2},
		Spec:   appsv1.ReplicaSetSpec{Replicas: &replicas, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Volumes: []corev1.Volume{workspaceTestVolume(claim)}}}},
		Status: appsv1.ReplicaSetStatus{ObservedGeneration: 2}}
}

func workspaceTestPod(pw *ubiv1alpha1.PiWorker, claim string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: pw.Namespace}, Spec: corev1.PodSpec{Volumes: []corev1.Volume{workspaceTestVolume(claim)}}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
}

func TestWorkspaceFinalizer(t *testing.T) {
	pw := workspaceTestWorker(false)
	pw.Finalizers = []string{"other.example/finalizer"}
	r := workspaceTestReconciler(t, pw)
	pw = workspaceTestFetchWorker(t, r, pw)
	changed, err := r.ensureWorkspaceFinalizer(workspaceTestContext, pw)
	if err != nil || !changed || len(pw.Finalizers) != 2 || !controllerutil.ContainsFinalizer(pw, workspaceProtectionFinalizer) {
		t.Fatalf("add finalizer: changed=%v err=%v finalizers=%v", changed, err, pw.Finalizers)
	}
	changed, err = r.ensureWorkspaceFinalizer(workspaceTestContext, pw)
	if err != nil || changed {
		t.Fatalf("idempotent finalizer: changed=%v err=%v", changed, err)
	}
	deleting := workspaceTestWorker(true)
	deleting.Finalizers = nil
	changed, err = r.ensureWorkspaceFinalizer(workspaceTestContext, deleting)
	if err != nil || changed || len(deleting.Finalizers) != 0 {
		t.Fatalf("deleting object acquired finalizer: changed=%v err=%v", changed, err)
	}
}

func TestWorkspaceFinalizerConflict(t *testing.T) {
	pw := workspaceTestWorker(false)
	r := workspaceTestReconciler(t, pw)
	stale := workspaceTestFetchWorker(t, r, pw)
	fresh := stale.DeepCopy()
	fresh.Finalizers = []string{"other.example/finalizer"}
	if err := r.Update(workspaceTestContext, fresh); err != nil {
		t.Fatal(err)
	}
	changed, err := r.ensureWorkspaceFinalizer(workspaceTestContext, stale)
	if changed || !apierrors.IsConflict(err) || len(stale.Finalizers) != 0 {
		t.Fatalf("expected conflict and unmodified input: changed=%v err=%v finalizers=%v", changed, err, stale.Finalizers)
	}
}

func TestWorkspaceDeletionScalesAndWaitsForPods(t *testing.T) {
	pw := workspaceTestWorker(true)
	dep := workspaceTestDeployment(pw, 1)
	pod := workspaceTestPod(pw, "workspace")
	pod.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
	pod.Finalizers = []string{"example.com/hold"}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "workspace", Namespace: pw.Namespace}}
	r := workspaceTestReconciler(t, pw, dep, pod, claim)
	pw = workspaceTestFetchWorker(t, r, pw)
	done, err := r.reconcileWorkspaceDeletion(workspaceTestContext, pw)
	if err != nil || done {
		t.Fatalf("scale should wait: done=%v err=%v", done, err)
	}
	gotDep := &appsv1.Deployment{}
	if err := r.Get(workspaceTestContext, client.ObjectKeyFromObject(dep), gotDep); err != nil || gotDep.Spec.Replicas == nil || *gotDep.Spec.Replicas != 0 {
		t.Fatalf("Deployment not scaled to zero: dep=%v err=%v", gotDep, err)
	}
	if err := r.Delete(workspaceTestContext, pod); err != nil {
		t.Fatal(err)
	}
	done, err = r.reconcileWorkspaceDeletion(workspaceTestContext, pw)
	if err != nil || done {
		t.Fatalf("terminating pod should block: done=%v err=%v", done, err)
	}
	gotPod := &corev1.Pod{}
	if err := r.Get(workspaceTestContext, client.ObjectKeyFromObject(pod), gotPod); err != nil {
		t.Fatal(err)
	}
	gotPod.Finalizers = nil
	if err := r.Update(workspaceTestContext, gotPod); err != nil {
		t.Fatal(err)
	}
	done, err = r.reconcileWorkspaceDeletion(workspaceTestContext, pw)
	if err != nil || !done {
		t.Fatalf("cleanup should complete: done=%v err=%v", done, err)
	}
	got := workspaceTestFetchWorker(t, r, pw)
	if controllerutil.ContainsFinalizer(got, workspaceProtectionFinalizer) || !controllerutil.ContainsFinalizer(got, "other.example/finalizer") {
		t.Fatalf("unexpected finalizers: %v", got.Finalizers)
	}
	if err := r.Get(workspaceTestContext, client.ObjectKeyFromObject(claim), &corev1.PersistentVolumeClaim{}); err != nil {
		t.Fatalf("PVC was removed: %v", err)
	}
}

func TestWorkspaceDeletionConservativeCases(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*ubiv1alpha1.PiWorker) []client.Object
		done  bool
	}{
		{"absent deployment and pod", func(pw *ubiv1alpha1.PiWorker) []client.Object { return nil }, true},
		{"absent deployment but pod remains", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			p := workspaceTestPod(pw, "other")
			p.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
			return []client.Object{p}
		}, false},
		{"absent deployment but set active", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			rs := workspaceTestRS(pw, 1, "other")
			rs.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
			return []client.Object{rs}
		}, false},
		{"wrong owner despite label", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			d := workspaceTestDeployment(pw, 1)
			d.OwnerReferences[0].UID = "old"
			d.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
			return []client.Object{d}
		}, true},
		{"wrong owner kind", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			d := workspaceTestDeployment(pw, 1)
			d.OwnerReferences[0].Kind = "Other"
			return []client.Object{d}
		}, true},
		{"wrong owner group", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			d := workspaceTestDeployment(pw, 1)
			d.OwnerReferences[0].APIVersion = "other.dev/v1"
			return []client.Object{d}
		}, true},
		{"owner not controller", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			d := workspaceTestDeployment(pw, 1)
			d.OwnerReferences[0].Controller = nil
			return []client.Object{d}
		}, true},
		{"stale deployment status", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			d := workspaceTestDeployment(pw, 0)
			d.Status.ObservedGeneration = 1
			return []client.Object{d}
		}, false},
		{"deployment still has replicas", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			d := workspaceTestDeployment(pw, 0)
			d.Status.Replicas = 1
			return []client.Object{d}
		}, false},
		{"unlabeled owned set active", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			d := workspaceTestDeployment(pw, 0)
			rs := workspaceTestRS(pw, 1, "other")
			c := true
			rs.OwnerReferences = []metav1.OwnerReference{{Kind: "Deployment", UID: d.UID, Controller: &c}}
			return []client.Object{d, rs}
		}, false},
		{"zero set status stale", func(pw *ubiv1alpha1.PiWorker) []client.Object {
			rs := workspaceTestRS(pw, 0, "other")
			rs.Status.ObservedGeneration = 1
			rs.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
			return []client.Object{rs}
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pw := workspaceTestWorker(true)
			objects := append(tt.setup(pw), pw)
			r := workspaceTestReconciler(t, objects...)
			pw = workspaceTestFetchWorker(t, r, pw)
			done, err := r.reconcileWorkspaceDeletion(workspaceTestContext, pw)
			if err != nil || done != tt.done {
				t.Fatalf("done=%v, want %v; err=%v", done, tt.done, err)
			}
			if !done {
				got := workspaceTestFetchWorker(t, r, pw)
				if !controllerutil.ContainsFinalizer(got, workspaceProtectionFinalizer) {
					t.Fatal("premature finalizer removal")
				}
			}
			if tt.name == "wrong owner despite label" || tt.name == "wrong owner kind" || tt.name == "wrong owner group" || tt.name == "owner not controller" {
				d := &appsv1.Deployment{}
				if err := r.Get(workspaceTestContext, client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(pw).deployment}, d); err != nil || d.Spec.Replicas == nil || *d.Spec.Replicas != 1 {
					t.Fatalf("modified foreign deployment: %v, %v", d, err)
				}
			}
		})
	}
}

func TestWorkspaceConsumers(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*ubiv1alpha1.PiWorker) client.Object
		clear bool
	}{
		{"foreign deployment", func(pw *ubiv1alpha1.PiWorker) client.Object {
			d := workspaceTestDeployment(pw, 1)
			d.OwnerReferences[0].UID = "old"
			d.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
			d.Spec.Template.Spec.Volumes = []corev1.Volume{workspaceTestVolume("claim")}
			return d
		}, false},
		{"current deployment owner without label", func(pw *ubiv1alpha1.PiWorker) client.Object {
			d := workspaceTestDeployment(pw, 1)
			d.Spec.Template.Spec.Volumes = []corev1.Volume{workspaceTestVolume("claim")}
			return d
		}, true},
		{"foreign zero deployment observed", func(pw *ubiv1alpha1.PiWorker) client.Object {
			d := workspaceTestDeployment(pw, 0)
			d.OwnerReferences = nil
			d.Spec.Template.Spec.Volumes = []corev1.Volume{workspaceTestVolume("claim")}
			return d
		}, true},
		{"foreign zero deployment not observed", func(pw *ubiv1alpha1.PiWorker) client.Object {
			d := workspaceTestDeployment(pw, 0)
			d.OwnerReferences = nil
			d.Status.ObservedGeneration = 1
			d.Spec.Template.Spec.Volumes = []corev1.Volume{workspaceTestVolume("claim")}
			return d
		}, false},
		{"foreign active set", func(pw *ubiv1alpha1.PiWorker) client.Object { return workspaceTestRS(pw, 1, "claim") }, false},
		{"foreign zero set with replicas", func(pw *ubiv1alpha1.PiWorker) client.Object {
			rs := workspaceTestRS(pw, 0, "claim")
			rs.Status.Replicas = 1
			return rs
		}, false},
		{"foreign zero set stopped", func(pw *ubiv1alpha1.PiWorker) client.Object { return workspaceTestRS(pw, 0, "claim") }, true},
		{"current set by label", func(pw *ubiv1alpha1.PiWorker) client.Object {
			rs := workspaceTestRS(pw, 1, "claim")
			rs.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
			return rs
		}, false},
		{"foreign running pod", func(pw *ubiv1alpha1.PiWorker) client.Object { return workspaceTestPod(pw, "claim") }, false},
		{"foreign terminal pod", func(pw *ubiv1alpha1.PiWorker) client.Object {
			p := workspaceTestPod(pw, "claim")
			p.Status.Phase = corev1.PodSucceeded
			return p
		}, true},
		{"foreign terminating terminal pod", func(pw *ubiv1alpha1.PiWorker) client.Object {
			p := workspaceTestPod(pw, "claim")
			p.Status.Phase = corev1.PodSucceeded
			now := metav1.Now()
			p.DeletionTimestamp = &now
			p.Finalizers = []string{"hold"}
			return p
		}, false},
		{"current pod by label", func(pw *ubiv1alpha1.PiWorker) client.Object {
			p := workspaceTestPod(pw, "claim")
			p.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
			return p
		}, false},
		{"different claim", func(pw *ubiv1alpha1.PiWorker) client.Object { return workspaceTestPod(pw, "another") }, true},
		{"different namespace", func(pw *ubiv1alpha1.PiWorker) client.Object {
			p := workspaceTestPod(pw, "claim")
			p.Namespace = "elsewhere"
			return p
		}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pw := workspaceTestWorker(false)
			obj := tt.setup(pw)
			r := workspaceTestReconciler(t, pw, obj)
			clear, err := r.workspaceConsumersClear(workspaceTestContext, pw, "claim")
			if err != nil || clear != tt.clear {
				t.Fatalf("clear=%v, want %v; err=%v", clear, tt.clear, err)
			}
			got := obj.DeepCopyObject().(client.Object)
			if err := r.Get(workspaceTestContext, client.ObjectKeyFromObject(obj), got); err != nil {
				t.Fatalf("foreign consumer removed: %v", err)
			}
		})
	}
}

func TestWorkspaceConsumersDeploymentGenerationAndOwnerChain(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*appsv1.Deployment, *appsv1.ReplicaSet, *corev1.Pod) []client.Object
		clear  bool
	}{
		{"current chain", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			return []client.Object{d, rs, p}
		}, true},
		{"old RS points to previous Deployment UID", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			rs.OwnerReferences[0].UID = "old-deployment"
			return []client.Object{d, rs, p}
		}, false},
		{"old Pod with stopped old RS", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			rs.OwnerReferences[0].UID = "old-deployment"
			rs.Spec.Replicas = ptr(int32(0))
			return []client.Object{d, rs, p}
		}, false},
		{"old Pod without RS", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			return []client.Object{d, p}
		}, false},
		{"no Deployment with RS", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			return []client.Object{rs, p}
		}, false},
		{"no Deployment only Pod", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			return []client.Object{p}
		}, false},
		{"deployment has no UID", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			d.UID = ""
			return []client.Object{d, rs, p}
		}, false},
		{"different name same CR owner", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			d.Name = "other"
			d.Spec.Template.Spec.Volumes = []corev1.Volume{workspaceTestVolume("claim")}
			return []client.Object{d}
		}, false},
		{"deleting deployment", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			now := metav1.Now()
			d.DeletionTimestamp = &now
			d.Finalizers = []string{"hold"}
			return []client.Object{d, rs, p}
		}, false},
		{"RS wrong owner kind", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			rs.OwnerReferences[0].Kind = "Other"
			return []client.Object{d, rs, p}
		}, false},
		{"RS wrong owner name", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			rs.OwnerReferences[0].Name = "other"
			return []client.Object{d, rs, p}
		}, false},
		{"RS wrong owner group", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			rs.OwnerReferences[0].APIVersion = "other.dev/v1"
			return []client.Object{d, rs, p}
		}, false},
		{"RS not controlled", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			rs.OwnerReferences[0].Controller = nil
			return []client.Object{d, rs, p}
		}, false},
		{"RS lacks UID", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			rs.UID = ""
			return []client.Object{d, rs, p}
		}, false},
		{"RS lacks worker label", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			rs.Labels = nil
			return []client.Object{d, rs, p}
		}, false},
		{"Pod wrong owner UID", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			p.OwnerReferences[0].UID = "old-set"
			return []client.Object{d, rs, p}
		}, false},
		{"old terminating terminal Pod", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			p.OwnerReferences[0].UID = "old-set"
			p.Status.Phase = corev1.PodSucceeded
			now := metav1.Now()
			p.DeletionTimestamp = &now
			p.Finalizers = []string{"hold"}
			return []client.Object{d, rs, p}
		}, false},
		{"old terminal Pod", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			p.OwnerReferences[0].UID = "old-set"
			p.Status.Phase = corev1.PodSucceeded
			return []client.Object{d, rs, p}
		}, true},
		{"Pod wrong owner name", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			p.OwnerReferences[0].Name = "other"
			return []client.Object{d, rs, p}
		}, false},
		{"Pod wrong owner kind", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			p.OwnerReferences[0].Kind = "Other"
			return []client.Object{d, rs, p}
		}, false},
		{"Pod wrong owner group", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			p.OwnerReferences[0].APIVersion = "other.dev/v1"
			return []client.Object{d, rs, p}
		}, false},
		{"Pod not controlled", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			p.OwnerReferences[0].Controller = nil
			return []client.Object{d, rs, p}
		}, false},
		{"Pod lacks worker label", func(d *appsv1.Deployment, rs *appsv1.ReplicaSet, p *corev1.Pod) []client.Object {
			p.Labels = nil
			return []client.Object{d, rs, p}
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pw := workspaceTestWorker(false)
			d := workspaceTestDeployment(pw, 1)
			rs := workspaceTestRS(pw, 1, "claim")
			rs.UID = "set-uid"
			rs.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
			c := true
			rs.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: d.Name, UID: d.UID, Controller: &c}}
			p := workspaceTestPod(pw, "claim")
			p.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
			p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: &c}}
			objects := append(tt.mutate(d, rs, p), pw)
			r := workspaceTestReconciler(t, objects...)
			clear, err := r.workspaceConsumersClear(workspaceTestContext, pw, "claim")
			if err != nil || clear != tt.clear {
				t.Fatalf("clear=%v, want %v; err=%v", clear, tt.clear, err)
			}
		})
	}
}

func TestWorkspaceDeletionForeignDeploymentStillChecksOwnConsumers(t *testing.T) {
	for _, kind := range []string{"none", "pod", "set"} {
		t.Run(kind, func(t *testing.T) {
			pw := workspaceTestWorker(true)
			dep := workspaceTestDeployment(pw, 1)
			dep.OwnerReferences[0].UID = "foreign"
			objects := []client.Object{pw, dep}
			switch kind {
			case "pod":
				p := workspaceTestPod(pw, "claim")
				p.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
				objects = append(objects, p)
			case "set":
				rs := workspaceTestRS(pw, 1, "claim")
				rs.Labels = map[string]string{labelKeyWorkerUID: string(pw.UID)}
				objects = append(objects, rs)
			}
			r := workspaceTestReconciler(t, objects...)
			pw = workspaceTestFetchWorker(t, r, pw)
			done, err := r.reconcileWorkspaceDeletion(workspaceTestContext, pw)
			if err != nil || done != (kind == "none") {
				t.Fatalf("done=%v err=%v", done, err)
			}
			got := &appsv1.Deployment{}
			if err := r.Get(workspaceTestContext, client.ObjectKeyFromObject(dep), got); err != nil || got.Spec.Replicas == nil || *got.Spec.Replicas != 1 {
				t.Fatalf("foreign Deployment modified: %v %v", got, err)
			}
		})
	}
}

func TestWorkspaceDeletionWithoutProtectionFinalizer(t *testing.T) {
	pw := workspaceTestWorker(true)
	pw.Finalizers = []string{"other.example/finalizer"}
	dep := workspaceTestDeployment(pw, 1)
	r := workspaceTestReconciler(t, pw, dep)
	pw = workspaceTestFetchWorker(t, r, pw)
	done, err := r.reconcileWorkspaceDeletion(workspaceTestContext, pw)
	if err != nil || done {
		t.Fatalf("best-effort scale should wait: done=%v err=%v", done, err)
	}
	got := &appsv1.Deployment{}
	if err := r.Get(workspaceTestContext, client.ObjectKeyFromObject(dep), got); err != nil || got.Spec.Replicas == nil || *got.Spec.Replicas != 0 {
		t.Fatalf("Deployment not scaled: deployment=%v err=%v", got, err)
	}
	done, err = r.reconcileWorkspaceDeletion(workspaceTestContext, pw)
	if err != nil || !done {
		t.Fatalf("best-effort cleanup should complete: done=%v err=%v", done, err)
	}
}

// Simulate an owner change between the read and scale patch. An optimistic-lock
// conflict must prevent modifying the now-foreign Deployment.
type workspaceOwnerRaceClient struct {
	client.Client
	t *testing.T
}

func (c *workspaceOwnerRaceClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*appsv1.Deployment); ok {
		current := &appsv1.Deployment{}
		if err := c.Client.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
			c.t.Fatal(err)
		}
		current.OwnerReferences[0].UID = "another-generation"
		if err := c.Client.Update(ctx, current); err != nil {
			c.t.Fatal(err)
		}
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestWorkspaceDeletionOwnerChangeConflict(t *testing.T) {
	pw := workspaceTestWorker(true)
	dep := workspaceTestDeployment(pw, 1)
	r := workspaceTestReconciler(t, pw, dep)
	pw = workspaceTestFetchWorker(t, r, pw)
	r.Client = &workspaceOwnerRaceClient{Client: r.Client, t: t}
	done, err := r.reconcileWorkspaceDeletion(workspaceTestContext, pw)
	if done || !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict: done=%v err=%v", done, err)
	}
	got := &appsv1.Deployment{}
	if err := r.Get(workspaceTestContext, client.ObjectKeyFromObject(dep), got); err != nil || got.Spec.Replicas == nil || *got.Spec.Replicas != 1 {
		t.Fatalf("foreign Deployment modified: deployment=%v err=%v", got, err)
	}
}

type workspaceFailListClient struct {
	client.Client
	err error
}

func (c *workspaceFailListClient) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return c.err
}

func TestWorkspaceListErrorAndMissingUID(t *testing.T) {
	pw := workspaceTestWorker(true)
	r := workspaceTestReconciler(t, pw)
	pw = workspaceTestFetchWorker(t, r, pw)
	listErr := errors.New("list denied")
	r.Client = &workspaceFailListClient{Client: r.Client, err: listErr}
	if done, err := r.reconcileWorkspaceDeletion(workspaceTestContext, pw); done || !errors.Is(err, listErr) {
		t.Fatalf("deletion swallowed list error: %v %v", done, err)
	}
	if clear, err := r.workspaceConsumersClear(workspaceTestContext, pw, "claim"); clear || !errors.Is(err, listErr) {
		t.Fatalf("scan swallowed list error: %v %v", clear, err)
	}
	pw.UID = ""
	if done, err := r.reconcileWorkspaceDeletion(workspaceTestContext, pw); done || err == nil {
		t.Fatalf("deletion accepted empty UID: %v %v", done, err)
	}
	if clear, err := r.workspaceConsumersClear(workspaceTestContext, pw, "claim"); clear || err == nil {
		t.Fatalf("scan accepted empty UID: %v %v", clear, err)
	}
}
