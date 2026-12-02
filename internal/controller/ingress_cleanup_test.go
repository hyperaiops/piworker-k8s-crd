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
	"fmt"
	"testing"

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

var cleanupCtx = context.Background()

type cleanupClient struct {
	client.Client
	getError      func(client.ObjectKey, client.Object) error
	deleteError   func(client.Object) error
	deletes       map[string]client.DeleteOptions
	pvcUIDCounter int
}

func (c *cleanupClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if dep, ok := obj.(*appsv1.Deployment); ok && dep.UID == "" {
		dep.UID = types.UID("fake-deployment-uid-" + dep.Name)
	}
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok {
		return c.Client.Create(ctx, obj, opts...)
	}
	if pvc.UID == "" {
		c.pvcUIDCounter++
		pvc.UID = types.UID(fmt.Sprintf("fake-pvc-uid-%d", c.pvcUIDCounter))
	}
	if err := c.Client.Create(ctx, pvc, opts...); err != nil {
		return err
	}
	// Simulate the storage controller binding the claim after the API server creates it.
	bound := pvc.DeepCopy()
	bound.Status.Phase = corev1.ClaimBound
	bound.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: pvc.Spec.Resources.Requests[corev1.ResourceStorage].DeepCopy()}
	return c.Client.Status().Update(ctx, bound)
}

func (c *cleanupClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if c.getError != nil {
		if err := c.getError(key, obj); err != nil {
			return err
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *cleanupClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*networkingv1.Ingress); ok {
		options := client.DeleteOptions{}
		options.ApplyOptions(opts)
		c.deletes[obj.GetName()] = options
	}
	if c.deleteError != nil {
		if err := c.deleteError(obj); err != nil {
			return err
		}
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func newCleanupWorker() *ubiv1alpha1.PiWorker {
	return &ubiv1alpha1.PiWorker{
		ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "agents", UID: types.UID("worker-uid"), Generation: 1},
		Spec:       ubiv1alpha1.PiWorkerSpec{Model: "model", LiteLLM: ubiv1alpha1.LiteLLMSpec{BaseURL: "http://proxy/v1", APIKey: "key"}},
		Status:     ubiv1alpha1.PiWorkerStatus{Host: "old.example.com", Endpoint: "wss://old.example.com/v1/rpc", BearerTokenSecretRef: ubiv1alpha1.SecretKeySelector{Name: "token", Key: "token"}},
	}
}

func cleanupOwnerReference(pw *ubiv1alpha1.PiWorker) metav1.OwnerReference {
	controller := true
	return metav1.OwnerReference{APIVersion: ubiv1alpha1.SchemeGroupVersion.String(), Kind: "PiWorker", Name: pw.Name, UID: pw.UID, Controller: &controller}
}

func prepareCleanupDeployment(pw *ubiv1alpha1.PiWorker, dep *appsv1.Deployment) {
	dep.UID = types.UID("fake-deployment-uid-" + dep.Name)
	dep.OwnerReferences = []metav1.OwnerReference{cleanupOwnerReference(pw)}
}

func newCleanupIngress(pw *ubiv1alpha1.PiWorker, name string) *networkingv1.Ingress {
	return &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: pw.Namespace, UID: types.UID("uid-" + name),
		OwnerReferences: []metav1.OwnerReference{cleanupOwnerReference(pw)},
	}}
}

func newCleanupReconciler(t *testing.T, pw *ubiv1alpha1.PiWorker, objects ...client.Object) (*PiWorkerReconciler, *cleanupClient) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{ubiv1alpha1.AddToScheme, appsv1.AddToScheme, corev1.AddToScheme, networkingv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	objects = append(objects, pw, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "token", Namespace: pw.Namespace}, Data: map[string][]byte{"token": []byte("unchanged-token")}})
	c := &cleanupClient{Client: fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&ubiv1alpha1.PiWorker{}, &appsv1.Deployment{}, &corev1.PersistentVolumeClaim{}).WithObjects(objects...).Build(), deletes: map[string]client.DeleteOptions{}}
	return &PiWorkerReconciler{Client: c, Scheme: scheme, Config: Config{WorkerImage: "piworker-worker:test"}}, c
}

func reconcileCleanup(t *testing.T, r *PiWorkerReconciler, pw *ubiv1alpha1.PiWorker) (ctrl.Result, *ubiv1alpha1.PiWorker) {
	t.Helper()
	result, err := r.Reconcile(cleanupCtx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pw)})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	got := &ubiv1alpha1.PiWorker{}
	if err := r.Get(cleanupCtx, client.ObjectKeyFromObject(pw), got); err != nil {
		t.Fatal(err)
	}
	return result, got
}

func assertCleanupConditions(t *testing.T, pw *ubiv1alpha1.PiWorker, degraded bool) {
	t.Helper()
	want := metav1.ConditionFalse
	if degraded {
		want = metav1.ConditionTrue
	}
	c := meta.FindStatusCondition(pw.Status.Conditions, "Degraded")
	if c == nil || c.Status != want {
		t.Fatalf("Degraded condition = %#v, want %s", c, want)
	}
	if degraded {
		ready := meta.FindStatusCondition(pw.Status.Conditions, "Ready")
		if ready == nil || ready.Status != metav1.ConditionFalse {
			t.Fatalf("Ready condition = %#v, want False", ready)
		}
	}
}

func TestIngressCleanupNewWorkerUsesServiceAndRetainsBearer(t *testing.T) {
	pw := newCleanupWorker()
	pw.Status.Host, pw.Status.Endpoint = "", ""
	r, c := newCleanupReconciler(t, pw)
	result, got := reconcileCleanup(t, r, pw)
	if result.Requeue || result.RequeueAfter != 0 {
		t.Fatalf("unexpected requeue: %+v", result)
	}
	n := resourceNames(pw)
	want := fmt.Sprintf("ws://%s.%s.svc:8080/v1/rpc", n.service, pw.Namespace)
	if got.Status.Endpoint != want || got.Status.Host != "" || got.Status.IngressName != "" {
		t.Fatalf("unexpected status: %+v", got.Status)
	}
	assertCleanupConditions(t, got, false)
	if err := c.Get(cleanupCtx, client.ObjectKey{Namespace: pw.Namespace, Name: n.service}, &corev1.Service{}); err != nil {
		t.Fatalf("service: %v", err)
	}
	if err := c.Get(cleanupCtx, client.ObjectKey{Namespace: pw.Namespace, Name: n.ingress}, &networkingv1.Ingress{}); !apierrors.IsNotFound(err) {
		t.Fatalf("unexpected ingress: %v", err)
	}
	sec := &corev1.Secret{}
	if err := c.Get(cleanupCtx, client.ObjectKey{Namespace: pw.Namespace, Name: "token"}, sec); err != nil {
		t.Fatal(err)
	}
	if string(sec.Data["token"]) != "unchanged-token" || got.Status.BearerTokenSecretRef.Name != "token" {
		t.Fatalf("bearer token changed: %+v", got.Status.BearerTokenSecretRef)
	}
	result, got = reconcileCleanup(t, r, pw)
	if result.Requeue || got.Status.Endpoint != want || len(c.deletes) != 0 {
		t.Fatalf("second reconcile: result=%+v status=%+v deletes=%v", result, got.Status, c.deletes)
	}
}

func TestIngressCleanupGeneratesBearerForNewWorker(t *testing.T) {
	pw := newCleanupWorker()
	pw.Status = ubiv1alpha1.PiWorkerStatus{}
	r, c := newCleanupReconciler(t, pw)
	result, got := reconcileCleanup(t, r, pw)
	if result.Requeue || got.Status.BearerTokenSecretRef.Name != resourceNames(pw).tokenSecret || got.Status.BearerTokenSecretRef.Key != bearerTokenKey {
		t.Fatalf("token status: %+v, result: %+v", got.Status, result)
	}
	sec := &corev1.Secret{}
	if err := c.Get(cleanupCtx, client.ObjectKey{Namespace: pw.Namespace, Name: got.Status.BearerTokenSecretRef.Name}, sec); err != nil {
		t.Fatal(err)
	}
	// The fake client does not convert Secret.StringData to Data as the API server does.
	if len(sec.Data[bearerTokenKey]) == 0 && sec.StringData[bearerTokenKey] == "" {
		t.Fatal("generated bearer secret is empty")
	}
	if !metav1.IsControlledBy(sec, pw) {
		t.Fatal("generated bearer secret is not owned by worker")
	}
}

func TestIngressCleanupDeterministicNameWithoutSavedStatus(t *testing.T) {
	pw := newCleanupWorker()
	pw.Status.IngressName = ""
	ing := newCleanupIngress(pw, resourceNames(pw).ingress)
	r, c := newCleanupReconciler(t, pw, ing)
	result, got := reconcileCleanup(t, r, pw)
	if !result.Requeue || got.Status.Host != pw.Status.Host {
		t.Fatalf("expected retry after deletion: %+v %+v", result, got.Status)
	}
	if _, ok := c.deletes[ing.Name]; !ok {
		t.Fatal("deterministic legacy ingress not deleted")
	}
	assertCleanupConditions(t, got, true)
	result, got = reconcileCleanup(t, r, pw)
	if result.Requeue || got.Status.Host != "" || got.Status.IngressName != "" {
		t.Fatalf("cleanup did not finish: %+v %+v", result, got.Status)
	}
}

func TestIngressCleanupBothNamesWaitForFinalizer(t *testing.T) {
	pw := newCleanupWorker()
	n := resourceNames(pw)
	pw.Status.IngressName = "old-custom-name"
	deterministic := newCleanupIngress(pw, n.ingress)
	legacy := newCleanupIngress(pw, pw.Status.IngressName)
	legacy.Finalizers = []string{"test.example/finalizer"}
	r, c := newCleanupReconciler(t, pw, deterministic, legacy)
	dep := r.desiredDeployment(pw, n)
	prepareCleanupDeployment(pw, dep)
	dep.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue}}
	dep.Status.Replicas = 1
	dep.Status.UpdatedReplicas = 1
	dep.Status.AvailableReplicas = 1
	if err := c.Create(cleanupCtx, dep); err != nil {
		t.Fatal(err)
	}
	versions := map[string]string{}
	for _, ing := range []*networkingv1.Ingress{deterministic, legacy} {
		live := &networkingv1.Ingress{}
		if err := c.Get(cleanupCtx, client.ObjectKeyFromObject(ing), live); err != nil {
			t.Fatal(err)
		}
		versions[ing.Name] = live.ResourceVersion
	}
	result, got := reconcileCleanup(t, r, pw)
	if !result.Requeue || got.Status.IngressName != legacy.Name || got.Status.Host != pw.Status.Host {
		t.Fatalf("legacy identity not preserved: %+v %+v", result, got.Status)
	}
	assertCleanupConditions(t, got, true)
	for _, ing := range []*networkingv1.Ingress{deterministic, legacy} {
		options, ok := c.deletes[ing.Name]
		if !ok || options.Preconditions == nil || options.Preconditions.UID == nil || *options.Preconditions.UID != ing.UID || options.Preconditions.ResourceVersion == nil || *options.Preconditions.ResourceVersion != versions[ing.Name] {
			t.Fatalf("missing deletion preconditions for %s: %+v", ing.Name, options)
		}
	}
	result, got = reconcileCleanup(t, r, pw)
	if !result.Requeue || got.Status.IngressName != legacy.Name {
		t.Fatalf("deleting ingress lost from status: %+v %+v", result, got.Status)
	}
	assertCleanupConditions(t, got, true)
	live := &networkingv1.Ingress{}
	if err := c.Get(cleanupCtx, client.ObjectKeyFromObject(legacy), live); err != nil {
		t.Fatal(err)
	}
	if live.DeletionTimestamp == nil {
		t.Fatal("expected finalizer to keep ingress deleting")
	}
	live.Finalizers = nil
	if err := c.Update(cleanupCtx, live); err != nil {
		t.Fatal(err)
	}
	result, got = reconcileCleanup(t, r, pw)
	if result.Requeue || got.Status.Host != "" || got.Status.IngressName != "" {
		t.Fatalf("cleanup did not finish: %+v %+v", result, got.Status)
	}
	assertCleanupConditions(t, got, false)
	if ready := meta.FindStatusCondition(got.Status.Conditions, "Ready"); ready == nil || ready.Status != metav1.ConditionTrue {
		t.Fatalf("available worker did not become Ready after cleanup: %#v", ready)
	}
}

func TestIngressCleanupLeavesUnownedObjects(t *testing.T) {
	cases := map[string]func(*networkingv1.Ingress){
		"no owner":       func(i *networkingv1.Ingress) { i.OwnerReferences = nil },
		"other uid":      func(i *networkingv1.Ingress) { i.OwnerReferences[0].UID = "another" },
		"other name":     func(i *networkingv1.Ingress) { i.OwnerReferences[0].Name = "another" },
		"other kind":     func(i *networkingv1.Ingress) { i.OwnerReferences[0].Kind = "Other" },
		"other group":    func(i *networkingv1.Ingress) { i.OwnerReferences[0].APIVersion = "other.example/v1" },
		"not controller": func(i *networkingv1.Ingress) { i.OwnerReferences[0].Controller = nil },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			pw := newCleanupWorker()
			pw.Status.IngressName = resourceNames(pw).ingress
			ing := newCleanupIngress(pw, pw.Status.IngressName)
			mutate(ing)
			unrelated := newCleanupIngress(pw, "unrelated")
			r, c := newCleanupReconciler(t, pw, ing, unrelated)
			result, got := reconcileCleanup(t, r, pw)
			if result.Requeue || got.Status.Host != "" || got.Status.IngressName != "" || len(c.deletes) != 0 {
				t.Fatalf("unexpected cleanup: %+v %+v deletes=%v", result, got.Status, c.deletes)
			}
			for _, item := range []*networkingv1.Ingress{ing, unrelated} {
				if err := c.Get(cleanupCtx, client.ObjectKeyFromObject(item), &networkingv1.Ingress{}); err != nil {
					t.Fatalf("ingress %s removed: %v", item.Name, err)
				}
			}
		})
	}
}

func TestIngressCleanupChecksBothNamesWhenOneFails(t *testing.T) {
	pw := newCleanupWorker()
	pw.Status.IngressName = "legacy-name"
	ing := newCleanupIngress(pw, pw.Status.IngressName)
	r, c := newCleanupReconciler(t, pw, ing)
	c.getError = func(key client.ObjectKey, obj client.Object) error {
		if key.Name == resourceNames(pw).ingress {
			if _, ok := obj.(*networkingv1.Ingress); ok {
				return fmt.Errorf("injected deterministic ingress read failure")
			}
		}
		return nil
	}
	result, got := reconcileCleanup(t, r, pw)
	if !result.Requeue || got.Status.IngressName != ing.Name {
		t.Fatalf("expected retry preserving legacy name: %+v %+v", result, got.Status)
	}
	if _, ok := c.deletes[ing.Name]; !ok {
		t.Fatal("deterministic-name read error prevented legacy-name deletion")
	}
	assertCleanupConditions(t, got, true)
}

func TestIngressCleanupErrorsRetryAndMarkDegraded(t *testing.T) {
	for _, failure := range []string{"ingress get", "ingress delete conflict", "token get", "deployment get"} {
		t.Run(failure, func(t *testing.T) {
			pw := newCleanupWorker()
			pw.Status.IngressName = "legacy-name"
			n := resourceNames(pw)
			ing := newCleanupIngress(pw, pw.Status.IngressName)
			r, c := newCleanupReconciler(t, pw, ing)
			c.getError = func(key client.ObjectKey, obj client.Object) error {
				if failure == "ingress get" && key.Name == ing.Name {
					if _, ok := obj.(*networkingv1.Ingress); ok {
						return fmt.Errorf("injected ingress get")
					}
				}
				if failure == "token get" && key.Name == "token" {
					if _, ok := obj.(*corev1.Secret); ok {
						return fmt.Errorf("injected token get")
					}
				}
				if failure == "deployment get" && key.Name == n.deployment {
					if _, ok := obj.(*appsv1.Deployment); ok {
						return fmt.Errorf("injected deployment get")
					}
				}
				return nil
			}
			c.deleteError = func(obj client.Object) error {
				if failure == "ingress delete conflict" {
					return apierrors.NewConflict(schema.GroupResource{Group: "networking.k8s.io", Resource: "ingresses"}, obj.GetName(), fmt.Errorf("changed since read"))
				}
				return nil
			}
			result, got := reconcileCleanup(t, r, pw)
			if !result.Requeue || got.Status.IngressName != ing.Name {
				t.Fatalf("expected retry preserving legacy name: %+v %+v", result, got.Status)
			}
			assertCleanupConditions(t, got, true)
			if failure == "token get" {
				if _, ok := c.deletes[ing.Name]; !ok {
					t.Fatal("secret failure prevented ingress deletion")
				}
			}
			if failure == "ingress delete conflict" {
				if err := c.Get(cleanupCtx, client.ObjectKeyFromObject(ing), &networkingv1.Ingress{}); err != nil {
					t.Fatalf("conflicting ingress was removed: %v", err)
				}
			}
		})
	}
}
