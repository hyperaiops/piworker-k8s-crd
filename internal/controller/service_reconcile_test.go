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
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type servicePatchCounter struct {
	client.Client
	patches int
}

func (c *servicePatchCounter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	c.patches++
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestServiceReconcilePreservesAllocatedFields(t *testing.T) {
	ctx := context.Background()
	pw := newTestPiWorker("agent", "uid-1")
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	r := &PiWorkerReconciler{Scheme: scheme}
	n := resourceNames(pw)
	existing := r.desiredService(pw, n)
	existing.Spec.ClusterIP = "10.96.1.23"
	existing.Spec.ClusterIPs = []string{"10.96.1.23"}
	existing.Spec.IPFamilies = []corev1.IPFamily{corev1.IPv4Protocol}
	existing.Spec.IPFamilyPolicy = ptr(corev1.IPFamilyPolicySingleStack)
	existing.Spec.InternalTrafficPolicy = ptr(corev1.ServiceInternalTrafficPolicyCluster)
	existing.Spec.SessionAffinity = corev1.ServiceAffinityNone
	allocated := existing.Spec.DeepCopy()

	counter := &servicePatchCounter{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(existing).Build()}
	r.Client = counter
	if err := r.createOrUpdate(ctx, r.desiredService(pw, n), &corev1.Service{}); err != nil {
		t.Fatal(err)
	}
	if counter.patches != 0 {
		t.Fatalf("unchanged Service generated %d patches", counter.patches)
	}

	desired := r.desiredService(pw, n)
	desired.Spec.Ports[0].Port = 8081
	if err := r.createOrUpdate(ctx, desired, &corev1.Service{}); err != nil {
		t.Fatal(err)
	}
	if counter.patches != 1 {
		t.Fatalf("changed Service generated %d patches, want 1", counter.patches)
	}
	got := &corev1.Service{}
	if err := counter.Get(ctx, client.ObjectKeyFromObject(existing), got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.ClusterIP != allocated.ClusterIP || !reflect.DeepEqual(got.Spec.ClusterIPs, allocated.ClusterIPs) ||
		!reflect.DeepEqual(got.Spec.IPFamilies, allocated.IPFamilies) || !reflect.DeepEqual(got.Spec.IPFamilyPolicy, allocated.IPFamilyPolicy) ||
		!reflect.DeepEqual(got.Spec.InternalTrafficPolicy, allocated.InternalTrafficPolicy) || got.Spec.SessionAffinity != allocated.SessionAffinity {
		t.Fatalf("allocated Service fields changed: %+v", got.Spec)
	}
	if got.Spec.Ports[0].Port != 8081 {
		t.Fatalf("port update not applied: %+v", got.Spec.Ports)
	}
}
