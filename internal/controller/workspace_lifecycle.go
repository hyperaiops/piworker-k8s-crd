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

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const workspaceProtectionFinalizer = "ubi.pi.dev/workspace-protection"

// ensureWorkspaceFinalizer installs the protection before any workload is created. A
// successful update returns true so callers can restart reconciliation with fresh state.
// A deleting object must never receive a new finalizer.
func (r *PiWorkerReconciler) ensureWorkspaceFinalizer(ctx context.Context, pw *ubiv1alpha1.PiWorker) (bool, error) {
	if pw.DeletionTimestamp != nil || controllerutil.ContainsFinalizer(pw, workspaceProtectionFinalizer) {
		return false, nil
	}
	updated := pw.DeepCopy()
	controllerutil.AddFinalizer(updated, workspaceProtectionFinalizer)
	if err := r.Patch(ctx, updated, client.MergeFromWithOptions(pw, client.MergeFromWithOptimisticLock{})); err != nil {
		return false, fmt.Errorf("add workspace protection finalizer: %w", err)
	}
	pw.Finalizers = updated.Finalizers
	pw.ResourceVersion = updated.ResourceVersion
	return true, nil
}

// +kubebuilder:rbac:groups=apps,resources=replicasets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch

// reconcileWorkspaceDeletion returns true once no cleanup is required or protection has
// been removed. False without error means cleanup is pending and MUST be requeued. It never
// deletes a PVC. In particular, do not reconcile the normal Deployment while deleting.
func (r *PiWorkerReconciler) reconcileWorkspaceDeletion(ctx context.Context, pw *ubiv1alpha1.PiWorker) (bool, error) {
	reader := r.workspaceReader()
	if pw.DeletionTimestamp == nil {
		return true, nil
	}
	if pw.UID == "" {
		return false, fmt.Errorf("cannot protect workspace for PiWorker %s/%s without UID", pw.Namespace, pw.Name)
	}

	key := client.ObjectKey{Namespace: pw.Namespace, Name: resourceNames(pw).deployment}
	dep := &appsv1.Deployment{}
	err := reader.Get(ctx, key, dep)
	if err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("get workspace Deployment %s: %w", key, err)
	}
	// Never modify a foreign Deployment, and do not let it alone hold this CR's
	// finalizer. Still check independently for this CR's surviving RS and Pods.
	if err != nil || !workspaceOwnedDeployment(dep, pw) {
		dep = nil
	} else {
		if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 0 {
			base := dep.DeepCopy()
			zero := int32(0)
			dep.Spec.Replicas = &zero
			if err := r.Patch(ctx, dep, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
				return false, fmt.Errorf("scale workspace Deployment %s to zero: %w", key, err)
			}
			// A successful write is not evidence that the Deployment controller has
			// stopped its ReplicaSets, or that its Pods have exited.
			return false, nil
		}
		if !workspaceDeploymentStopped(dep) {
			return false, nil
		}
	}

	// Even after a Deployment vanishes, an orphaned ReplicaSet can recreate Pods.
	// Include sets actually controlled by the Deployment as well as labeled sets.
	sets := &appsv1.ReplicaSetList{}
	if err := reader.List(ctx, sets, client.InNamespace(pw.Namespace)); err != nil {
		return false, fmt.Errorf("list workspace ReplicaSets: %w", err)
	}
	for i := range sets.Items {
		rs := &sets.Items[i]
		owner := metav1.GetControllerOf(rs)
		ownedByDeployment := dep != nil && dep.UID != "" && owner != nil && owner.UID == dep.UID && owner.Kind == "Deployment"
		if (rs.Labels[labelKeyWorkerUID] == string(pw.UID) || ownedByDeployment) && !workspaceReplicaSetStopped(rs) {
			return false, nil
		}
	}

	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods, client.InNamespace(pw.Namespace), client.MatchingLabels{labelKeyWorkerUID: string(pw.UID)}); err != nil {
		return false, fmt.Errorf("list workspace Pods: %w", err)
	}
	// Wait for disappearance, not just a terminal phase or deletion timestamp.
	if len(pods.Items) != 0 {
		return false, nil
	}

	// Older objects may already be deleting without our finalizer. Cleanup is best
	// effort in that case: Kubernetes can remove the CR before this completes.
	if !controllerutil.ContainsFinalizer(pw, workspaceProtectionFinalizer) {
		return true, nil
	}
	updated := pw.DeepCopy()
	controllerutil.RemoveFinalizer(updated, workspaceProtectionFinalizer)
	if err := r.Patch(ctx, updated, client.MergeFromWithOptions(pw, client.MergeFromWithOptimisticLock{})); err != nil {
		return false, fmt.Errorf("remove workspace protection finalizer: %w", err)
	}
	pw.Finalizers = updated.Finalizers
	pw.ResourceVersion = updated.ResourceVersion
	return true, nil
}

// workspaceConsumersClear reports whether no other potentially active consumer of claim
// exists in the namespace. False without error requires a retry; nothing is modified.
func (r *PiWorkerReconciler) workspaceConsumersClear(ctx context.Context, pw *ubiv1alpha1.PiWorker, claim string) (bool, error) {
	if claim == "" {
		return true, nil
	}
	if pw.UID == "" {
		return false, fmt.Errorf("cannot identify workspace consumers for PiWorker %s/%s without UID", pw.Namespace, pw.Name)
	}
	reader := r.workspaceReader()
	deps := &appsv1.DeploymentList{}
	if err := reader.List(ctx, deps, client.InNamespace(pw.Namespace)); err != nil {
		return false, fmt.Errorf("list workspace Deployments: %w", err)
	}
	// Only the actual deterministic Deployment can be the current one. A deleting
	// Deployment is not current: it can disappear and be recreated with a new UID.
	var current *appsv1.Deployment
	deploymentName := resourceNames(pw).deployment
	for i := range deps.Items {
		dep := &deps.Items[i]
		if dep.Name == deploymentName && dep.UID != "" && dep.DeletionTimestamp == nil && workspaceOwnedDeployment(dep, pw) {
			current = dep
			break
		}
	}
	for i := range deps.Items {
		dep := &deps.Items[i]
		if workspaceReferencesClaim(dep.Spec.Template.Spec.Volumes, claim) && dep != current && !workspaceDeploymentStopped(dep) {
			return false, nil
		}
	}

	sets := &appsv1.ReplicaSetList{}
	if err := reader.List(ctx, sets, client.InNamespace(pw.Namespace)); err != nil {
		return false, fmt.Errorf("list workspace ReplicaSets: %w", err)
	}
	currentSets := make(map[types.UID]*appsv1.ReplicaSet)
	for i := range sets.Items {
		rs := &sets.Items[i]
		isCurrent := current != nil && rs.UID != "" && rs.Labels[labelKeyWorkerUID] == string(pw.UID) &&
			workspaceControlledBy(rs, "Deployment", current.Name, current.UID)
		if isCurrent {
			currentSets[rs.UID] = rs
		} else if workspaceReferencesClaim(rs.Spec.Template.Spec.Volumes, claim) && !workspaceReplicaSetStopped(rs) {
			return false, nil
		}
	}

	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods, client.InNamespace(pw.Namespace)); err != nil {
		return false, fmt.Errorf("list workspace Pods: %w", err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := metav1.GetControllerOf(pod)
		var rs *appsv1.ReplicaSet
		if owner != nil {
			rs = currentSets[owner.UID]
		}
		isCurrent := rs != nil && pod.Labels[labelKeyWorkerUID] == string(pw.UID) &&
			workspaceControlledBy(pod, "ReplicaSet", rs.Name, rs.UID)
		if workspaceReferencesClaim(pod.Spec.Volumes, claim) && !isCurrent &&
			(pod.DeletionTimestamp != nil || (pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed)) {
			return false, nil
		}
	}
	return true, nil
}

func workspaceControlledBy(obj metav1.Object, kind, name string, uid types.UID) bool {
	owner := metav1.GetControllerOf(obj)
	if uid == "" || owner == nil || owner.Kind != kind || owner.Name != name || owner.UID != uid {
		return false
	}
	gv, err := schema.ParseGroupVersion(owner.APIVersion)
	return err == nil && gv.Group == appsv1.GroupName && gv.Version != ""
}

func workspaceOwnedDeployment(dep *appsv1.Deployment, pw *ubiv1alpha1.PiWorker) bool {
	owner := metav1.GetControllerOf(dep)
	return pw.UID != "" && owner != nil && owner.UID == pw.UID && owner.Name == pw.Name && owner.Kind == "PiWorker" && piWorkerOwnerGroup(owner.APIVersion)
}

func workspaceReferencesClaim(volumes []corev1.Volume, claim string) bool {
	for i := range volumes {
		if pvc := volumes[i].PersistentVolumeClaim; pvc != nil && pvc.ClaimName == claim {
			return true
		}
	}
	return false
}

// A zero desired count is insufficient until the controller has observed it and
// reports no actual replicas. Nil replicas default to one in Kubernetes.
func workspaceDeploymentStopped(dep *appsv1.Deployment) bool {
	return dep.Spec.Replicas != nil && *dep.Spec.Replicas == 0 && dep.Status.ObservedGeneration >= dep.Generation && dep.Status.Replicas == 0
}

func workspaceReplicaSetStopped(rs *appsv1.ReplicaSet) bool {
	return rs.Spec.Replicas != nil && *rs.Spec.Replicas == 0 && rs.Status.ObservedGeneration >= rs.Generation && rs.Status.Replicas == 0
}
