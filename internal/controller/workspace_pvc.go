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
	"fmt"

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	workspaceStorageClass      = "longhorn"
	workspaceNameAnnotation    = "ubi.pi.dev/workspace-piworker-name"
	workspaceVersionAnnotation = "ubi.pi.dev/workspace-version"
	workspaceVersion           = "1"
)

// workspaceError identifies a workspace problem that the caller can expose as a condition.
type workspaceError struct {
	Reason  string
	Message string
}

func (e *workspaceError) Error() string { return e.Message }

// workspaceClaimName intentionally excludes the CR UID: a replacement PiWorker with the
// same namespace and name can reconnect to the same retained workspace.
func workspaceClaimName(pw *ubiv1alpha1.PiWorker) string {
	sum := sha256.Sum256([]byte(pw.Name))
	return "pww-" + hex.EncodeToString(sum[:])[:56]
}

// reconcileWorkspacePVC retains the automatic claim independently of the CR and never
// adopts or modifies a claim without identity checks.
// Status changes are made only on pw; the caller is responsible for persisting them.
func (r *PiWorkerReconciler) reconcileWorkspacePVC(ctx context.Context, pw *ubiv1alpha1.PiWorker) (*corev1.PersistentVolumeClaim, bool, error) {
	workspace := pw.Spec.Workspace
	name := workspaceClaimName(pw)
	key := client.ObjectKey{Namespace: pw.Namespace, Name: name}
	var requested resource.Quantity
	if workspace.Storage != "" {
		var err error
		requested, err = resource.ParseQuantity(workspace.Storage)
		if err != nil || requested.Sign() <= 0 {
			return nil, false, &workspaceError{Reason: "InvalidWorkspace", Message: fmt.Sprintf("invalid workspace storage quantity %q: must be a positive Kubernetes quantity", workspace.Storage)}
		}
	}

	// A partially recorded identity cannot safely identify a retained claim.
	if (pw.Status.WorkspacePVCName == "") != (pw.Status.WorkspacePVCUID == "") {
		return nil, false, &workspaceError{Reason: "WorkspaceLost", Message: "recorded workspace PVC identity is incomplete"}
	}
	if pw.Status.WorkspacePVCName != "" && pw.Status.WorkspacePVCName != name {
		return nil, false, &workspaceError{Reason: "WorkspaceReplaced", Message: fmt.Sprintf("recorded workspace PVC name %q differs from expected %q", pw.Status.WorkspacePVCName, name)}
	}

	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.workspaceReader().Get(ctx, key, pvc); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, false, fmt.Errorf("get workspace PVC %s: %w", key, err)
		}
		if pw.Status.WorkspacePVCName != "" {
			return nil, false, &workspaceError{Reason: "WorkspaceLost", Message: fmt.Sprintf("recorded workspace PVC %s no longer exists", key)}
		}
		if workspace.Storage == "" {
			requested = resource.MustParse("1Gi")
		}
		class := workspaceStorageClass
		mode := corev1.PersistentVolumeFilesystem
		pvc = &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:   pw.Namespace,
				Name:        name,
				Labels:      map[string]string{labelKeyManagedBy: labelValueManaged},
				Annotations: map[string]string{workspaceNameAnnotation: pw.Name, workspaceVersionAnnotation: workspaceVersion},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: &class,
				AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				VolumeMode:       &mode,
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: requested}},
			},
		}
		// In particular, do not trust an AlreadyExists response from a racing create.
		if err := r.Create(ctx, pvc); err != nil {
			return nil, false, fmt.Errorf("create workspace PVC %s: %w", key, err)
		}
		if pvc.UID == "" {
			return nil, false, fmt.Errorf("created workspace PVC %s has no UID; retry after observing it", key)
		}
		pw.Status.WorkspacePVCName = pvc.Name
		pw.Status.WorkspacePVCUID = string(pvc.UID)
		return pvc, false, nil
	}

	if pw.Status.WorkspacePVCUID != "" && string(pvc.UID) != pw.Status.WorkspacePVCUID {
		return nil, false, &workspaceError{Reason: "WorkspaceReplaced", Message: fmt.Sprintf("workspace PVC %s has a different UID", key)}
	}
	if err := validateAutomaticWorkspacePVC(pw, pvc); err != nil {
		return nil, false, err
	}
	// Record a verified retained claim even when a later shrink or expansion fails.
	// The caller must persist this identity before acting on the workspace.
	pw.Status.WorkspacePVCName = pvc.Name
	pw.Status.WorkspacePVCUID = string(pvc.UID)
	current := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if workspace.Storage != "" {
		switch requested.Cmp(current) {
		case -1:
			return nil, false, &workspaceError{Reason: "WorkspaceShrinkForbidden", Message: fmt.Sprintf("workspace PVC %s cannot shrink from %s to %s", key, current.String(), requested.String())}
		case 1:
			// Update the observed object, preserving all other fields. ResourceVersion makes
			// a concurrent update or replacement fail rather than overwrite newer changes.
			pvc.Spec.Resources.Requests[corev1.ResourceStorage] = requested
			if err := r.Update(ctx, pvc); err != nil {
				return nil, false, fmt.Errorf("expand workspace PVC %s: %w", key, err)
			}
		}
	}
	// Keep waiting for an in-flight expansion even if storage is later omitted from
	// the CR. The PVC request remains the effective target and must not be reduced.
	capacity := pvc.Status.Capacity[corev1.ResourceStorage]
	effectiveRequest := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	ready := pvc.Status.Phase == corev1.ClaimBound && capacity.Cmp(effectiveRequest) >= 0
	return pvc, ready, nil
}

func validateAutomaticWorkspacePVC(pw *ubiv1alpha1.PiWorker, pvc *corev1.PersistentVolumeClaim) error {
	conflict := func(detail string) error {
		return &workspaceError{Reason: "WorkspaceConflict", Message: fmt.Sprintf("workspace PVC %s/%s %s", pvc.Namespace, pvc.Name, detail)}
	}
	if pvc.UID == "" {
		return conflict("has no UID")
	}
	if pvc.Labels[labelKeyManagedBy] != labelValueManaged || pvc.Annotations[workspaceNameAnnotation] != pw.Name || pvc.Annotations[workspaceVersionAnnotation] != workspaceVersion {
		return conflict("has unrecognized identity metadata")
	}
	if len(pvc.OwnerReferences) != 0 {
		return conflict("has owner references")
	}
	if pvc.DeletionTimestamp != nil {
		return conflict("is being deleted")
	}
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != workspaceStorageClass {
		return conflict("has an unexpected storage class")
	}
	if pvc.Spec.VolumeMode == nil || *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem {
		return conflict("has an unexpected volume mode")
	}
	if len(pvc.Spec.AccessModes) != 1 || pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce {
		return conflict("has unexpected access modes")
	}
	quantity, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if !ok || quantity.Sign() <= 0 {
		return conflict("has an invalid storage request")
	}
	return nil
}
