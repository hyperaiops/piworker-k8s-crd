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
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
)

// PiWorkerReconciler reconciles a PiWorker object into a hardened Pi coding-agent workload
// exposed through an authenticated WebSocket endpoint on a per-instance Service.
type PiWorkerReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Config    Config
}

// +kubebuilder:rbac:groups=ubi.pi.dev,resources=piworkers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=ubi.pi.dev,resources=piworkers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=ubi.pi.dev,resources=piworkers/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=replicasets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile removes legacy owned Ingresses, reconciles the Deployment and Service,
// and reports status conditions derived from the child resources.
func (r *PiWorkerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	piworker := &ubiv1alpha1.PiWorker{}
	if err := r.Get(ctx, req.NamespacedName, piworker); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if piworker.DeletionTimestamp != nil {
		done, err := r.reconcileWorkspaceDeletion(ctx, piworker)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !done {
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		return ctrl.Result{}, nil
	}
	if _, err := r.ensureWorkspaceFinalizer(ctx, piworker); err != nil {
		return ctrl.Result{}, err
	}

	n := resourceNames(piworker)

	// Cleanup must precede even Secret operations, which may themselves fail. Retain the
	// saved legacy name until both candidates have been checked and deletion is verified.
	requeue := r.cleanupLegacyIngresses(ctx, piworker, n.ingress, piworker.Status.IngressName)
	if requeue == nil {
		piworker.Status.Host = ""
		piworker.Status.IngressName = ""
	} else {
		// The token reconciler may write status before updateStatus runs.
		setCondition(piworker, "Ready", false)
		setCondition(piworker, "Degraded", true)
		setCondition(piworker, "Reconciling", true)
	}
	piworker.Status.WorkloadName = n.deployment
	piworker.Status.ServiceName = n.service
	piworker.Status.Endpoint = fmt.Sprintf("ws://%s.%s.svc:%d%s", n.service, piworker.Namespace, bridgePort, rpcPath)

	// Create the bearer token before building the workload's Secret volumes.
	secretErr := r.reconcileTokenSecret(ctx, piworker, n)
	if secretErr == nil {
		secretErr = r.reconcileLiteLLMSecret(ctx, piworker, n)
	}
	requeue = errors.Join(requeue, secretErr)

	var deploymentChanged bool
	workspaceReady := false
	var workspaceErr error
	var waitingForConsumers bool
	if secretErr == nil {
		previousName, previousUID := piworker.Status.WorkspacePVCName, piworker.Status.WorkspacePVCUID
		var pvc *corev1.PersistentVolumeClaim
		pvc, workspaceReady, workspaceErr = r.reconcileWorkspacePVC(ctx, piworker)
		if piworker.Status.WorkspacePVCName != previousName || piworker.Status.WorkspacePVCUID != previousUID {
			// Do not start a workload until its PVC identity is durably recorded.
			if err := r.Status().Update(ctx, piworker); err != nil {
				workspaceErr = errors.Join(workspaceErr, fmt.Errorf("record workspace PVC identity: %w", err))
			}
		}
		if workspaceErr == nil {
			var clear bool
			clear, workspaceErr = r.workspaceConsumersClear(ctx, piworker, pvc.Name)
			if workspaceErr == nil && !clear {
				waitingForConsumers = true
				workspaceErr = &workspaceError{Reason: "WorkspaceInUse", Message: "Waiting for another workspace consumer to exit"}
			}
		}
		if workspaceErr == nil {
			var deploymentErr error
			deploymentChanged, deploymentErr = r.reconcileDeployment(ctx, piworker, n)
			requeue = errors.Join(requeue, deploymentErr)
		} else {
			var problem *workspaceError
			if errors.As(workspaceErr, &problem) && (problem.Reason == "WorkspaceLost" || problem.Reason == "WorkspaceReplaced") {
				workspaceErr = errors.Join(workspaceErr, r.stopUnsafeWorkspace(ctx, piworker, n))
			}
		}
		requeue = errors.Join(requeue, workspaceErr)
		requeue = errors.Join(requeue, r.reconcileService(ctx, piworker, n))
	}

	reason, message := "WorkspacePending", "Waiting for the workspace PVC to bind or finish expanding"
	if workspaceReady && workspaceErr == nil {
		reason, message = "WorkspaceReady", "Workspace PVC is ready"
	} else if workspaceErr != nil {
		reason, message = "WorkspaceError", workspaceErr.Error()
		var problem *workspaceError
		if errors.As(workspaceErr, &problem) {
			reason = problem.Reason
		}
	} else if secretErr != nil {
		reason, message = "CredentialsPending", "Waiting for the worker credentials"
	}
	setDetailedCondition(piworker, "WorkspaceReady", workspaceReady && workspaceErr == nil && secretErr == nil, reason, message)

	// Compute and persist status conditions.
	if err := r.updateStatus(ctx, piworker, requeue, deploymentChanged); err != nil {
		logger.Error(err, "failed to update status")
		if requeue == nil {
			requeue = err
		}
	}

	if requeue != nil {
		logger.V(1).Info("reconcile completed with requeue", "err", requeue)
		if waitingForConsumers {
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		return ctrl.Result{Requeue: true}, nil
	}
	return ctrl.Result{}, nil
}

// stopUnsafeWorkspace prevents a subsequent Pod from silently mounting a replacement PVC.
func (r *PiWorkerReconciler) stopUnsafeWorkspace(ctx context.Context, piworker *ubiv1alpha1.PiWorker, n names) error {
	dep := &appsv1.Deployment{}
	if err := r.workspaceReader().Get(ctx, client.ObjectKey{Namespace: piworker.Namespace, Name: n.deployment}, dep); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if !workspaceOwnedDeployment(dep, piworker) {
		return fmt.Errorf("refusing to scale a Deployment not controlled by this PiWorker")
	}
	if !workspaceReferencesClaim(dep.Spec.Template.Spec.Volumes, workspaceClaimName(piworker)) {
		return nil
	}
	if dep.Spec.Replicas != nil && *dep.Spec.Replicas == 0 {
		return nil
	}
	base := dep.DeepCopy()
	dep.Spec.Replicas = ptr(int32(0))
	return r.Patch(ctx, dep, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

func (r *PiWorkerReconciler) reconcileDeployment(ctx context.Context, piworker *ubiv1alpha1.PiWorker, n names) (bool, error) {
	dep := r.desiredDeployment(piworker, n)
	if err := controllerutil.SetControllerReference(piworker, dep, r.Scheme); err != nil {
		return false, err
	}
	return r.createOrUpdateWithResult(ctx, dep, &appsv1.Deployment{})
}

func (r *PiWorkerReconciler) reconcileService(ctx context.Context, piworker *ubiv1alpha1.PiWorker, n names) error {
	svc := r.desiredService(piworker, n)
	if err := controllerutil.SetControllerReference(piworker, svc, r.Scheme); err != nil {
		return err
	}
	return r.createOrUpdate(ctx, svc, &corev1.Service{})
}

// cleanupLegacyIngresses checks only the deterministic and previously recorded names.
// A successful DELETE is not proof of removal: finalizers may keep the Ingress alive,
// so keep retrying until a later GET confirms it is gone (or no longer ours).
func (r *PiWorkerReconciler) cleanupLegacyIngresses(ctx context.Context, piworker *ubiv1alpha1.PiWorker, deterministicName, savedName string) error {
	var cleanupErr error
	seen := map[string]bool{}
	for _, name := range []string{deterministicName, savedName} {
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		ing := &networkingv1.Ingress{}
		key := client.ObjectKey{Namespace: piworker.Namespace, Name: name}
		if err := r.Get(ctx, key, ing); err != nil {
			if !apierrors.IsNotFound(err) {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("get legacy ingress %s: %w", key, err))
			}
			continue
		}
		owner := metav1.GetControllerOf(ing)
		if owner == nil || piworker.UID == "" || owner.UID != piworker.UID || owner.Name != piworker.Name || owner.Kind != "PiWorker" || !piWorkerOwnerGroup(owner.APIVersion) {
			log.FromContext(ctx).Info("warning: leaving legacy ingress not controlled by this PiWorker", "ingress", key)
			continue
		}
		if ing.DeletionTimestamp != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("legacy ingress %s is still deleting", key))
			continue
		}
		if ing.UID == "" || ing.ResourceVersion == "" {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("legacy ingress %s lacks UID or resourceVersion", key))
			continue
		}
		uid, resourceVersion := ing.UID, ing.ResourceVersion
		err := r.Delete(ctx, ing, client.Preconditions{UID: &uid, ResourceVersion: &resourceVersion})
		if err != nil && !apierrors.IsNotFound(err) {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("delete legacy ingress %s: %w", key, err))
			continue
		}
		cleanupErr = errors.Join(cleanupErr, fmt.Errorf("waiting to verify legacy ingress %s deletion", key))
	}
	return cleanupErr
}

func piWorkerOwnerGroup(apiVersion string) bool {
	gv, err := schema.ParseGroupVersion(apiVersion)
	return err == nil && gv.Group == ubiv1alpha1.GroupVersion.Group
}

// reconcileTokenSecret ensures a controller-owned Secret holding the auto-generated client
// bearer token exists. On first reconcile it generates a token, creates the Secret, sets an
// owner reference, and records the Secret name/key in status so kubectl can retrieve the
// token. On later reconciles the existing Secret data is preserved — the token is generated
// once per PiWorker and never rotated or overwritten by the controller. The token value is
// never logged or placed in status.
func (r *PiWorkerReconciler) reconcileTokenSecret(ctx context.Context, piworker *ubiv1alpha1.PiWorker, n names) error {
	// Already reconciled: just ensure the Secret still exists.
	if piworker.Status.BearerTokenSecretRef.Name != "" {
		existing := &corev1.Secret{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: piworker.Namespace, Name: piworker.Status.BearerTokenSecretRef.Name}, existing); err != nil {
			if apierrors.IsNotFound(err) {
				// Fall through to recreate with a fresh token.
			} else {
				return err
			}
		} else {
			return nil
		}
	}

	token, err := generateBearerToken()
	if err != nil {
		return err
	}
	sec := r.desiredTokenSecret(piworker, n, token)
	if err := controllerutil.SetControllerReference(piworker, sec, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, sec); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}

	piworker.Status.BearerTokenSecretRef = ubiv1alpha1.SecretKeySelector{
		Name: n.tokenSecret,
		Key:  bearerTokenKey,
	}
	return r.Status().Update(ctx, piworker)
}

// reconcileLiteLLMSecret ensures a controller-owned Secret holding the LiteLLM API key
// exists. The key value comes from spec.litellm.apiKey (provided by the client at CR
// creation); the controller projects it into the worker Pod from this Secret, which is
// garbage-collected with the PiWorker via its owner reference.
func (r *PiWorkerReconciler) reconcileLiteLLMSecret(ctx context.Context, piworker *ubiv1alpha1.PiWorker, n names) error {
	sec := r.desiredLiteLLMSecret(piworker, n)
	if err := controllerutil.SetControllerReference(piworker, sec, r.Scheme); err != nil {
		return err
	}
	return r.createOrUpdate(ctx, sec, &corev1.Secret{})
}

// createOrUpdate creates the object if absent or updates mutable fields to match the desired
// object. It relies on controller-runtime's semantic equality via the provided zero-valued
// existing object type for server-side apply-free mutation.
func (r *PiWorkerReconciler) createOrUpdate(ctx context.Context, desired client.Object, existing client.Object) error {
	_, err := r.createOrUpdateWithResult(ctx, desired, existing)
	return err
}

// createOrUpdateWithResult also reports a successful creation or patch so status cannot
// treat a stale cached Deployment as proof that the latest rollout is ready.
func (r *PiWorkerReconciler) createOrUpdateWithResult(ctx context.Context, desired client.Object, existing client.Object) (bool, error) {
	reader := client.Reader(r.Client)
	if _, ok := desired.(*appsv1.Deployment); ok {
		reader = r.workspaceReader()
	}
	err := reader.Get(ctx, client.ObjectKeyFromObject(desired), existing)
	if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, desired); err != nil {
			return false, err
		}
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if before, ok := existing.(*appsv1.Deployment); ok {
		wantOwner, gotOwner := metav1.GetControllerOf(desired), metav1.GetControllerOf(before)
		if wantOwner == nil || gotOwner == nil || wantOwner.UID != gotOwner.UID || wantOwner.Name != gotOwner.Name || gotOwner.Kind != "PiWorker" || !piWorkerOwnerGroup(gotOwner.APIVersion) {
			return false, fmt.Errorf("existing Deployment %s/%s has a different controller", before.Namespace, before.Name)
		}
	}
	// Preserve the runtime object's GVK and metadata uid/resourceVersion; patch the spec.
	patchBase := existing.DeepCopyObject().(client.Object)
	// Ensure the desired object carries its GVK so controller-runtime can build the patch
	// URL; objects constructed by the builders may lack APIVersion/Kind until the scheme
	// injects them, and a missing GVK surfaces as "name must be provided" patch errors.
	if gvk := existing.GetObjectKind().GroupVersionKind(); gvk.Kind != "" {
		desired.GetObjectKind().SetGroupVersionKind(gvk)
	}
	desired.SetResourceVersion(existing.GetResourceVersion())
	desired.SetUID(existing.GetUID())
	desired.SetGeneration(existing.GetGeneration())
	if desiredSvc, ok := desired.(*corev1.Service); ok {
		if existingSvc, ok := existing.(*corev1.Service); ok {
			// These values are assigned or defaulted by the API server. Preserve them on
			// every reconcile rather than attempting to clear immutable Service fields.
			allocated := existingSvc.Spec.DeepCopy()
			desiredSvc.Spec.ClusterIP = allocated.ClusterIP
			desiredSvc.Spec.ClusterIPs = allocated.ClusterIPs
			desiredSvc.Spec.IPFamilies = allocated.IPFamilies
			desiredSvc.Spec.IPFamilyPolicy = allocated.IPFamilyPolicy
			desiredSvc.Spec.InternalTrafficPolicy = allocated.InternalTrafficPolicy
			if desiredSvc.Spec.SessionAffinity == "" {
				desiredSvc.Spec.SessionAffinity = allocated.SessionAffinity
				desiredSvc.Spec.SessionAffinityConfig = allocated.SessionAffinityConfig
			}
		}
	}
	// Merge labels and annotations.
	mergedLabels := existing.GetLabels()
	if mergedLabels == nil {
		mergedLabels = map[string]string{}
	}
	for k, v := range desired.GetLabels() {
		mergedLabels[k] = v
	}
	desired.SetLabels(mergedLabels)
	if !specEqual(existing, desired) {
		patch := client.MergeFrom(patchBase)
		if _, ok := desired.(*appsv1.Deployment); ok {
			patch = client.MergeFromWithOptions(patchBase, client.MergeFromWithOptimisticLock{})
		}
		if err := r.Patch(ctx, desired, patch); err != nil {
			return false, fmt.Errorf("patch %s/%s: %w", desired.GetName(), desired.GetNamespace(), err)
		}
		if before, ok := existing.(*appsv1.Deployment); ok {
			if after, ok := desired.(*appsv1.Deployment); ok {
				// The API server may default a missing field back to its previous value.
				// Only delay readiness when the returned Deployment actually changed.
				return before.Generation != after.Generation || !reflect.DeepEqual(before.Spec, after.Spec), nil
			}
		}
		return true, nil
	}
	return false, nil
}

// specEqual reports whether the controller-managed spec of a and b match, so the
// reconciler can skip patching when there is no drift. This is required because an empty
// MergeFrom PATCH still bumps the object's generation, which (since the controller Owns
// the resource) re-triggers a reconcile and loops ~10×/sec, racing the Deployment
// controller and stalling status.observedGeneration. The desired objects set all
// API-server-defaulted fields explicitly (see resources.go), so a plain DeepEqual of
// the spec converges; labels are compared separately since createOrUpdate merges them.
func specEqual(a, b client.Object) bool {
	if !reflect.DeepEqual(a.GetLabels(), b.GetLabels()) {
		return false
	}
	switch ca := a.(type) {
	case *appsv1.Deployment:
		cb, ok := b.(*appsv1.Deployment)
		return ok && reflect.DeepEqual(ca.Spec, cb.Spec)
	case *corev1.Service:
		cb, ok := b.(*corev1.Service)
		return ok && reflect.DeepEqual(ca.Spec, cb.Spec)
	case *corev1.Secret:
		cb, ok := b.(*corev1.Secret)
		return ok && reflect.DeepEqual(ca.StringData, cb.StringData) && reflect.DeepEqual(ca.Data, cb.Data)
	default:
		return false
	}
}

// updateStatus derives conditions from the owned Deployment and writes status.
func (r *PiWorkerReconciler) updateStatus(ctx context.Context, piworker *ubiv1alpha1.PiWorker, requeue error, deploymentChanged bool) error {
	dep := &appsv1.Deployment{}
	getErr := r.Get(ctx, client.ObjectKey{Namespace: piworker.Namespace, Name: piworker.Status.WorkloadName}, dep)
	if getErr != nil && !apierrors.IsNotFound(getErr) {
		requeue = errors.Join(requeue, getErr)
	}

	var available, rolloutComplete bool
	if getErr == nil {
		for _, c := range dep.Status.Conditions {
			if c.Type == appsv1.DeploymentAvailable && c.Status == corev1.ConditionTrue {
				available = true
			}
		}
		replicas := int32(1)
		if dep.Spec.Replicas != nil {
			replicas = *dep.Spec.Replicas
		}
		rolloutComplete = dep.Status.ObservedGeneration >= dep.Generation &&
			dep.Status.UpdatedReplicas == replicas && dep.Status.Replicas == replicas &&
			dep.Status.AvailableReplicas >= replicas
	}

	workspaceReady := true
	if condition := meta.FindStatusCondition(piworker.Status.Conditions, "WorkspaceReady"); condition != nil {
		workspaceReady = condition.Status == metav1.ConditionTrue
	}
	setCondition(piworker, "Available", available)
	setCondition(piworker, "Ready", workspaceReady && available && rolloutComplete && !deploymentChanged && requeue == nil)
	if requeue != nil {
		setCondition(piworker, "Degraded", true)
	} else {
		setCondition(piworker, "Degraded", false)
	}
	setCondition(piworker, "Reconciling", requeue != nil)

	piworker.Status.ObservedGeneration = piworker.Generation
	current := &ubiv1alpha1.PiWorker{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(piworker), current); err == nil && reflect.DeepEqual(current.Status, piworker.Status) {
		if getErr != nil && !apierrors.IsNotFound(getErr) {
			return getErr
		}
		return nil
	}
	statusErr := r.Status().Update(ctx, piworker)
	if getErr != nil && !apierrors.IsNotFound(getErr) {
		return errors.Join(statusErr, getErr)
	}
	return statusErr
}

func (r *PiWorkerReconciler) workspaceReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

const workspacePVCIndex = "workspace.claimName"

func workspacePVCIndexValues(obj client.Object) []string {
	return []string{workspaceClaimName(obj.(*ubiv1alpha1.PiWorker))}
}

// mapWorkspacePVC maps retained PVC events without an owner reference.
func (r *PiWorkerReconciler) mapWorkspacePVC(ctx context.Context, obj client.Object) []reconcile.Request {
	workers := &ubiv1alpha1.PiWorkerList{}
	if err := r.List(ctx, workers, client.InNamespace(obj.GetNamespace()), client.MatchingFields{workspacePVCIndex: obj.GetName()}); err != nil {
		log.FromContext(ctx).Error(err, "Failed to find PiWorkers for workspace PVC", "pvc", obj.GetName())
		return nil
	}
	requests := make([]reconcile.Request, 0, len(workers.Items))
	for i := range workers.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&workers.Items[i])})
	}
	return requests
}

// SetupWithManager sets up the controller with the Manager, watching owned child resources.
func (r *PiWorkerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &ubiv1alpha1.PiWorker{}, workspacePVCIndex, workspacePVCIndexValues); err != nil {
		return fmt.Errorf("index workspace PVC names: %w", err)
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&ubiv1alpha1.PiWorker{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&networkingv1.Ingress{}).
		Owns(&corev1.Secret{}).
		Watches(&corev1.PersistentVolumeClaim{}, handler.EnqueueRequestsFromMapFunc(r.mapWorkspacePVC)).
		Named("piworker").
		Complete(r)
}
