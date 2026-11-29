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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
)

// PiWorkerReconciler reconciles a PiWorker object into a hardened Pi coding-agent workload
// exposed through an authenticated WebSocket endpoint on a per-instance Service.
type PiWorkerReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	Config Config
}

// +kubebuilder:rbac:groups=ubi.pi.dev,resources=piworkers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=ubi.pi.dev,resources=piworkers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=ubi.pi.dev,resources=piworkers/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update;patch;delete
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

	// The CRD requires a nonempty bearerTokenSecretRef on status writes. Creating the
	// token first normally populates it before the first status update.
	secretErr := r.reconcileTokenSecret(ctx, piworker, n)
	if secretErr == nil {
		secretErr = r.reconcileLiteLLMSecret(ctx, piworker, n)
	}
	requeue = errors.Join(requeue, secretErr)

	var deploymentChanged bool
	if secretErr == nil {
		// Attempt both resources even if one fails, but never declare Ready on an error.
		var deploymentErr error
		deploymentChanged, deploymentErr = r.reconcileDeployment(ctx, piworker, n)
		requeue = errors.Join(requeue, deploymentErr)
		requeue = errors.Join(requeue, r.reconcileService(ctx, piworker, n))
	}

	// Compute and persist status conditions.
	if err := r.updateStatus(ctx, piworker, requeue, deploymentChanged); err != nil {
		logger.Error(err, "failed to update status")
		if requeue == nil {
			requeue = err
		}
	}

	if requeue != nil {
		logger.V(1).Info("reconcile completed with requeue", "err", requeue)
		return ctrl.Result{Requeue: true}, nil
	}
	return ctrl.Result{}, nil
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
	err := r.Get(ctx, client.ObjectKeyFromObject(desired), existing)
	if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, desired); err != nil {
			return false, err
		}
		return true, nil
	}
	if err != nil {
		return false, err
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
		if err := r.Patch(ctx, desired, client.MergeFrom(patchBase)); err != nil {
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

	setCondition(piworker, "Available", available)
	setCondition(piworker, "Ready", available && rolloutComplete && !deploymentChanged && requeue == nil)
	if requeue != nil {
		setCondition(piworker, "Degraded", true)
	} else {
		setCondition(piworker, "Degraded", false)
	}
	setCondition(piworker, "Reconciling", requeue != nil)

	piworker.Status.ObservedGeneration = piworker.Generation
	statusErr := r.Status().Update(ctx, piworker)
	if getErr != nil && !apierrors.IsNotFound(getErr) {
		return errors.Join(statusErr, getErr)
	}
	return statusErr
}

// SetupWithManager sets up the controller with the Manager, watching owned child resources.
func (r *PiWorkerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&ubiv1alpha1.PiWorker{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&networkingv1.Ingress{}).
		Owns(&corev1.Secret{}).
		Named("piworker").
		Complete(r)
}
