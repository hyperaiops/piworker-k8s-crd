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
	"os"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ubiv1alpha1 "github.com/yfxue/pi-agent-operator/api/v1alpha1"
)

const testWorkerImage = "piworker-worker:test"

var _ = Describe("PiWorker Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			resourceName      = "test-resource"
			resourceNamespace = "default"
		)

		ctx := context.Background()
		var usingExisting bool
		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: resourceNamespace,
		}

		BeforeEach(func() {
			// These tests explicitly remove retained PVCs; never do so against a real cluster.
			usingExisting = testEnv.UseExistingCluster != nil && *testEnv.UseExistingCluster
			if testEnv.UseExistingCluster == nil {
				usingExisting = strings.EqualFold(os.Getenv("USE_EXISTING_CLUSTER"), "true")
			}
			Expect(usingExisting).To(BeFalse(), "controller tests require an isolated envtest cluster")
			By("creating the custom resource for the Kind PiWorker")
			piworker := &ubiv1alpha1.PiWorker{}
			err := k8sClient.Get(ctx, typeNamespacedName, piworker)
			if err != nil && errors.IsNotFound(err) {
				resource := &ubiv1alpha1.PiWorker{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					Spec: ubiv1alpha1.PiWorkerSpec{
						Model: "gpt-4.1",
						LiteLLM: ubiv1alpha1.LiteLLMSpec{
							BaseURL: "http://litellm-proxy:4000/v1",
							APIKey:  "sk-test-litellm-key",
						},
						Auth: ubiv1alpha1.PiAuthSpec{
							AllowedOrigins: []string{"https://console.example.com"},
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			if usingExisting {
				return
			}
			resource := &ubiv1alpha1.PiWorker{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			if errors.IsNotFound(err) {
				return
			}
			Expect(err).NotTo(HaveOccurred())
			// envtest runs neither garbage collection nor the Deployment controller. Remove
			// the simulated workload first and reconcile deletion to release protection.
			n := resourceNames(resource)
			deleteIfPresent := func(obj client.Object) {
				obj.SetNamespace(resourceNamespace)
				err := k8sClient.Delete(ctx, obj)
				Expect(err == nil || errors.IsNotFound(err)).To(BeTrue(), "%v", err)
			}
			deleteIfPresent(&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: n.deployment}})
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
			r := &PiWorkerReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Eventually(func() bool {
				return errors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, &ubiv1alpha1.PiWorker{}))
			}).Should(BeTrue())
			deleteIfPresent(&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: n.service}})
			deleteIfPresent(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: n.tokenSecret}})
			deleteIfPresent(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: n.litellmSecret}})
			// There are no Pods in these tests and envtest does not run the PVC
			// protection controller, so clear any API-added protection finalizer.
			pvcKey := types.NamespacedName{Namespace: resourceNamespace, Name: workspaceClaimName(resource)}
			pvc := &corev1.PersistentVolumeClaim{}
			err = k8sClient.Get(ctx, pvcKey, pvc)
			if err == nil {
				pvc.Finalizers = nil
				Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
				Expect(k8sClient.Delete(ctx, pvc)).To(Succeed())
				Eventually(func() bool { return errors.IsNotFound(k8sClient.Get(ctx, pvcKey, &corev1.PersistentVolumeClaim{})) }).Should(BeTrue())
			} else {
				Expect(errors.IsNotFound(err)).To(BeTrue(), "%v", err)
			}
		})

		It("should successfully reconcile the resource and create child resources", func() {
			By("Reconciling the created resource")
			controllerReconciler := &PiWorkerReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
				Config: Config{WorkerImage: testWorkerImage},
			}

			result, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("reading back the PiWorker to inspect generated status")
			piworker := &ubiv1alpha1.PiWorker{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, piworker)).To(Succeed())
			Expect(piworker.Status.Host).To(BeEmpty())
			Expect(piworker.Status.WorkloadName).NotTo(BeEmpty())
			Expect(piworker.Status.ServiceName).NotTo(BeEmpty())
			Expect(piworker.Status.Endpoint).To(Equal(fmt.Sprintf("ws://%s.%s.svc:8080/v1/rpc", piworker.Status.ServiceName, resourceNamespace)))
			Expect(piworker.Status.IngressName).To(BeEmpty())

			By("verifying the controller auto-generated a bearer token Secret and recorded its ref")
			Expect(piworker.Status.BearerTokenSecretRef.Name).NotTo(BeEmpty())
			Expect(piworker.Status.BearerTokenSecretRef.Key).To(Equal("token"))
			tokenSecret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{
				Name:      piworker.Status.BearerTokenSecretRef.Name,
				Namespace: resourceNamespace,
			}, tokenSecret)).To(Succeed())
			Expect(tokenSecret.Data).To(HaveKey("token"))
			Expect(len(tokenSecret.Data["token"])).To(BeNumerically(">", 0))

			By("verifying the Deployment was created with the controlled worker image")
			dep := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{
				Name:      piworker.Status.WorkloadName,
				Namespace: resourceNamespace,
			}, dep)).To(Succeed())
			Expect(dep.Spec.Template.Spec.Containers).To(HaveLen(1))
			Expect(dep.Spec.Template.Spec.Containers[0].Image).To(Equal(testWorkerImage))
			Expect(*dep.Spec.Replicas).To(Equal(int32(1)))
			Expect(dep.Spec.Strategy.Type).To(Equal(appsv1.RecreateDeploymentStrategyType))
			Expect(dep.Spec.Template.Spec.AutomountServiceAccountToken).To(Equal(ptr(false)))

			By("verifying the retained automatic PVC and its recorded identity")
			pvc := &corev1.PersistentVolumeClaim{}
			pvcKey := types.NamespacedName{Name: workspaceClaimName(piworker), Namespace: resourceNamespace}
			Expect(k8sClient.Get(ctx, pvcKey, pvc)).To(Succeed())
			Expect(pvc.UID).NotTo(BeEmpty())
			Expect(piworker.Status.WorkspacePVCName).To(Equal(pvc.Name))
			Expect(piworker.Status.WorkspacePVCUID).To(Equal(string(pvc.UID)))
			Expect(pvc.OwnerReferences).To(BeEmpty())
			Expect(pvc.Spec.StorageClassName).To(Equal(ptr("longhorn")))
			Expect(pvc.Spec.AccessModes).To(Equal([]corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}))
			storage := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
			Expect(storage.Cmp(resource.MustParse("1Gi"))).To(Equal(0))
			Expect(dep.Spec.Template.Spec.Volumes).To(ContainElement(corev1.Volume{
				Name: "workspace", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name}},
			}))
			Expect(meta.FindStatusCondition(piworker.Status.Conditions, "WorkspaceReady").Status).To(Equal(metav1.ConditionFalse))
			Expect(meta.FindStatusCondition(piworker.Status.Conditions, "Ready").Status).To(Equal(metav1.ConditionFalse))
			sc := dep.Spec.Template.Spec.SecurityContext
			Expect(*sc.RunAsNonRoot).To(BeTrue())
			Expect(sc.SeccompProfile.Type).To(Equal(corev1.SeccompProfileTypeRuntimeDefault))
			csc := dep.Spec.Template.Spec.Containers[0].SecurityContext
			Expect(*csc.ReadOnlyRootFilesystem).To(BeTrue())
			Expect(*csc.AllowPrivilegeEscalation).To(BeFalse())
			Expect(csc.Capabilities.Drop).To(ContainElement(corev1.Capability("ALL")))

			By("verifying manual Pi processes receive the same model and agent configuration")
			Expect(dep.Spec.Template.Spec.Containers[0].Env).To(ContainElements(
				corev1.EnvVar{Name: "PI_CODING_AGENT_DIR", Value: "/workspace/.pi/agent"},
				corev1.EnvVar{Name: "PI_LITELLM_BASE_URL", Value: piworker.Spec.LiteLLM.BaseURL},
				corev1.EnvVar{Name: "PI_LITELLM_MODEL", Value: piworker.Spec.Model},
				corev1.EnvVar{Name: "PI_LITELLM_API_KEY_FILE", Value: "/secrets/litellm/" + litellmAPIKeyKey},
			))

			By("verifying credentials are projected as Secret volumes, not env values")
			var hasSecretEnv bool
			for _, e := range dep.Spec.Template.Spec.Containers[0].Env {
				if e.Name == "API_KEY" || e.Name == "TOKEN" {
					hasSecretEnv = true
				}
			}
			Expect(hasSecretEnv).To(BeFalse())
			Expect(dep.Spec.Template.Spec.Containers[0].VolumeMounts).To(
				ContainElement(corev1.VolumeMount{Name: "litellm-secret", MountPath: "/secrets/litellm", ReadOnly: true}))
			Expect(dep.Spec.Template.Spec.Containers[0].VolumeMounts).To(
				ContainElement(corev1.VolumeMount{Name: "client-secret", MountPath: "/secrets/client", ReadOnly: true}))

			By("verifying the Service was created")
			svc := &corev1.Service{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{
				Name:      piworker.Status.ServiceName,
				Namespace: resourceNamespace,
			}, svc)).To(Succeed())
			Expect(svc.Spec.Type).To(Equal(corev1.ServiceTypeClusterIP))
			Expect(svc.Spec.Ports).To(HaveLen(1))
			Expect(svc.Spec.Ports[0].Port).To(Equal(int32(8080)))

			By("verifying no Ingress was created")
			ing := &networkingv1.Ingress{}
			err = k8sClient.Get(ctx, types.NamespacedName{
				Name: resourceNames(piworker).ingress, Namespace: resourceNamespace,
			}, ing)
			Expect(errors.IsNotFound(err)).To(BeTrue())

			By("verifying owner references link children to the PiWorker")
			Expect(dep.OwnerReferences).To(HaveLen(1))
			Expect(dep.OwnerReferences[0].UID).To(Equal(piworker.UID))
			Expect(svc.OwnerReferences).To(HaveLen(1))

			By("verifying a second reconcile keeps the Service and Deployment stable")
			prevEndpoint := piworker.Status.Endpoint
			prevDeploymentVersion := dep.ResourceVersion
			prevServiceVersion := svc.ResourceVersion
			result, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.Requeue).To(BeFalse())
			Expect(k8sClient.Get(ctx, typeNamespacedName, piworker)).To(Succeed())
			Expect(piworker.Status.Endpoint).To(Equal(prevEndpoint))
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: dep.Name, Namespace: resourceNamespace}, dep)).To(Succeed())
			Expect(dep.ResourceVersion).To(Equal(prevDeploymentVersion))
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: resourceNamespace}, svc)).To(Succeed())
			Expect(svc.ResourceVersion).To(Equal(prevServiceVersion))

			By("simulating Deployment availability while the PVC is still pending")
			dep.Status.ObservedGeneration = dep.Generation
			dep.Status.Replicas = 1
			dep.Status.UpdatedReplicas = 1
			dep.Status.AvailableReplicas = 1
			dep.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue}}
			Expect(k8sClient.Status().Update(ctx, dep)).To(Succeed())
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, typeNamespacedName, piworker)).To(Succeed())
			Expect(meta.FindStatusCondition(piworker.Status.Conditions, "Ready").Status).To(Equal(metav1.ConditionFalse))

			By("simulating PVC binding and capacity because envtest has no CSI provisioner")
			Expect(k8sClient.Get(ctx, pvcKey, pvc)).To(Succeed())
			pvc.Status.Phase = corev1.ClaimBound
			pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
			Expect(k8sClient.Status().Update(ctx, pvc)).To(Succeed())
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, typeNamespacedName, piworker)).To(Succeed())
			Expect(meta.FindStatusCondition(piworker.Status.Conditions, "WorkspaceReady").Status).To(Equal(metav1.ConditionTrue))
			Expect(meta.FindStatusCondition(piworker.Status.Conditions, "Ready").Status).To(Equal(metav1.ConditionTrue))
		})

		It("should set a container port matching the Service target", func() {
			controllerReconciler := &PiWorkerReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
				Config: Config{WorkerImage: testWorkerImage},
			}
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			piworker := &ubiv1alpha1.PiWorker{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, piworker)).To(Succeed())
			svc := &corev1.Service{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{
				Name: piworker.Status.ServiceName, Namespace: resourceNamespace,
			}, svc)).To(Succeed())
			dep := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{
				Name: piworker.Status.WorkloadName, Namespace: resourceNamespace,
			}, dep)).To(Succeed())
			Expect(dep.Spec.Template.Spec.Containers[0].Ports[0].Name).To(Equal(svc.Spec.Ports[0].TargetPort.String()))
			Expect(intstr.FromString(dep.Spec.Template.Spec.Containers[0].Ports[0].Name)).To(Equal(svc.Spec.Ports[0].TargetPort))
		})
	})

	// Keep intstr import referenced for the port equality helper above.
	_ = intstr.FromInt(0)
	_ = fmt.Sprintf
	_ = time.Second
})
