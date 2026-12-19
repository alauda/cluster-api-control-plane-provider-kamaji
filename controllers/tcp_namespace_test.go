// Copyright 2023 Clastix Labs
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"testing"
	"time"

	kamaji "github.com/clastix/kamaji/api/v1alpha1"
	. "github.com/onsi/gomega" //nolint:revive
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	capi "sigs.k8s.io/cluster-api/api/core/v1beta1" //nolint:staticcheck,nolintlint // CAPI v1beta1 provider
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kcpv1 "github.com/clastix/cluster-api-control-plane-provider-kamaji/api/v1alpha1"
)

const (
	testClusterName     = "demo"
	testTenantNamespace = testClusterName
)

func tenantFixture(t *testing.T) (*fake.ClientBuilder, *kcpv1.KamajiControlPlane, *capi.Cluster) {
	t.Helper()
	check := NewWithT(t)
	scheme := runtime.NewScheme()
	check.Expect(corev1.AddToScheme(scheme)).To(Succeed())
	check.Expect(kamaji.AddToScheme(scheme)).To(Succeed())
	check.Expect(kcpv1.AddToScheme(scheme)).To(Succeed())
	check.Expect(capi.AddToScheme(scheme)).To(Succeed())

	cluster := &capi.Cluster{ObjectMeta: metav1.ObjectMeta{Name: testClusterName, Namespace: platformNamespace, UID: "cluster"}}
	kcp := &kcpv1.KamajiControlPlane{ObjectMeta: metav1.ObjectMeta{
		Name: cluster.Name, Namespace: cluster.Namespace, UID: "source",
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cluster, capi.GroupVersion.WithKind("Cluster"))},
		Annotations:     map[string]string{tcpNamespaceAnnotation: testTenantNamespace, sourceUID: "forged"},
	}}
	kcp.Spec.Version = "v1.36.0"

	return fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(kcp), kcp, cluster
}

func ownedTCP() *kamaji.TenantControlPlane {
	return &kamaji.TenantControlPlane{ObjectMeta: metav1.ObjectMeta{
		Namespace: testTenantNamespace, Name: testClusterName, UID: "target",
		Annotations: map[string]string{
			sourceNamespace: platformNamespace,
			sourceName:      testClusterName,
			sourceUID:       "source",
		},
	}}
}

func TestTenantTCPProvision(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	api := builder.WithObjects(kcp, cluster).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}
	_, err := reconciler.Reconcile(ctx, req)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(api.Get(ctx, req.NamespacedName, kcp)).To(Succeed())
	check.Expect(kcp.Finalizers).To(ContainElement(tcpCleanupFinalizer))

	tcp := &kamaji.TenantControlPlane{}
	key := client.ObjectKeyFromObject(ownedTCP())
	check.Expect(apierrors.IsNotFound(api.Get(ctx, key, tcp))).To(BeTrue())
	_, err = reconciler.Reconcile(ctx, req)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(api.Get(ctx, key, tcp)).To(Succeed())
	check.Expect(tcp.OwnerReferences).To(BeEmpty())
	check.Expect(tcp.Annotations).To(Equal(ownedTCP().Annotations))
	check.Expect(apierrors.IsNotFound(api.Get(ctx, req.NamespacedName, &kamaji.TenantControlPlane{}))).To(BeTrue())

	version := tcp.ResourceVersion
	_, err = reconciler.Reconcile(ctx, req)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(api.Get(ctx, key, tcp)).To(Succeed())
	check.Expect(tcp.ResourceVersion).To(Equal(version))

	kcp.Spec.Replicas = ptr.To(int32(3))
	updated, err := reconciler.createOrUpdateTenantControlPlane(ctx, nil, *cluster, *kcp)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(updated.Spec.ControlPlane.Deployment.Replicas).To(HaveValue(Equal(int32(3))))
}

func TestTenantTCPPartialProbes(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	kcp.Finalizers = []string{tcpCleanupFinalizer}
	api := builder.WithObjects(kcp, cluster).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	reconcile := func(want *kamaji.ControlPlaneProbes) {
		t.Helper()
		tcp, err := reconciler.createOrUpdateTenantControlPlane(ctx, nil, *cluster, *kcp)
		check.Expect(err).NotTo(HaveOccurred())
		check.Expect(tcp.Spec.ControlPlane.Deployment.Probes).To(Equal(want))
	}

	startup := &kamaji.ProbeSet{Startup: &kamaji.ProbeSpec{FailureThreshold: ptr.To(int32(36))}}
	defaults := &kamaji.ProbeSet{Liveness: &kamaji.ProbeSpec{TimeoutSeconds: ptr.To(int32(10))}}
	kcp.Spec.ApiServer.Probes = startup
	reconcile(&kamaji.ControlPlaneProbes{APIServer: startup})
	kcp.Spec.Deployment.Probes = defaults
	kcp.Spec.ControllerManager.Probes = startup
	kcp.Spec.Scheduler.Probes = startup
	reconcile(&kamaji.ControlPlaneProbes{Liveness: defaults.Liveness, APIServer: startup, ControllerManager: startup, Scheduler: startup})
	kcp.Spec.ApiServer.Probes, kcp.Spec.ControllerManager.Probes, kcp.Spec.Scheduler.Probes = nil, nil, nil
	reconcile(&kamaji.ControlPlaneProbes{Liveness: defaults.Liveness})
	kcp.Spec.Deployment.Probes = nil
	reconcile(nil)
}

func TestTenantTCPFinalizerFailure(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	api := builder.WithObjects(kcp, cluster).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return context.DeadlineExceeded
		},
	}).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)})
	check.Expect(err).To(MatchError(context.DeadlineExceeded))

	list := &kamaji.TenantControlPlaneList{}
	check.Expect(api.List(ctx, list)).To(Succeed())
	check.Expect(list.Items).To(BeEmpty())
}

func TestTenantTCPConflict(t *testing.T) {
	for _, key := range []string{sourceNamespace, sourceName, sourceUID, "controller"} {
		t.Run(key, func(t *testing.T) {
			check, ctx := NewWithT(t), t.Context()
			builder, kcp, cluster := tenantFixture(t)
			kcp.Finalizers = []string{tcpCleanupFinalizer}
			markPreviouslyReady(kcp)

			tcp := ownedTCP()
			if key == "controller" {
				tcp.OwnerReferences = kcp.OwnerReferences
			} else {
				delete(tcp.Annotations, key)
			}

			api := builder.WithObjects(kcp, cluster, tcp).Build()
			reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
			_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)})
			check.Expect(err).To(HaveOccurred())

			current := &kamaji.TenantControlPlane{}
			check.Expect(api.Get(ctx, client.ObjectKeyFromObject(tcp), current)).To(Succeed())
			check.Expect(current.ResourceVersion).To(Equal(tcp.ResourceVersion))
			check.Expect(api.Get(ctx, client.ObjectKeyFromObject(kcp), kcp)).To(Succeed())
			check.Expect(kcp.Status.Conditions).To(ContainElement(HaveField("Status", metav1.ConditionFalse)))
			checkNotReady(t, kcp)
		})
	}
}

func TestTenantTCPCleanup(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, _ := tenantFixture(t)
	kcp.Finalizers = []string{tcpCleanupFinalizer, "other.example/hold"}
	kcp.DeletionTimestamp = ptr.To(metav1.Now())
	tcp := ownedTCP()
	tcp.Finalizers = []string{"kamaji.example/hold"}
	deletes := 0
	api := builder.WithObjects(kcp, tcp).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(ctx context.Context, api client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			deletes++
			options := (&client.DeleteOptions{}).ApplyOptions(opts)
			check.Expect(options.Preconditions).NotTo(BeNil())
			check.Expect(options.Preconditions.UID).To(HaveValue(Equal(tcp.UID)))
			check.Expect(options.Preconditions.ResourceVersion).To(HaveValue(Equal(tcp.ResourceVersion)))

			return api.Delete(ctx, obj, opts...)
		},
	}).Build()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}

	for range 2 {
		reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
		result, err := reconciler.Reconcile(ctx, req)
		check.Expect(err).NotTo(HaveOccurred())
		check.Expect(result.RequeueAfter).To(Equal(5 * time.Second))
		check.Expect(api.Get(ctx, req.NamespacedName, kcp)).To(Succeed())
		check.Expect(kcp.Finalizers).To(ContainElement(tcpCleanupFinalizer))
	}

	check.Expect(deletes).To(Equal(1))
	check.Expect(api.Get(ctx, client.ObjectKeyFromObject(tcp), tcp)).To(Succeed())
	check.Expect(tcp.DeletionTimestamp).NotTo(BeNil())
	tcp.Finalizers = nil
	check.Expect(api.Update(ctx, tcp)).To(Succeed())
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	_, err := reconciler.Reconcile(ctx, req)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(api.Get(ctx, req.NamespacedName, kcp)).To(Succeed())
	check.Expect(kcp.Finalizers).To(ConsistOf("other.example/hold"))
}

func TestTenantTCPEvents(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, _ := tenantFixture(t)
	api := builder.WithObjects(kcp).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	tcp := ownedTCP()
	check.Expect(reconciler.tenantTCPRequests(ctx, tcp)).To(ConsistOf(ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}))

	for _, mutate := range []func(*kamaji.TenantControlPlane){
		func(tcp *kamaji.TenantControlPlane) { tcp.Annotations = nil },
		func(tcp *kamaji.TenantControlPlane) { tcp.Annotations[sourceUID] = "old" },
		func(tcp *kamaji.TenantControlPlane) { tcp.Name = "elsewhere" },
		func(tcp *kamaji.TenantControlPlane) { tcp.Namespace = "elsewhere" },
	} {
		invalid := tcp.DeepCopy()
		mutate(invalid)
		check.Expect(reconciler.tenantTCPRequests(ctx, invalid)).To(BeEmpty())
	}
}

func TestTenantTCPCleanupGuards(t *testing.T) {
	const cacheMiss = "cache-miss"

	for _, mode := range []string{"foreign", "read-error", "delete-error", cacheMiss, "lost-target"} {
		t.Run(mode, func(t *testing.T) {
			check, ctx := NewWithT(t), t.Context()
			builder, kcp, _ := tenantFixture(t)
			kcp.Finalizers = []string{tcpCleanupFinalizer}
			kcp.DeletionTimestamp = ptr.To(metav1.Now())

			tcp := ownedTCP()
			if mode == "foreign" {
				tcp.Annotations[sourceUID] = "old"
			}

			if mode == "lost-target" {
				kcp.Annotations = nil
			}

			api := builder.WithObjects(kcp, tcp).Build()
			missing := interceptor.NewClient(api, interceptor.Funcs{
				Get: func(ctx context.Context, api client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*kamaji.TenantControlPlane); ok {
						return apierrors.NewNotFound(kamaji.GroupVersion.WithResource("tenantcontrolplanes").GroupResource(), key.Name)
					}

					return api.Get(ctx, key, obj, opts...)
				},
			})
			reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}

			switch mode {
			case "read-error":
				reconciler.apiReader = interceptor.NewClient(api, interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
					return context.DeadlineExceeded
				}})
			case "delete-error":
				reconciler.client = interceptor.NewClient(api, interceptor.Funcs{Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
					return context.DeadlineExceeded
				}})
			case cacheMiss:
				reconciler.client = missing
			}

			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}

			result, err := reconciler.Reconcile(ctx, req)
			if mode == cacheMiss {
				check.Expect(err).NotTo(HaveOccurred())
				check.Expect(result.RequeueAfter).To(BeNumerically(">", 0))
			} else {
				check.Expect(err).To(HaveOccurred())
				check.Expect(api.Get(ctx, client.ObjectKeyFromObject(tcp), tcp)).To(Succeed())
				check.Expect(tcp.DeletionTimestamp).To(BeNil())
			}

			check.Expect(api.Get(ctx, req.NamespacedName, kcp)).To(Succeed())
			check.Expect(kcp.Finalizers).To(ContainElement(tcpCleanupFinalizer))
		})
	}
}

func TestTenantTCPNamespaceIsClusterName(t *testing.T) {
	check := NewWithT(t)
	_, kcp, _ := tenantFixture(t)
	check.Expect(localTCPNamespace(kcp)).To(Equal(testClusterName))
	for _, name := range []string{"default", "kube-system", "kube-public", "kube-node-lease", "invalid.name"} {
		kcp.Name = name
		kcp.Annotations[tcpNamespaceAnnotation] = name
		_, err := localTCPNamespace(kcp)
		check.Expect(err).To(HaveOccurred(), name)
	}
}

func TestTenantTCPRejectsDifferentClusterName(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	cluster.Name = "different"
	kcp.OwnerReferences[0].Name = cluster.Name
	api := builder.WithObjects(kcp, cluster).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)})
	check.Expect(err).To(MatchError(ContainSubstring("must match owning Cluster")))

	check.Expect(api.Get(ctx, client.ObjectKeyFromObject(kcp), kcp)).To(Succeed())
	check.Expect(kcp.Finalizers).To(BeEmpty())
	check.Expect(kcp.Status.Ready).To(BeFalse())
	check.Expect(meta.IsStatusConditionFalse(kcp.Status.Conditions, string(kcpv1.TenantControlPlaneCreatedConditionType))).To(BeTrue())
	check.Expect(meta.IsStatusConditionFalse(kcp.Status.Conditions, string(kcpv1.KamajiControlPlaneReadyConditionType))).To(BeTrue())

	list := &kamaji.TenantControlPlaneList{}
	check.Expect(api.List(ctx, list)).To(Succeed())
	check.Expect(list.Items).To(BeEmpty())
}

func TestTenantTCPCompatibility(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	api := builder.Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}

	for _, value := range []string{"", "wrong", "hcp-demo"} {
		kcp.Annotations[tcpNamespaceAnnotation] = value
		_, err := localTCPNamespace(kcp)
		check.Expect(err).To(HaveOccurred())
		_, err = reconciler.createOrUpdateTenantControlPlane(ctx, nil, *cluster, *kcp)
		check.Expect(err).To(HaveOccurred())
	}

	delete(kcp.Annotations, tcpNamespaceAnnotation)
	tcp, err := reconciler.createOrUpdateTenantControlPlane(ctx, nil, *cluster, *kcp)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(metav1.IsControlledBy(tcp, kcp)).To(BeTrue())
	check.Expect(tcp.Namespace).To(Equal(kcp.Namespace))
	check.Expect(tcp.Annotations).NotTo(HaveKey(sourceUID))

	kcp.Annotations[tcpNamespaceAnnotation] = kcp.Namespace
	explicit, err := reconciler.createOrUpdateTenantControlPlane(ctx, nil, *cluster, *kcp)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(explicit.ResourceVersion).To(Equal(tcp.ResourceVersion))
	delete(kcp.Annotations, tcpNamespaceAnnotation)

	kcp.Spec.Deployment.ExternalClusterReference = &kcpv1.ExternalClusterReference{DeploymentNamespace: "remote-target"}
	kcp.Annotations[tcpNamespaceAnnotation] = testTenantNamespace
	_, err = reconciler.createOrUpdateTenantControlPlane(ctx, fake.NewClientBuilder().WithScheme(api.Scheme()).Build(), *cluster, *kcp)
	check.Expect(err).To(HaveOccurred())
}

func TestTenantTCPCredentials(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	tcp := ownedTCP()
	tcp.Status.KubeConfig.Admin.SecretName = "admin"
	tcp.Status.Certificates.CA.SecretName = "ca"
	api := builder.WithObjects(
		tcp,
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: tcp.Namespace, Name: "admin"}, Data: map[string][]byte{"admin.conf": []byte("config")}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: tcp.Namespace, Name: "ca"}, Data: map[string][]byte{"ca.crt": []byte("cert"), "ca.key": []byte("key")}},
	).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	check.Expect(reconciler.createRequiredResources(ctx, nil, *cluster, *kcp, tcp)).To(Succeed())

	for name, data := range map[string]map[string][]byte{
		"demo-ca":         {corev1.TLSCertKey: []byte("cert"), corev1.TLSPrivateKeyKey: []byte("key")},
		"demo-kubeconfig": {"value": []byte("config")},
	} {
		secret := &corev1.Secret{}
		check.Expect(api.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: name}, secret)).To(Succeed())
		check.Expect(secret.Data).To(Equal(data))
		check.Expect(metav1.IsControlledBy(secret, kcp)).To(BeTrue())
	}
}

func TestTenantTCPStaleSource(t *testing.T) {
	for _, mode := range []string{"replaced", "terminating", "unprotected"} {
		t.Run(mode, func(t *testing.T) {
			check := NewWithT(t)
			builder, kcp, cluster := tenantFixture(t)
			kcp.Finalizers = []string{tcpCleanupFinalizer}
			current := kcp.DeepCopy()

			switch mode {
			case "replaced":
				current.UID = "replacement"
			case "terminating":
				current.DeletionTimestamp = ptr.To(metav1.Now())
			case "unprotected":
				current.Finalizers = nil
			}

			api := builder.WithObjects(current, cluster).Build()
			reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
			_, err := reconciler.createOrUpdateTenantControlPlane(t.Context(), nil, *cluster, *kcp)
			check.Expect(err).To(HaveOccurred())

			list := &kamaji.TenantControlPlaneList{}
			check.Expect(api.List(t.Context(), list)).To(Succeed())
			check.Expect(list.Items).To(BeEmpty())
		})
	}
}

func TestTenantTCPCannotBeAdoptedLocally(t *testing.T) {
	check := NewWithT(t)

	for _, annotations := range []map[string]string{
		ownedTCP().Annotations,
		{sourceName: testClusterName},
		{sourceNamespace: testTenantNamespace},
		{sourceUID: ""},
	} {
		builder, kcp, cluster := tenantFixture(t)
		kcp.Namespace = testTenantNamespace
		kcp.Annotations = nil
		kcp.UID = "unrelated"
		tcp := ownedTCP()
		tcp.Annotations = annotations
		api := builder.WithObjects(tcp).Build()
		reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
		_, err := reconciler.createOrUpdateTenantControlPlane(t.Context(), nil, *cluster, *kcp)
		check.Expect(err).To(HaveOccurred())
	}
}

func TestTenantTCPWaitsForTermination(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	kcp.Finalizers = []string{tcpCleanupFinalizer}
	markPreviouslyReady(kcp)
	tcp := ownedTCP()
	tcp.Finalizers = []string{"example.org/hold"}
	tcp.DeletionTimestamp = ptr.To(metav1.Now())
	api := builder.WithObjects(kcp, cluster, tcp).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	result, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)})
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(result.RequeueAfter).To(Equal(5 * time.Second))
	check.Expect(api.Get(ctx, client.ObjectKeyFromObject(kcp), kcp)).To(Succeed())
	checkNotReady(t, kcp)

	current := &kamaji.TenantControlPlane{}
	check.Expect(api.Get(ctx, client.ObjectKeyFromObject(tcp), current)).To(Succeed())
	check.Expect(current.ResourceVersion).To(Equal(tcp.ResourceVersion))
}

func TestTenantTCPCleanupOwnershipRace(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, _ := tenantFixture(t)
	kcp.Finalizers = []string{tcpCleanupFinalizer}
	kcp.DeletionTimestamp = ptr.To(metav1.Now())
	tcp := ownedTCP()
	api := builder.WithObjects(kcp, tcp).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(ctx context.Context, api client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			// Another actor changes the source between the ownership check and DELETE.
			tcp.Annotations[sourceUID] = "changed"
			check.Expect(api.Update(ctx, tcp)).To(Succeed())

			return api.Delete(ctx, obj, opts...)
		},
	}).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}
	_, err := reconciler.Reconcile(ctx, req)
	check.Expect(apierrors.IsConflict(err)).To(BeTrue())
	_, err = reconciler.Reconcile(ctx, req)
	check.Expect(err).To(MatchError(ContainSubstring("ownership conflict")))
	check.Expect(api.Get(ctx, client.ObjectKeyFromObject(tcp), tcp)).To(Succeed())
	check.Expect(tcp.DeletionTimestamp).To(BeNil())
	check.Expect(api.Get(ctx, req.NamespacedName, kcp)).To(Succeed())
	check.Expect(kcp.Finalizers).To(ContainElement(tcpCleanupFinalizer))
}
