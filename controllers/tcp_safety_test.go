// Copyright 2023 Clastix Labs
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	kamaji "github.com/clastix/kamaji/api/v1alpha1"
	. "github.com/onsi/gomega" //nolint:revive
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/component-base/featuregate"
	"k8s.io/utils/ptr"
	capi "sigs.k8s.io/cluster-api/api/core/v1beta1" //nolint:staticcheck,nolintlint // CAPI v1beta1 provider
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kcpv1 "github.com/clastix/cluster-api-control-plane-provider-kamaji/api/v1alpha1"
	ecr "github.com/clastix/cluster-api-control-plane-provider-kamaji/pkg/externalclusterreference"
	"github.com/clastix/cluster-api-control-plane-provider-kamaji/pkg/features"
)

const (
	testHost        = "example.test"
	priorUID        = "prior"
	foreignTCP      = "foreign"
	replacementTCP  = "replacement"
	unrelatedTCP    = "unrelated"
	upgradeKCP      = "upgrade"
	noWatch         = "no-watch"
	terminatingTCP  = "terminating"
	secondOwner     = "second-owner"
	oldCA           = "old-ca"
	changedStatus   = "changed-status"
	readFailure     = "unreadable"
	adminKey        = "admin.conf"
	adminName       = "admin"
	configKey       = "value"
	remoteNamespace = "remote-target"
	tcpKind         = "TenantControlPlane"
	caName          = "demo-ca"
	configName      = "demo-kubeconfig"
)

type testRemoteManager struct {
	ctrl.Manager

	remote client.Client
}

func (m testRemoteManager) GetClient() client.Client { return m.remote } //nolint:ireturn

func (m testRemoteManager) GetRESTMapper() meta.RESTMapper { //nolint:ireturn
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{kamaji.GroupVersion})
	mapper.Add(kamaji.GroupVersion.WithKind(tcpKind), meta.RESTScopeNamespace)

	return mapper
}

//nolint:funlen // Exercise the complete remote lifecycle with independent API stores.
func TestTenantTCPExternalCluster(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	cluster.Spec.ControlPlaneEndpoint.Host = testHost
	cluster.Status.InfrastructureReady = true
	kcp.Annotations = nil
	credentials := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: kcp.Namespace, Name: "remote"}, Data: map[string][]byte{configKey: []byte("fixture")}}
	kcp.Spec.Deployment.ExternalClusterReference = &kcpv1.ExternalClusterReference{
		DeploymentNamespace: remoteNamespace, KubeconfigSecretName: credentials.Name, KubeconfigSecretKey: configKey,
	}
	local := builder.WithObjects(kcp, cluster, credentials).Build()
	remoteBuilder, _, _ := tenantFixture(t)
	remote := remoteBuilder.Build()
	store := ecr.NewStore()
	check.Expect(store.Add(ecr.GenerateKeyNameFromKamaji(kcp), credentials.ResourceVersion, testRemoteManager{remote: remote}, func() {})).To(BeTrue())
	reconciler := &KamajiControlPlaneReconciler{client: local, apiReader: local, FeatureGates: testGates(t), ExternalClusterReferenceStore: store}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}
	_, err := reconciler.Reconcile(ctx, req)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(local.Get(ctx, req.NamespacedName, kcp)).To(Succeed())
	check.Expect(kcp.Finalizers).To(ConsistOf(ExternalClusterReferenceFinalizer))

	tcp := &kamaji.TenantControlPlane{}
	key := client.ObjectKey{Namespace: remoteNamespace, Name: "kcp-source"}
	check.Expect(remote.Get(ctx, key, tcp)).To(Succeed())
	check.Expect(tcp.OwnerReferences).To(BeEmpty())
	check.Expect(tcp.Annotations).NotTo(HaveKey(sourceUID))

	list := &kamaji.TenantControlPlaneList{}
	check.Expect(local.List(ctx, list)).To(Succeed())
	check.Expect(list.Items).To(BeEmpty())

	tcp.UID = "remote-uid"
	caSecret, admin := readyTCP(tcp)
	check.Expect(remote.Update(ctx, tcp)).To(Succeed())
	check.Expect(remote.Create(ctx, caSecret)).To(Succeed())
	check.Expect(remote.Create(ctx, admin)).To(Succeed())
	result, err := reconciler.Reconcile(ctx, req)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(result.RequeueAfter).To(BeZero())

	for name, field := range map[string]string{caName: corev1.TLSCertKey, configName: configKey} {
		secret := &corev1.Secret{}
		dest := client.ObjectKey{Namespace: cluster.Namespace, Name: name}
		check.Expect(local.Get(ctx, dest, secret)).To(Succeed())
		check.Expect(metav1.IsControlledBy(secret, kcp)).To(BeTrue())
		check.Expect(secret.Data[field]).NotTo(BeEmpty())
		check.Expect(apierrors.IsNotFound(remote.Get(ctx, dest, secret))).To(BeTrue())
	}

	check.Expect(local.Delete(ctx, kcp)).To(Succeed())
	_, err = reconciler.Reconcile(ctx, req)
	check.Expect(err).NotTo(HaveOccurred())
	check.Expect(apierrors.IsNotFound(remote.Get(ctx, key, tcp))).To(BeTrue())
	check.Expect(apierrors.IsNotFound(local.Get(ctx, req.NamespacedName, kcp))).To(BeTrue())
}

func readyTCP(tcp *kamaji.TenantControlPlane) (*corev1.Secret, *corev1.Secret) {
	tcp.Status.ControlPlaneEndpoint = "example.test:6443"
	tcp.Status.Kubernetes.Version.Status = ptr.To(kamaji.VersionReady)
	tcp.Status.KubeConfig.Admin.SecretName = adminName
	tcp.Status.Certificates.CA.SecretName = caName
	owner := *metav1.NewControllerRef(tcp, kamaji.GroupVersion.WithKind(tcpKind))

	return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: tcp.Namespace, Name: caName, OwnerReferences: []metav1.OwnerReference{owner}},
			Data:       map[string][]byte{"ca.crt": []byte("cert"), "ca.key": []byte("key")},
		}, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: tcp.Namespace, Name: adminName, OwnerReferences: []metav1.OwnerReference{owner}},
			Data:       map[string][]byte{adminKey: []byte("config")},
		}
}

func testGates(t *testing.T) featuregate.FeatureGate { //nolint:ireturn
	t.Helper()

	gates := featuregate.NewFeatureGate()
	NewWithT(t).Expect(gates.Add(map[featuregate.Feature]featuregate.FeatureSpec{
		features.SkipInfraClusterPatch:                  {Default: true, PreRelease: featuregate.Alpha},
		features.ExternalClusterReference:               {Default: true, PreRelease: featuregate.Alpha},
		features.ExternalClusterReferenceCrossNamespace: {Default: false, PreRelease: featuregate.Alpha},
	})).To(Succeed())

	return gates
}

func markPreviouslyReady(kcp *kcpv1.KamajiControlPlane) {
	kcp.Status.Initialized, kcp.Status.Ready = true, true
	kcp.Status.Conditions = []metav1.Condition{{Type: string(kcpv1.KamajiControlPlaneReadyConditionType), Status: metav1.ConditionTrue}}
}

func checkNotReady(t *testing.T, kcp *kcpv1.KamajiControlPlane) {
	t.Helper()
	check := NewWithT(t)
	check.Expect(kcp.Status.Initialized).To(BeTrue())
	check.Expect(kcp.Status.Ready).To(BeFalse())
	check.Expect(meta.IsStatusConditionFalse(kcp.Status.Conditions, string(kcpv1.KamajiControlPlaneReadyConditionType))).To(BeTrue())
}

func TestTenantTCPDiscovery(t *testing.T) {
	for _, scenario := range []struct {
		name      string
		status    int
		body      string
		available bool
	}{
		{"unavailable", http.StatusServiceUnavailable, "", false},
		{"absent", http.StatusNotFound, "", false},
		{"datastores only", http.StatusOK, `{"resources":[{"name":"datastores"}]}`, false},
		{"installed", http.StatusOK, `{"resources":[{"name":"tenantcontrolplanes"}]}`, true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			check := NewWithT(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(scenario.status)
				_, _ = w.Write([]byte(scenario.body))
			}))
			t.Cleanup(server.Close)

			available, err := discoverLocalTCP(&rest.Config{Host: server.URL})
			if scenario.status == http.StatusServiceUnavailable {
				check.Expect(err).To(HaveOccurred())
			} else {
				check.Expect(err).NotTo(HaveOccurred())
			}

			check.Expect(available).To(Equal(scenario.available))
		})
	}
}

func TestTenantTCPPreviousPlacement(t *testing.T) {
	for _, mode := range []string{upgradeKCP, "protected", readFailure, unrelatedTCP} {
		t.Run(mode, func(t *testing.T) {
			check, ctx := NewWithT(t), t.Context()

			builder, kcp, cluster := tenantFixture(t)
			if mode != upgradeKCP {
				kcp.Finalizers = []string{tcpCleanupFinalizer}
			}

			owner := *metav1.NewControllerRef(kcp, kcpv1.GroupVersion.WithKind("KamajiControlPlane"))
			if mode == unrelatedTCP {
				owner.UID = "other"
			}

			old := &kamaji.TenantControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: kcp.Namespace, Name: kcp.Name, UID: "prior-tcp", OwnerReferences: []metav1.OwnerReference{owner}}}
			api := builder.WithObjects(kcp, cluster, old).Build()
			reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}

			if mode == readFailure {
				reconciler.apiReader = interceptor.NewClient(api, interceptor.Funcs{
					Get: func(ctx context.Context, api client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*kamaji.TenantControlPlane); ok && key == req.NamespacedName {
							return context.DeadlineExceeded
						}

						return api.Get(ctx, key, obj, opts...)
					},
				})
			}

			if mode == upgradeKCP {
				_, err := reconciler.Reconcile(ctx, req)
				check.Expect(err).NotTo(HaveOccurred())
			}

			_, err := reconciler.Reconcile(ctx, req)
			current := &kamaji.TenantControlPlane{}
			check.Expect(api.Get(ctx, req.NamespacedName, current)).To(Succeed())
			check.Expect(current.ResourceVersion).To(Equal(old.ResourceVersion))
			getErr := api.Get(ctx, client.ObjectKeyFromObject(ownedTCP()), current)

			if mode == unrelatedTCP {
				check.Expect(err).NotTo(HaveOccurred())
				check.Expect(getErr).NotTo(HaveOccurred())

				return
			}

			check.Expect(err).To(HaveOccurred())

			if mode == readFailure {
				check.Expect(err).To(MatchError(context.DeadlineExceeded))
			}

			check.Expect(apierrors.IsNotFound(getErr)).To(BeTrue())
		})
	}
}

// Model the API server diverging from the cached TCP and source Secrets.
func credentialReads(mode string) interceptor.Funcs {
	staleSource := map[string]string{"stale-admin": adminName, "stale-ca": caName}[mode]

	return interceptor.Funcs{
		Get: func(ctx context.Context, api client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := api.Get(ctx, key, obj, opts...)
			if err != nil {
				return err //nolint:wrapcheck
			}

			switch live := obj.(type) {
			case *kamaji.TenantControlPlane:
				switch mode {
				case foreignTCP:
					live.Annotations[sourceUID] = "other"
				case replacementTCP:
					live.UID = "new"
				case terminatingTCP:
					live.DeletionTimestamp = ptr.To(metav1.Now())
				case changedStatus:
					live.Status.Kubernetes.Version.Status = nil
					live.ResourceVersion = "new"
				}
			case *corev1.Secret:
				if key.Namespace == testTenantNamespace && key.Name == staleSource {
					live.OwnerReferences[0].UID = priorUID
				}
			}

			return nil
		},
	}
}

func TestTenantTCPStaleDestination(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	tcp := ownedTCP()
	caSecret, admin := readyTCP(tcp)
	api := builder.WithObjects(tcp, caSecret, admin).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
	check.Expect(reconciler.createRequiredResources(ctx, nil, *cluster, *kcp, tcp)).To(Succeed())

	// The cached CA still matches the desired data. The API server, however,
	// has a different TCP's CA under the same key.
	dest := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: cluster.Namespace, Name: configName}}
	check.Expect(api.Delete(ctx, dest)).To(Succeed())

	live := caSecret.DeepCopy()
	live.Namespace = cluster.Namespace
	live.OwnerReferences[0].UID = priorUID
	live.Data["ca.crt"] = []byte("obsolete")
	reconciler.apiReader = interceptor.NewClient(api, interceptor.Funcs{
		Get: func(ctx context.Context, api client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if secret, ok := obj.(*corev1.Secret); ok && key == client.ObjectKeyFromObject(live) {
				live.DeepCopyInto(secret)

				return nil
			}

			return api.Get(ctx, key, obj, opts...)
		},
	})
	check.Expect(reconciler.createRequiredResources(ctx, nil, *cluster, *kcp, tcp)).To(MatchError(ContainSubstring("ownership conflict")))
	check.Expect(apierrors.IsNotFound(api.Get(ctx, client.ObjectKeyFromObject(dest), dest))).To(BeTrue())
}

func TestTenantTCPStaleInitialization(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	cluster.Spec.ControlPlaneEndpoint.Host = testHost
	cluster.Status.InfrastructureReady = true
	kcp.Finalizers = []string{tcpCleanupFinalizer}
	tcp := ownedTCP()
	caSecret, admin := readyTCP(tcp)
	api := builder.WithObjects(kcp, cluster, tcp, caSecret, admin).Build()
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: interceptor.NewClient(api, credentialReads(foreignTCP)), FeatureGates: testGates(t)}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}
	_, err := reconciler.Reconcile(ctx, req)
	check.Expect(err).To(MatchError(ContainSubstring("ownership conflict")))
	check.Expect(api.Get(ctx, req.NamespacedName, kcp)).To(Succeed())
	check.Expect(kcp.Spec.ControlPlaneEndpoint.Host).To(BeEmpty())
	check.Expect(kcp.Status.Initialized).To(BeFalse())
	check.Expect(meta.IsStatusConditionFalse(kcp.Status.Conditions, string(kcpv1.TenantControlPlaneCreatedConditionType))).To(BeTrue())
}

func TestTenantTCPWaitingAfterRestart(t *testing.T) {
	for _, mode := range []string{"recreate", "missing-version"} {
		t.Run(mode, func(t *testing.T) {
			check, ctx := NewWithT(t), t.Context()
			builder, kcp, cluster := tenantFixture(t)
			cluster.Spec.ControlPlaneEndpoint.Host = testHost
			cluster.Status.InfrastructureReady = true
			kcp.Finalizers = []string{tcpCleanupFinalizer}
			markPreviouslyReady(kcp)

			tcp := ownedTCP()
			if mode == "missing-version" {
				tcp.Status.ControlPlaneEndpoint = testHost + ":6443"
				builder.WithObjects(tcp)
			}

			api := builder.WithObjects(kcp, cluster).Build()
			reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api, FeatureGates: testGates(t)}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}
			result, err := reconciler.Reconcile(ctx, req)
			check.Expect(err).NotTo(HaveOccurred())
			check.Expect(result.RequeueAfter).To(Equal(time.Second))
			check.Expect(api.Get(ctx, client.ObjectKeyFromObject(tcp), tcp)).To(Succeed())
			check.Expect(api.Get(ctx, req.NamespacedName, kcp)).To(Succeed())
			check.Expect(meta.IsStatusConditionTrue(kcp.Status.Conditions, string(kcpv1.TenantControlPlaneCreatedConditionType))).To(BeTrue())
			checkNotReady(t, kcp)
		})
	}
}

func TestTenantTCPLateOwnershipConflict(t *testing.T) {
	check, ctx := NewWithT(t), t.Context()
	builder, kcp, cluster := tenantFixture(t)
	cluster.Spec.ControlPlaneEndpoint.Host = testHost
	cluster.Status.InfrastructureReady = true
	kcp.Finalizers = []string{tcpCleanupFinalizer}
	markPreviouslyReady(kcp)

	tcp := ownedTCP()
	caSecret, admin := readyTCP(tcp)
	api := builder.WithObjects(kcp, cluster, tcp, caSecret, admin).Build()
	reads := 0
	reader := interceptor.NewClient(api, interceptor.Funcs{
		Get: func(ctx context.Context, api client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if current, ok := obj.(*kamaji.TenantControlPlane); ok {
				reads++
				if reads == 2 {
					check.Expect(api.Get(ctx, key, current)).To(Succeed())
					current.Annotations[sourceUID] = priorUID
					check.Expect(api.Update(ctx, current)).To(Succeed())
				}
			}

			return api.Get(ctx, key, obj, opts...)
		},
	})
	reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: reader, FeatureGates: testGates(t)}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}
	_, err := reconciler.Reconcile(ctx, req)
	check.Expect(err).To(MatchError(ContainSubstring("ownership conflict")))
	check.Expect(api.Get(ctx, req.NamespacedName, kcp)).To(Succeed())
	checkNotReady(t, kcp)
	check.Expect(meta.IsStatusConditionFalse(kcp.Status.Conditions, string(kcpv1.TenantControlPlaneCreatedConditionType))).To(BeTrue())
	check.Expect(meta.IsStatusConditionFalse(kcp.Status.Conditions, string(kcpv1.KubeadmResourcesCreatedReadyConditionType))).To(BeTrue())
	checkCredentialsUnchanged(t, api, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: kcp.Namespace, Name: caName}}, false)
}

func TestTenantTCPBlockedKubeconfig(t *testing.T) {
	for _, mode := range []string{foreignTCP, terminatingTCP} {
		t.Run(mode, func(t *testing.T) {
			check, ctx := NewWithT(t), t.Context()
			builder, kcp, cluster := tenantFixture(t)
			tcp := ownedTCP()
			caSecret, admin := readyTCP(tcp)
			owner := *metav1.NewControllerRef(kcp, kcpv1.GroupVersion.WithKind("KamajiControlPlane"))
			destCA := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: kcp.Namespace, Name: caName, OwnerReferences: []metav1.OwnerReference{owner}},
				Type:       capi.ClusterSecretType,
				Data:       map[string][]byte{corev1.TLSCertKey: []byte("previous-cert"), corev1.TLSPrivateKeyKey: []byte("previous-key")},
			}
			config := destCA.DeepCopy()
			config.Name = configName
			config.Data = map[string][]byte{configKey: []byte("previous-config")}

			if mode == foreignTCP {
				config.OwnerReferences = kcp.OwnerReferences
			} else {
				config.Finalizers = []string{"test.example/hold"}
				config.DeletionTimestamp = ptr.To(metav1.Now())
			}

			api := builder.WithObjects(tcp, caSecret, admin, destCA, config).Build()
			reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}

			err := reconciler.createRequiredResources(ctx, nil, *cluster, *kcp, tcp)
			if mode == foreignTCP {
				check.Expect(err).To(MatchError(ContainSubstring("already owned")))
			} else {
				check.Expect(err).To(MatchError(ErrEnqueueBack))
			}

			for _, original := range []*corev1.Secret{destCA, config} {
				current := &corev1.Secret{}
				check.Expect(api.Get(ctx, client.ObjectKeyFromObject(original), current)).To(Succeed())
				check.Expect(current.ResourceVersion).To(Equal(original.ResourceVersion))
				check.Expect(current.Data).To(Equal(original.Data))
			}
		})
	}
}

func TestTenantTCPUnusableCredentials(t *testing.T) {
	for _, missingKey := range []bool{true, false} {
		check, ctx := NewWithT(t), t.Context()
		builder, kcp, cluster := tenantFixture(t)
		tcp := ownedTCP()
		caSecret, admin := readyTCP(tcp)

		stale := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: caName, Namespace: kcp.Namespace}}
		if missingKey {
			kcp.Annotations[kamaji.KubeconfigSecretKeyAnnotation] = "custom"
		} else {
			stale.DeletionTimestamp = ptr.To(metav1.Now())
			stale.Finalizers = []string{"example.org/hold"}
		}

		api := builder.WithObjects(tcp, caSecret, admin, stale).Build()
		reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}
		check.Expect(reconciler.createRequiredResources(ctx, nil, *cluster, *kcp, tcp)).To(HaveOccurred())
		checkCredentialsUnchanged(t, api, stale, true)
	}
}

func TestTenantTCPCredentialSafety(t *testing.T) {
	for _, mode := range []string{oldCA, secondOwner, foreignTCP, replacementTCP, terminatingTCP, "stale-admin", "stale-ca", changedStatus, noWatch} {
		t.Run(mode, func(t *testing.T) {
			check, ctx := NewWithT(t), t.Context()
			builder, kcp, cluster := tenantFixture(t)
			cluster.Spec.ControlPlaneEndpoint.Host = testHost
			cluster.Status.InfrastructureReady = true
			kcp.Finalizers = []string{tcpCleanupFinalizer}
			markPreviouslyReady(kcp)

			tcp := ownedTCP()
			caSecret, admin := readyTCP(tcp)
			stale := caSecret.DeepCopy()
			stale.Namespace = kcp.Namespace
			stale.OwnerReferences[0].UID = priorUID

			stale.Data["ca.crt"] = []byte("obsolete")
			if mode == secondOwner {
				stale.OwnerReferences = append([]metav1.OwnerReference{{Kind: "Cluster", Name: cluster.Name, UID: cluster.UID}}, stale.OwnerReferences...)
			}

			hasOldCA := mode == oldCA || mode == secondOwner
			if hasOldCA {
				builder.WithObjects(stale)
			}

			api := builder.WithObjects(kcp, cluster, tcp, caSecret, admin).Build()
			reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api, FeatureGates: testGates(t)}
			reconciler.apiReader = interceptor.NewClient(api, credentialReads(mode))
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(kcp)}
			result, err := reconciler.Reconcile(ctx, req)
			check.Expect(api.Get(ctx, req.NamespacedName, kcp)).To(Succeed())

			switch mode {
			case noWatch:
				check.Expect(err).NotTo(HaveOccurred())
				check.Expect(kcp.Status.Ready).To(BeTrue())
				check.Expect(result.RequeueAfter).To(BeNumerically(">", 0))

				return
			case terminatingTCP:
				check.Expect(err).NotTo(HaveOccurred())
				check.Expect(result.RequeueAfter).To(Equal(5 * time.Second))
			case changedStatus:
				check.Expect(err).NotTo(HaveOccurred())
				check.Expect(result.RequeueAfter).To(BeNumerically(">", 0))
			default:
				check.Expect(err).To(HaveOccurred())
			}

			checkNotReady(t, kcp)

			checkCredentialsUnchanged(t, api, stale, hasOldCA)
		})
	}
}

func checkCredentialsUnchanged(t *testing.T, api client.Reader, stale *corev1.Secret, hasOldCA bool) {
	t.Helper()
	check, ctx := NewWithT(t), t.Context()
	secret := &corev1.Secret{}
	check.Expect(apierrors.IsNotFound(api.Get(ctx, client.ObjectKey{Namespace: stale.Namespace, Name: configName}, secret))).To(BeTrue())

	getErr := api.Get(ctx, client.ObjectKeyFromObject(stale), secret)
	if hasOldCA {
		check.Expect(getErr).NotTo(HaveOccurred())
		check.Expect(secret.ResourceVersion).To(Equal(stale.ResourceVersion))
	} else {
		check.Expect(apierrors.IsNotFound(getErr)).To(BeTrue())
	}
}

func TestTenantTCPLocalCA(t *testing.T) {
	for _, valid := range []bool{true, false} {
		check, ctx := NewWithT(t), t.Context()
		builder, kcp, cluster := tenantFixture(t)
		kcp.Annotations = nil
		tcp := ownedTCP()
		tcp.Namespace = kcp.Namespace
		tcp.Annotations = nil

		caSecret, admin := readyTCP(tcp)
		if !valid {
			caSecret.OwnerReferences[0].UID = "previous"
		}

		api := builder.WithObjects(caSecret, admin, tcp).Build()
		reconciler := &KamajiControlPlaneReconciler{client: api, apiReader: api}

		err := reconciler.createRequiredResources(ctx, nil, *cluster, *kcp, tcp)
		if valid {
			check.Expect(err).NotTo(HaveOccurred())
		} else {
			check.Expect(err).To(HaveOccurred())
		}

		current := &corev1.Secret{}
		check.Expect(api.Get(ctx, client.ObjectKeyFromObject(caSecret), current)).To(Succeed())
		check.Expect(current.ResourceVersion).To(Equal(caSecret.ResourceVersion))
	}
}
