// Copyright 2023 Clastix Labs
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"fmt"

	kamajiv1alpha1 "github.com/clastix/kamaji/api/v1alpha1"
	"github.com/pkg/errors"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	capiv1beta1 "sigs.k8s.io/cluster-api/api/core/v1beta1" //nolint:staticcheck,nolintlint // TODO: migrate to v1beta2
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/clastix/cluster-api-control-plane-provider-kamaji/api/v1alpha1"
)

var ErrEnqueueBack = errors.New("enqueue back")

var errTenantSnapshot = errors.New("cannot confirm tenant TCP before copying credentials")

// CreateOrUpdate skips the write when data matches. Use live reads so a
// cached no-op cannot hide replacement or deletion of a destination Secret.
type credentialClient struct {
	client.Client

	reader client.Reader
}

func (c credentialClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.reader.Get(ctx, key, obj, opts...) //nolint:wrapcheck
}

//+kubebuilder:rbac:groups="",resources="secrets",verbs=get;list;watch;create;update;patch

func (r *KamajiControlPlaneReconciler) createRequiredResources(ctx context.Context, remoteClient client.Client, cluster capiv1beta1.Cluster, kcp v1alpha1.KamajiControlPlane, tcp *kamajiv1alpha1.TenantControlPlane) error {
	reader := r.apiReader
	if remoteClient != nil {
		reader = remoteClient
	} else if tcp.Namespace != kcp.Namespace {
		err := r.validateTenantSnapshot(ctx, &kcp, tcp)
		if err != nil {
			return fmt.Errorf("%w: %w", errTenantSnapshot, err)
		}
	}

	// Validate both sources before modifying either CAPI Secret. In particular,
	// don't publish a new kubeconfig while a previous TCP still owns the CA.
	caSecret, err := readCredential(ctx, reader, tcp, tcp.Status.Certificates.CA.SecretName, "CA")
	if err != nil {
		return err
	}

	admin, err := readCredential(ctx, reader, tcp, tcp.Status.KubeConfig.Admin.SecretName, "admin kubeconfig")
	if err != nil {
		return err
	}

	value := admin.Data[adminSecretKey(kcp)]
	if len(value) == 0 {
		return errors.New("missing key from *kamajiv1alpha1.TenantControlPlane admin kubeconfig secret")
	}

	// The two Secret writes are not atomic. Catch existing kubeconfig
	// conflicts before changing the CA, then recheck at write time.
	err = r.checkKubeconfigDestination(ctx, cluster, &kcp)
	if err != nil {
		return err
	}

	err = r.createOrUpdateCertificateAuthority(ctx, caSecret, cluster, kcp, tcp)
	if err != nil {
		return err
	}

	return r.createOrUpdateKubeconfig(ctx, value, cluster, kcp, tcp)
}

func credentialLabels(labels map[string]string, cluster, tcp, purpose string) map[string]string {
	if labels == nil {
		labels = map[string]string{}
	}

	labels[capiv1beta1.ClusterNameLabel] = cluster
	labels["kamaji.clastix.io/component"] = "capi"
	labels["kamaji.clastix.io/secret"] = purpose
	labels["kamaji.clastix.io/cluster"] = cluster
	labels["kamaji.clastix.io/tcp"] = tcp

	return labels
}

func adminSecretKey(kcp v1alpha1.KamajiControlPlane) string {
	if key := kcp.Annotations[kamajiv1alpha1.KubeconfigSecretKeyAnnotation]; key != "" {
		return key
	}

	if kcp.Spec.Network.AdvertiseAddress != "" {
		return "admin.svc"
	}

	return "admin.conf"
}

func readCredential(ctx context.Context, reader client.Reader, tcp *kamajiv1alpha1.TenantControlPlane, name, purpose string) (*corev1.Secret, error) {
	if name == "" {
		return nil, fmt.Errorf("%s still unprocessed by Kamaji: %w", purpose, ErrEnqueueBack)
	}

	secret := &corev1.Secret{}
	key := client.ObjectKey{Namespace: tcp.Namespace, Name: name}

	err := reader.Get(ctx, key, secret)
	if err != nil {
		return nil, fmt.Errorf("read %s Secret %s: %w", purpose, key, err)
	}

	if secret.DeletionTimestamp != nil {
		return nil, fmt.Errorf("%s Secret %s is terminating: %w", purpose, key, ErrEnqueueBack)
	}

	for _, owner := range secret.OwnerReferences {
		if owner.Kind == "TenantControlPlane" && (owner.UID != tcp.UID || owner.Name != tcp.Name || !metav1.IsControlledBy(secret, tcp)) {
			return nil, fmt.Errorf("TCP ownership conflict on %s Secret %s", purpose, key)
		}
	}

	return secret, nil
}

// The local Kamaji CA can already be the CAPI Secret. An identically named
// remote Secret or a leftover CA from a previous TCP is never the same object.
func isLocalTCPCA(dest, source *corev1.Secret, kcp v1alpha1.KamajiControlPlane, tcp *kamajiv1alpha1.TenantControlPlane) bool {
	return kcp.Spec.Deployment.ExternalClusterReference == nil &&
		client.ObjectKeyFromObject(dest) == client.ObjectKeyFromObject(source) &&
		tcp.UID != "" && metav1.IsControlledBy(dest, tcp)
}

// createOrUpdateCertificateAuthority takes care of translating corev1.Secret from Kamaji to CAPI expected resource,
// also in regard to the naming conventions according to the Cluster API contracts about Kubeconfig.
//
// more info: https://cluster-api.sigs.k8s.io/developer/architecture/controllers/cluster.html#secrets
func (r *KamajiControlPlaneReconciler) createOrUpdateCertificateAuthority(ctx context.Context, kamajiCA *corev1.Secret, cluster capiv1beta1.Cluster, kcp v1alpha1.KamajiControlPlane, tcp *kamajiv1alpha1.TenantControlPlane) error {
	capiCA := &corev1.Secret{}
	capiCA.Name = cluster.Name + "-ca"
	capiCA.Namespace = cluster.Namespace

	dest := credentialClient{Client: r.client, reader: r.apiReader}

	err := retryTCPConflict(func() error {
		_, scopeErr := controllerutil.CreateOrUpdate(ctx, dest, capiCA, func() error {
			if capiCA.DeletionTimestamp != nil {
				return fmt.Errorf("destination CA Secret %s is terminating: %w", client.ObjectKeyFromObject(capiCA), ErrEnqueueBack)
			}

			for _, owner := range capiCA.OwnerReferences {
				if owner.Kind != "TenantControlPlane" {
					continue
				}

				if isLocalTCPCA(capiCA, kamajiCA, kcp, tcp) {
					return nil
				}

				return fmt.Errorf("TCP ownership conflict on destination CA Secret %s", client.ObjectKeyFromObject(capiCA))
			}

			crt, found := kamajiCA.Data["ca.crt"]
			if !found {
				return errors.New("missing Certificate value from *kamajiv1alpha1.TenantControlPlane CA")
			}

			key, found := kamajiCA.Data["ca.key"]
			if !found {
				return errors.New("missing Private Key value from *kamajiv1alpha1.TenantControlPlane CA")
			}

			capiCA.SetLabels(credentialLabels(kamajiCA.Labels, cluster.Name, tcp.Name, "ca"))

			capiCA.Data = map[string][]byte{
				corev1.TLSCertKey:       crt,
				corev1.TLSPrivateKeyKey: key,
			}
			capiCA.Type = capiv1beta1.ClusterSecretType

			return controllerutil.SetControllerReference(&kcp, capiCA, r.client.Scheme())
		})

		return scopeErr //nolint:wrapcheck
	})
	if err != nil {
		return errors.Wrap(err, "cannot create or update CA secret")
	}

	return nil
}

func (r *KamajiControlPlaneReconciler) checkKubeconfigDestination(ctx context.Context, cluster capiv1beta1.Cluster, kcp *v1alpha1.KamajiControlPlane) error {
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + "-kubeconfig"}
	secret := &corev1.Secret{}

	err := r.apiReader.Get(ctx, key, secret)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("read destination kubeconfig Secret %s: %w", key, err)
	}

	return r.setKubeconfigOwner(kcp, secret)
}

func (r *KamajiControlPlaneReconciler) setKubeconfigOwner(kcp *v1alpha1.KamajiControlPlane, secret *corev1.Secret) error {
	if secret.DeletionTimestamp != nil {
		return fmt.Errorf("destination kubeconfig Secret %s is terminating: %w", client.ObjectKeyFromObject(secret), ErrEnqueueBack)
	}

	return controllerutil.SetControllerReference(kcp, secret, r.client.Scheme()) //nolint:wrapcheck
}

// createOrUpdateKubeconfig takes care of translating corev1.Secret from Kamaji to CAPI expected resource,
// also in regard to the naming conventions according to the Cluster API contracts about kubeconfig.
//
// more info: https://cluster-api.sigs.k8s.io/developer/architecture/controllers/cluster.html#secrets
func (r *KamajiControlPlaneReconciler) createOrUpdateKubeconfig(ctx context.Context, value []byte, cluster capiv1beta1.Cluster, kcp v1alpha1.KamajiControlPlane, tcp *kamajiv1alpha1.TenantControlPlane) error {
	capiAdminKubeconfig := &corev1.Secret{}
	capiAdminKubeconfig.Name = cluster.Name + "-kubeconfig"
	capiAdminKubeconfig.Namespace = cluster.Namespace

	dest := credentialClient{Client: r.client, reader: r.apiReader}

	err := retryTCPConflict(func() error {
		_, scopeErr := controllerutil.CreateOrUpdate(ctx, dest, capiAdminKubeconfig, func() error {
			capiAdminKubeconfig.SetLabels(credentialLabels(capiAdminKubeconfig.Labels, cluster.Name, tcp.Name, "kubeconfig"))

			capiAdminKubeconfig.Data = map[string][]byte{
				"value": value,
			}
			capiAdminKubeconfig.Type = capiv1beta1.ClusterSecretType

			return r.setKubeconfigOwner(&kcp, capiAdminKubeconfig)
		})

		return scopeErr //nolint:wrapcheck
	})
	if err != nil {
		return errors.Wrap(err, "cannot create or update admin Kubeconfig secret")
	}

	return nil
}
