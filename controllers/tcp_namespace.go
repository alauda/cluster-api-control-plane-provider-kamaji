// Copyright 2023 Clastix Labs
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"fmt"
	"strings"
	"time"

	kamaji "github.com/clastix/kamaji/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/clastix/cluster-api-control-plane-provider-kamaji/api/v1alpha1"
)

const (
	platformNamespace      = "cpaas-system"
	tcpNamespaceAnnotation = "cpaas.io/tcp-namespace"
	sourceNamespace        = "cpaas.io/source-kcp-namespace"
	sourceName             = "cpaas.io/source-kcp-name"
	sourceUID              = "cpaas.io/source-kcp-uid"
	tcpCleanupFinalizer    = "cpaas.io/tcp-cleanup"
	tcpRetryInterval       = 5 * time.Second
	tcpPollInterval        = 30 * time.Second
)

// localTCPNamespace validates the same placement constraints as admission.
// An existing cleanup finalizer must never be redirected to a local or remote TCP.
func localTCPNamespace(kcp *v1alpha1.KamajiControlPlane) (string, error) {
	target, explicit := kcp.Annotations[tcpNamespaceAnnotation]
	if explicit && kcp.Spec.Deployment.ExternalClusterReference != nil {
		return "", fmt.Errorf("%s cannot be combined with externalClusterReference", tcpNamespaceAnnotation)
	}

	if !explicit || target == kcp.Namespace {
		if controllerutil.ContainsFinalizer(kcp, tcpCleanupFinalizer) {
			return "", fmt.Errorf("missing tenant namespace for %s/%s with TCP cleanup finalizer", kcp.Namespace, kcp.Name)
		}

		return kcp.Namespace, nil
	}

	if kcp.Namespace != platformNamespace || target != kcp.Name || len(validation.IsDNS1123Label(target)) != 0 ||
		isReservedTenantNamespace(target) {
		return "", fmt.Errorf("invalid TCP target %q for %s/%s", target, kcp.Namespace, kcp.Name)
	}

	return target, nil
}

func isReservedTenantNamespace(namespace string) bool {
	return namespace == metav1.NamespaceDefault || strings.HasPrefix(namespace, "kube-")
}

// Even partial source metadata can indicate a tenant TCP whose ownership
// has been damaged. Do not adopt it into the local garbage collection tree.
func hasTCPSource(tcp *kamaji.TenantControlPlane) bool {
	for _, key := range []string{sourceNamespace, sourceName, sourceUID} {
		if _, present := tcp.Annotations[key]; present {
			return true
		}
	}

	return false
}

func checkTenantTCP(kcp *v1alpha1.KamajiControlPlane, tcp *kamaji.TenantControlPlane, target string) error {
	if tcp.Namespace != target || tcp.Name != kcp.Name || target == kcp.Namespace ||
		tcp.Annotations[sourceNamespace] != kcp.Namespace || tcp.Annotations[sourceName] != kcp.Name ||
		kcp.UID == "" || tcp.Annotations[sourceUID] != string(kcp.UID) || metav1.GetControllerOf(tcp) != nil {
		return fmt.Errorf("TCP ownership conflict: %s/%s does not belong to KCP %s/%s (UID %s)", tcp.Namespace, tcp.Name, kcp.Namespace, kcp.Name, kcp.UID)
	}

	return nil
}

// Recheck the source before a create: a stale cache must not recreate a TCP
// after its KCP has been deleted or replaced.
func (r *KamajiControlPlaneReconciler) validateTCPSource(ctx context.Context, kcp *v1alpha1.KamajiControlPlane, target string) error {
	current := &v1alpha1.KamajiControlPlane{}
	key := client.ObjectKeyFromObject(kcp)

	err := r.apiReader.Get(ctx, key, current)
	if err != nil {
		return fmt.Errorf("read TCP source %s: %w", key, err)
	}

	namespace, err := localTCPNamespace(current)
	if err != nil {
		return err
	}

	if current.UID != kcp.UID || current.DeletionTimestamp != nil || namespace != target || !controllerutil.ContainsFinalizer(current, tcpCleanupFinalizer) {
		return fmt.Errorf("KCP %s no longer protects tenant TCP %s/%s", key, target, kcp.Name)
	}

	// Older providers forwarded the annotation but still created a local TCP.
	// Never start a second control plane for the same KCP during an upgrade.
	previous := &kamaji.TenantControlPlane{}

	err = r.apiReader.Get(ctx, key, previous)
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("check previous TCP placement %s: %w", key, err)
	}

	if err == nil && metav1.IsControlledBy(previous, current) {
		return fmt.Errorf("KCP %s still controls TCP %s; automatic migration to %s is unsupported", key, key, target)
	}

	return nil
}

// A no-op CreateOrUpdate can return a cached TCP without a resourceVersion
// check. Do not publish credentials or readiness for a different snapshot.
func (r *KamajiControlPlaneReconciler) validateTenantSnapshot(ctx context.Context, kcp *v1alpha1.KamajiControlPlane, tcp *kamaji.TenantControlPlane) error {
	current := &kamaji.TenantControlPlane{}
	key := client.ObjectKeyFromObject(tcp)

	err := r.apiReader.Get(ctx, key, current)
	if err != nil {
		return fmt.Errorf("read tenant TCP %s: %w", key, err)
	}

	err = checkTenantTCP(kcp, current, kcp.Annotations[tcpNamespaceAnnotation])
	if err != nil {
		return err
	}

	if current.UID == "" || tcp.UID != current.UID {
		return fmt.Errorf("TCP ownership conflict: %s was replaced", key)
	}

	if current.DeletionTimestamp != nil {
		return errTenantTCPTerminating
	}

	if current.ResourceVersion != tcp.ResourceVersion {
		return fmt.Errorf("TCP %s changed during reconciliation: %w", key, ErrEnqueueBack)
	}

	return nil
}

func needsTCPCleanup(obj client.Object) bool {
	_, ok := obj.(*v1alpha1.KamajiControlPlane)

	return ok && obj.GetDeletionTimestamp() != nil && controllerutil.ContainsFinalizer(obj, tcpCleanupFinalizer)
}

// tenantTCPRequests handles local TCPs that cannot use a cross-namespace owner reference.
func (r *KamajiControlPlaneReconciler) tenantTCPRequests(ctx context.Context, obj client.Object) []ctrl.Request {
	tcp, ok := obj.(*kamaji.TenantControlPlane)
	if !ok {
		return nil
	}

	key := client.ObjectKey{Namespace: tcp.Annotations[sourceNamespace], Name: tcp.Annotations[sourceName]}
	if key.Namespace != platformNamespace || key.Name != tcp.Name || tcp.Annotations[sourceUID] == "" {
		return nil
	}

	kcp := &v1alpha1.KamajiControlPlane{}

	err := r.client.Get(ctx, key, kcp)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			ctrl.LoggerFrom(ctx).Error(err, "cannot map tenant TCP to KCP", "kcp", key)
		}

		return nil
	}

	target, err := localTCPNamespace(kcp)
	if err != nil || checkTenantTCP(kcp, tcp, target) != nil {
		return nil
	}

	return []ctrl.Request{{NamespacedName: key}}
}

func (r *KamajiControlPlaneReconciler) cleanupTenantTCP(ctx context.Context, kcp *v1alpha1.KamajiControlPlane) (ctrl.Result, error) {
	target, err := localTCPNamespace(kcp)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A cache miss is not proof that Kamaji has finished deleting the TCP.
	tcp := &kamaji.TenantControlPlane{}
	key := client.ObjectKey{Namespace: target, Name: kcp.Name}

	err = r.apiReader.Get(ctx, key, tcp)
	if apierrors.IsNotFound(err) {
		return ctrl.Result{}, r.releaseTCPFinalizer(ctx, kcp, target)
	}

	if err != nil {
		return ctrl.Result{}, fmt.Errorf("read tenant TCP %s: %w", key, err)
	}

	err = checkTenantTCP(kcp, tcp, target)
	if err != nil {
		return ctrl.Result{}, err
	}

	if tcp.DeletionTimestamp == nil {
		// Protect against both replacement and an in-place change of ownership.
		err = r.client.Delete(ctx, tcp, client.Preconditions{UID: &tcp.UID, ResourceVersion: &tcp.ResourceVersion})
		if err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("delete tenant TCP %s: %w", key, err)
		}
	}

	return ctrl.Result{RequeueAfter: tcpRetryInterval}, nil
}

func (r *KamajiControlPlaneReconciler) releaseTCPFinalizer(ctx context.Context, kcp *v1alpha1.KamajiControlPlane, target string) error {
	current := &v1alpha1.KamajiControlPlane{}
	key := client.ObjectKeyFromObject(kcp)

	err := r.apiReader.Get(ctx, key, current)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("read KCP %s for cleanup: %w", key, err)
	}

	if current.UID != kcp.UID || !needsTCPCleanup(current) {
		return nil
	}

	if current.Annotations[tcpNamespaceAnnotation] != target {
		return fmt.Errorf("TCP target changed during cleanup of KCP %s", key)
	}

	controllerutil.RemoveFinalizer(current, tcpCleanupFinalizer)

	err = r.client.Update(ctx, current)
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("release TCP finalizer for KCP %s: %w", key, err)
	}

	return nil
}
