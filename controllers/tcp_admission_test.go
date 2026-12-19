// Copyright 2023 Clastix Labs
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega" //nolint:revive
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const (
	admissionPlatform = "cpaas-system"
	admissionKey      = "cpaas.io/tcp-namespace"
)

func admissionTarget(namespace string) map[string]string {
	return map[string]string{admissionKey: namespace}
}

func admissionDenied(err error) bool {
	return apierrors.IsInvalid(err) && strings.Contains(err.Error(), admissionKey)
}

func TestTCPAdmission(t *testing.T) {
	const untrusted = "untrusted"

	check, ctx := NewWithT(t), t.Context()
	env := startAdmissionServer(t)
	api, err := client.New(env.Config, client.Options{})
	check.Expect(err).NotTo(HaveOccurred())
	installTCPAdmission(t, api, env.ControlPlane.KubectlPath)

	for _, namespace := range []string{admissionPlatform, untrusted} {
		check.Expect(api.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})).To(Succeed())
	}

	// Admission plugins discover new policies and bindings asynchronously.
	err = wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		err := api.Create(ctx, newAdmissionKCP(admissionPlatform, "probe", admissionTarget("unrelated"), false), client.DryRunAll)
		if admissionDenied(err) {
			return true, nil
		}

		if err != nil {
			return false, fmt.Errorf("probe TCP admission: %w", err)
		}

		return false, nil
	})
	if err != nil {
		t.Fatalf("expected admission to deny an unrelated tenant namespace: %v", err)
	}

	for _, test := range []struct {
		ns, name, target string
		remote           bool
	}{
		{admissionPlatform, "empty", "", false},
		{admissionPlatform, "other-tenant", "unrelated", false},
		{admissionPlatform, "prefixed", "hcp-prefixed", false},
		{admissionPlatform, "kube-system", "kube-system", false},
		{admissionPlatform, "default", "default", false},
		{untrusted, "test", "test", false},
		{admissionPlatform, "invalid.name", "invalid.name", false},
		{admissionPlatform, strings.Repeat("a", 64), strings.Repeat("a", 64), false},
		{admissionPlatform, "remote", "remote", true},
		{untrusted, "remote-self", untrusted, true},
	} {
		t.Run("deny-create-"+test.name, func(t *testing.T) {
			err := api.Create(ctx, newAdmissionKCP(test.ns, test.name, admissionTarget(test.target), test.remote))
			if !admissionDenied(err) {
				t.Fatalf("expected policy denial for %q: %v", test.target, err)
			}
		})
	}

	external := newAdmissionKCP(untrusted, "external", nil, true)
	check.Expect(api.Create(ctx, external)).To(Succeed())
	external.SetAnnotations(admissionTarget(untrusted))
	check.Expect(api.Update(ctx, external)).To(MatchError(ContainSubstring("externalClusterReference")))

	maxName := strings.Repeat("a", 63)
	check.Expect(api.Create(ctx, newAdmissionKCP(admissionPlatform, maxName, admissionTarget(maxName), false))).To(Succeed())

	testTCPAdmissionUpdates(t, api)
}

func testTCPAdmissionUpdates(t *testing.T, api client.Client) {
	t.Helper()

	const demoTarget = "demo"

	check, ctx := NewWithT(t), t.Context()
	denyTargetChange := func(obj *unstructured.Unstructured, annotations map[string]string) {
		t.Helper()

		changed := obj.DeepCopy()
		changed.SetAnnotations(annotations)

		err := api.Update(ctx, changed)
		if !admissionDenied(err) || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("expected immutable target rejection for %v: %v", annotations, err)
		}
	}

	local := newAdmissionKCP(admissionPlatform, "local", nil, false)
	check.Expect(api.Create(ctx, local)).To(Succeed())
	local.SetAnnotations(admissionTarget(admissionPlatform))
	check.Expect(api.Update(ctx, local)).To(Succeed())
	local.SetAnnotations(nil)
	check.Expect(api.Update(ctx, local)).To(Succeed())
	denyTargetChange(local, admissionTarget("local"))

	tenant := newAdmissionKCP(admissionPlatform, "demo", admissionTarget(demoTarget), false)
	check.Expect(api.Create(ctx, tenant)).To(Succeed())
	denyTargetChange(tenant, nil)
	denyTargetChange(tenant, admissionTarget("other"))
	check.Expect(unstructured.SetNestedField(tenant.Object, int64(3), "spec", "replicas")).To(Succeed())
	check.Expect(api.Update(ctx, tenant)).To(Succeed())
	tenant.SetAnnotations(map[string]string{admissionKey: demoTarget, "example.com/other": "updated"})
	tenant.SetFinalizers([]string{"example.com/cleanup"})
	check.Expect(api.Update(ctx, tenant)).To(Succeed())
	tenant.SetFinalizers(nil)
	check.Expect(api.Update(ctx, tenant)).To(Succeed())
}

func startAdmissionServer(t *testing.T) *envtest.Environment {
	t.Helper()

	check := NewWithT(t)
	env := &envtest.Environment{
		UseExistingCluster:    ptr.To(false),
		CRDDirectoryPaths:     []string{"../config/crd/bases"},
		ErrorIfCRDPathMissing: true,
	}

	_, err := env.Start()
	check.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(func() { check.Expect(env.Stop()).To(Succeed()) })

	return env
}

func newAdmissionKCP(namespace, name string, annotations map[string]string, remote bool) *unstructured.Unstructured {
	spec := map[string]any{"version": "v1.31.0"}
	if remote {
		spec["deployment"] = map[string]any{"externalClusterReference": map[string]any{
			"kubeconfigSecretName": "ref", "kubeconfigSecretKey": "config", "deploymentNamespace": "remote-system",
		}}
	}

	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "controlplane.cluster.x-k8s.io/v1alpha1",
		"kind":       "KamajiControlPlane",
		"metadata":   map[string]any{"namespace": namespace, "name": name},
		"spec":       spec,
	}}
	obj.SetAnnotations(annotations)

	return obj
}

func installTCPAdmission(t *testing.T, api client.Client, kubectl string) {
	t.Helper()
	// Use the envtest kubectl so name prefixes and binding references are tested together.
	rendered, err := exec.CommandContext(t.Context(), kubectl, "kustomize", "../config/default").Output()
	if err != nil {
		t.Fatal(err)
	}

	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(rendered), 4096)

	for {
		obj := &unstructured.Unstructured{}

		err := decoder.Decode(obj)
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			t.Fatal(err)
		}

		switch obj.GetKind() {
		case "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding":
			if obj.GetNamespace() != "" {
				t.Fatalf("rendered %s must be cluster-scoped", obj.GetKind())
			}

			err = api.Create(t.Context(), obj)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}
