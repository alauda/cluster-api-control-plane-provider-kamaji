# TCP tenant namespace implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the [approved lifecycle](../specs/2026-12-17-tcp-tenant-namespace-design.md) without changing KCP spec.

**Architecture:** Admission compares effective targets before updates. The reconciler validates the source, persists a finalizer before provisioning, and uses uncached reads during cleanup.

**Tech Stack:** Go, controller-runtime, Kubernetes admissionregistration/v1, Kustomize, envtest.

---

### 1. Admission and binding

- [x] Add `controllers/tcp_admission_test.go`: run `go test ./controllers -run TestTCPAdmission -count=1` with envtest assets; demonstrate the missing policy. Test real CREATE/UPDATE, including removal of all annotations and coexistence with ECR.
- [x] Add policy and binding under `config/admission/`, wire into `config/default/kustomization.yaml`. Use `oldObject == null || variables.targetNS == variables.oldTargetNS`, forbid ECR with an explicit target, and restrict cross-namespace placements to cpaas-system → <KCP and Cluster name>. Verify Deny and allowed updates, and render with `kubectl kustomize config/default`.

### 2. Local TCP lifecycle

- [x] Add `controllers/tcp_namespace_test.go`. Run `go test ./controllers -run TestTenantTCP -count=1` to reproduce the default namespace, missing finalizer and failed cleanup. Include conflicts, event mapping, credential replication, and default/remote regressions.
- [x] Add shared targeting and event helpers in `controllers/tcp_namespace.go`. Update `controllers/kamajicontrolplane_controller.go` and `controllers/kamajicontrolplane_controller_tcp.go`: persist the finalizer before creating, fail closed on mismatched metadata, use `handler.EnqueueRequestsFromMapFunc` alongside the existing ownership watch.
- [x] Handle deletion before parent lookup. Use `client.Preconditions{UID: &tcp.UID, ResourceVersion: &tcp.ResourceVersion}` and poll until a direct GET returns NotFound. Verify retained unrelated finalizers and restart behavior. Repeat the focused tests.

### 3. Packaging and verification

- [x] Add TCP delete permission to the RBAC marker, `config/rbac/role.yaml` and rendered `config/control-plane-components.yaml`. Verify one policy and one matching binding with no unrelated manifest drift.
- [x] Run `go test ./... -count=1`, `go vet ./...`, and `git diff --check`. Inspect the scoped diff and commit the tested changes locally. A deployed ACP cluster is not part of the local test environment.
