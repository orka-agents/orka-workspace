// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kittest

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Workspace reads one exact workspace.
func Workspace(t *testing.T, c client.Client, key sdk.AllocationKey) *api.ExecutionWorkspace {
	t.Helper()
	current := &api.ExecutionWorkspace{}
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: key.Namespace, Name: key.Name}, current); err != nil {
		t.Fatal(err)
	}
	return current
}

// The referenced workspace has valid admission of its own; validating only
// inside EnsureAllocation would therefore launch it for the wrong reconciler.
func reconcileRejectsAnotherWorkspaceWorkload[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	c, request := f.Client, f.Request
	otherBefore := Workspace(t, c, request.Key)
	current := otherBefore.DeepCopy()
	current.Name = "wrong-request-owner"
	current.UID = "wrong-request-owner-uid"
	current.ResourceVersion = ""
	current.Annotations = nil
	current.Spec.Workload = &request
	current.Spec.Attachment = &api.ExecutionWorkspaceAttachment{Epoch: 5}
	current.Spec.AttachmentEpoch = 5
	status := current.Status.DeepCopy()
	status.AttachedEpoch = 5
	if err := c.Create(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	current.Status = *status
	if err := c.Status().Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	r := f.Reconciler(c)
	if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(current)}); !errors.Is(err, sdk.ErrStaleIdentity) {
		t.Fatalf("foreign request accepted: %v", err)
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(current), current); err != nil {
		t.Fatal(err)
	}
	if current.Status.Allocation != nil || current.Status.ExternalID != "" || current.Status.AttachedEpoch != 0 || current.Status.State == api.ExecutionWorkspaceStateAttached || sdk.ConditionIsTrue(current.Status.Conditions, string(api.ConditionWorkspaceDataPlaneReady)) {
		t.Fatal("foreign readiness or attachment was published")
	}
	// A stale foreign status claim must also be withdrawn, rather than being
	// copied through the normal preserve-last-fence error path.
	current.Status.Allocation = &sdk.AllocationObservation{Key: request.Key, State: sdk.AllocationReady}
	current.Status.ExternalID = "foreign-allocation"
	if err := c.Status().Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(current)}); !errors.Is(err, sdk.ErrStaleIdentity) {
		t.Fatalf("foreign status claim accepted: %v", err)
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(current), current); err != nil {
		t.Fatal(err)
	}
	if current.Status.Allocation != nil || current.Status.ExternalID != "" {
		t.Fatal("foreign allocation claim survived rejection")
	}
	if !reflect.DeepEqual(otherBefore, Workspace(t, c, request.Key)) {
		t.Fatal("referenced workspace was mutated")
	}
	var journals corev1.ConfigMapList
	if err := c.List(t.Context(), &journals); err != nil {
		t.Fatal(err)
	}
	if len(journals.Items) != 0 {
		t.Fatal("foreign request wrote an allocation journal")
	}
	f.AssertNoEffects(t)
}

func reconcileInvalidWorkloadPreservesExactOwnedCleanup[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	c, request := f.Client, f.Request
	f.WaitReady(t)
	allocated := f.observe(t)
	current := Workspace(t, c, request.Key)
	other := current.DeepCopy()
	other.Name = "foreign-request"
	other.UID = "foreign-request-uid"
	other.ResourceVersion = ""
	other.Annotations = nil
	other.Status = api.ExecutionWorkspaceStatus{}
	foreign := request
	foreign.Key.Name = other.Name
	foreign.Key.WorkspaceUID = other.UID
	foreign.Revision, _ = sdk.WorkloadRevision(foreign)
	other.Spec.Workload = &foreign
	if err := c.Create(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	otherBefore := Workspace(t, c, foreign.Key)
	current.Spec.Workload = &foreign
	current.Spec.Attachment = nil
	current.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	current.Spec.Retirement = &api.WorkloadRetirement{Sequence: request.Sequence, Identity: allocated.Identity, Action: api.WorkloadRetirementDelete}
	current.Spec.Retirement.Identity.InstanceID = "unauthorized-instance"
	status := current.Status.DeepCopy()
	status.Allocation = &allocated
	status.AttachedEpoch = 9
	if err := c.Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	current.Status = *status
	if err := c.Status().Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	r := f.Reconciler(c)
	if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(current)}); err != nil {
		t.Fatal(err)
	}
	_, record, err := f.Journals(c).Read(t.Context(), request.Key)
	if err != nil || record.Common().Operation != "ensure" || record.Common().Observation.State != sdk.AllocationReady {
		t.Fatalf("invalid retirement authorized cleanup: %v", err)
	}
	current = Workspace(t, c, request.Key)
	if current.Status.AttachedEpoch != 0 || current.Status.Allocation == nil || current.Status.Allocation.Key != request.Key || current.Status.Allocation.Startup != nil || sdk.ConditionIsTrue(current.Status.Conditions, string(api.ConditionWorkspaceDataPlaneReady)) {
		t.Fatal("invalid intent retained attachment or startup readiness")
	}
	current.Spec.Retirement.Identity = allocated.Identity
	if err := c.Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	for range 12 {
		if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(current)}); err != nil {
			t.Fatal(err)
		}
		f.Tick()
		current = Workspace(t, c, request.Key)
		if current.Status.State == api.ExecutionWorkspaceStateDeleted {
			break
		}
	}
	if current.Status.State != api.ExecutionWorkspaceStateDeleted || current.Status.AttachedEpoch != 0 || current.Status.Allocation == nil || current.Status.Allocation.Key != request.Key || current.Status.Allocation.State != sdk.AllocationDeleted || current.Status.Allocation.Startup != nil {
		t.Fatalf("invalid launch intent stranded owned cleanup: %#v", current.Status.Allocation)
	}
	if !reflect.DeepEqual(otherBefore, Workspace(t, c, foreign.Key)) {
		t.Fatal("cleanup mutated the foreign workspace")
	}
	if _, _, err := f.Journals(c).Read(t.Context(), foreign.Key); !errors.Is(err, sdk.ErrNotFound) {
		t.Fatalf("cleanup touched foreign journal: %v", err)
	}
}

func reconcileDoesNotAcknowledgeMismatchedAttachmentEpoch[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	c, request := f.Client, f.Request
	current := Workspace(t, c, request.Key)
	current.Spec.Workload = nil
	current.Spec.Attachment = &api.ExecutionWorkspaceAttachment{Epoch: 5}
	current.Spec.AttachmentEpoch = 6
	if err := c.Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	r := f.Reconciler(c)
	if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(current)}); err != nil {
		t.Fatal(err)
	}
	current = Workspace(t, c, request.Key)
	if current.Status.AttachedEpoch != 0 || current.Status.State == api.ExecutionWorkspaceStateAttached || sdk.ConditionIsTrue(current.Status.Conditions, string(api.ConditionWorkspaceAttached)) {
		t.Fatal("mismatched epoch was acknowledged")
	}
	current.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	if err := c.Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(current)}); err != nil {
		t.Fatal(err)
	}
	current = Workspace(t, c, request.Key)
	if current.Status.State != api.ExecutionWorkspaceStateDeleted || current.Status.AttachedEpoch != 0 {
		t.Fatal("mismatched attachment prevented no-allocation deletion")
	}
}

// Revoking an attachment is maintenance for the whole pass, so an invalid
// launch intent falls back to the journal even after this pass acknowledged
// the revocation.
func reconcileAttachmentRevocationSurvivesInvalidWorkload[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	f.WaitReady(t)
	workspace := f.Workspace(t)
	workspace.Spec.Attachment = nil
	workspace.Spec.Workload.Revision = "sha256:" + strings.Repeat("0", 64)
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	workspace.Status.AttachedEpoch = 7
	if err := f.Client.Status().Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	f.Reconcile(t)
	workspace = f.Workspace(t)
	if workspace.Status.AttachedEpoch != 0 || !sdk.ConditionIsTrue(workspace.Status.Conditions, string(api.ConditionWorkspaceProvisioned)) {
		t.Fatalf("revocation lost the journaled instance: %#v", workspace.Status)
	}
}
