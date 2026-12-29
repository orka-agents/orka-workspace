// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kittest

import (
	"strings"
	"testing"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func providerConditionMilestonesAcrossAllocationAndCleanup[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	f.Reconcile(t)
	workspace := f.AssertConditions(t, metav1.ConditionTrue, metav1.ConditionFalse)
	if workspace.Status.Allocation == nil || !workspace.Status.Allocation.Identity.Valid() {
		t.Fatal("Provisioned lacks a durable exact allocation")
	}
	identity := workspace.Status.Allocation.Identity
	f.WaitReady(t)
	workspace = f.Workspace(t)
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	workspace.Generation++
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	f.Reconcile(t)
	workspace = f.AssertConditions(t, metav1.ConditionTrue, metav1.ConditionFalse)
	if sdk.ConditionIsTrue(workspace.Status.Conditions, string(api.ConditionWorkspaceDataPlaneReady)) {
		t.Fatal("retirement intent retained data-plane readiness")
	}
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredReady
	workspace.Spec.Retirement = &api.WorkloadRetirement{Sequence: f.Request.Sequence, Identity: identity, Action: api.WorkloadRetirementStop}
	workspace.Generation++
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	stopped := false
	for range 20 {
		f.Reconcile(t)
		workspace = f.AssertConditions(t, metav1.ConditionTrue, metav1.ConditionFalse)
		if workspace.Status.Allocation.State == sdk.AllocationStopped {
			stopped = true
			break
		}
	}
	if !stopped {
		t.Fatal("exact Stop never reached its durable milestone")
	}
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	workspace.Spec.Retirement.Action = api.WorkloadRetirementDelete
	workspace.Generation++
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	for range 25 {
		f.Reconcile(t)
		workspace = f.Workspace(t)
		if sdk.ConditionIsTrue(workspace.Status.Conditions, string(api.ConditionWorkspaceFinalized)) {
			break
		}
	}
	workspace = f.AssertConditions(t, metav1.ConditionFalse, metav1.ConditionTrue)
	if workspace.Status.State != api.ExecutionWorkspaceStateDeleted || sdk.ValidateDeletedDisposition(workspace.Status.Disposition, workspace.Spec.Lifecycle.DeletionPolicy) != nil {
		t.Fatal("Finalized lacks complete provider cleanup evidence")
	}
	if workspace.Status.Disposition.AccessCredentials != api.DispositionNotApplicable || workspace.Status.Disposition.EphemeralSecrets != api.DispositionNotApplicable {
		t.Fatal("Finalized claimed Core credential cleanup")
	}
	if sdk.ValidateInteractiveDeletedDisposition(workspace.Status.Disposition, workspace.Spec.Lifecycle.DeletionPolicy) == nil {
		t.Fatal("provider cleanup improperly certifies interactive credential revocation")
	}
}

func providerConditionsForNeverAllocatedDeletion[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	workspace := f.Workspace(t)
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	workspace.Generation++
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	f.Reconcile(t)
	workspace = f.AssertConditions(t, metav1.ConditionFalse, metav1.ConditionTrue)
	if workspace.Status.Allocation != nil || workspace.Status.State != api.ExecutionWorkspaceStateDeleted {
		t.Fatal("never-allocated deletion synthesized an allocation")
	}
	if sdk.ValidateDeletedDisposition(workspace.Status.Disposition, workspace.Spec.Lifecycle.DeletionPolicy) != nil {
		t.Fatal("never-allocated Finalized lacks cleanup evidence")
	}
}

func providerConditionFinalizedRejectsInvalidCleanupDisposition[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	f.Reconcile(t)
	workspace := f.Workspace(t)
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	workspace.Spec.Retirement = &api.WorkloadRetirement{Sequence: f.Request.Sequence, Identity: workspace.Status.Allocation.Identity, Action: api.WorkloadRetirementDelete}
	workspace.Generation++
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	for range 25 {
		f.Reconcile(t)
		if sdk.ConditionIsTrue(f.Workspace(t).Status.Conditions, string(api.ConditionWorkspaceFinalized)) {
			break
		}
	}
	f.AssertConditions(t, metav1.ConditionFalse, metav1.ConditionTrue)
	cm, record, err := f.Journals(f.Client).Read(t.Context(), f.Request.Key)
	if err != nil {
		t.Fatal(err)
	}
	record.Common().Observation.Disposition.Compute = api.DispositionActive
	if err := f.Journals(f.Client).Save(t.Context(), cm, record); err != nil {
		t.Fatal(err)
	}
	// A terminal state label alone cannot establish cleanup or compute absence.
	_, _ = f.Reconciler(f.Client).Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(workspace)})
	f.AssertConditions(t, metav1.ConditionUnknown, metav1.ConditionFalse)
}

func providerConditionErrorsWithdrawMilestonesWithoutClaimingAbsence[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	for _, deleting := range []bool{false, true} {
		t.Run(map[bool]string{false: "allocation observation", true: "cleanup observation"}[deleting], func(t *testing.T) {
			f := newFixture(t)
			f.Reconcile(t)
			workspace := f.AssertConditions(t, metav1.ConditionTrue, metav1.ConditionFalse)
			identity := workspace.Status.Allocation.Identity
			if deleting {
				workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
				workspace.Spec.Retirement = &api.WorkloadRetirement{Sequence: f.Request.Sequence, Identity: identity, Action: api.WorkloadRetirementDelete}
				workspace.Generation++
				if err := f.Client.Update(t.Context(), workspace); err != nil {
					t.Fatal(err)
				}
			}
			wrapped := &conditionUnavailableClient{Client: f.Client, journal: f.Journals(f.Client).Key(f.Request.Key)}
			if result, err := f.Reconciler(wrapped).Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(workspace)}); err == nil || !result.IsZero() {
				t.Fatalf("backend outage was hidden or scheduled outside the error backoff: %+v, %v", result, err)
			}
			workspace = f.AssertConditions(t, metav1.ConditionUnknown, metav1.ConditionFalse)
			if workspace.Status.Allocation == nil || workspace.Status.Allocation.Identity != identity || workspace.Status.Allocation.State != sdk.AllocationPending || workspace.Status.Allocation.Startup != nil {
				t.Fatal("observation failure lost the fence or asserted startup/termination")
			}
			provisioned := sdk.FindCondition(workspace.Status.Conditions, string(api.ConditionWorkspaceProvisioned))
			if provisioned.Reason != kit.ReasonOperationFailed || !strings.HasSuffix(provisioned.Message, ": allocation observation unavailable") {
				t.Fatalf("backend outage cause is not visible in status: %+v", provisioned)
			}
			if sdk.ConditionIsTrue(workspace.Status.Conditions, string(api.ConditionWorkspaceDataPlaneReady)) {
				t.Fatal("backend outage retained data-plane readiness")
			}
		})
	}
}
