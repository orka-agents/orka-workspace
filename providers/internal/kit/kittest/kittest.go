// Copyright (c) 2026. MIT License - see LICENSE file for details.

// Package kittest is the contract every provider built on kit must pass.
package kittest

import (
	"context"
	"errors"
	"reflect"
	"testing"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Fixture is one provider over an isolated store holding an admitted request.
type Fixture[R any, P kit.RecordPointer[R]] struct {
	Client     client.Client
	Request    sdk.WorkloadRequest
	Reconciler func(client.Client) reconcile.Reconciler
	Lifecycle  func(client.Client) sdk.Lifecycle
	Journals   func(client.Client) kit.Journal[R, P]
	// Tick advances the backend's own controllers.
	Tick func()
	// WaitReady reconciles as far toward readiness as the backend allows.
	WaitReady func(*testing.T)
	// Corrupt makes a terminal record one the provider must reject.
	Corrupt func(P)
	// AssertNoEffects fails when the backend holds anything but operator
	// infrastructure.
	AssertNoEffects func(*testing.T)

	coreConditions []metav1.Condition
	credential     *corev1.Secret
}

// New builds a fresh fixture.
type New[R any, P kit.RecordPointer[R]] func(*testing.T) *Fixture[R, P]

// Reconciled reports whether a fixture's workspace serves its data plane.
func (f *Fixture[R, P]) Reconciled(t *testing.T) bool {
	t.Helper()
	f.Reconcile(t)
	return sdk.ConditionIsTrue(f.Workspace(t).Status.Conditions, string(api.ConditionWorkspaceDataPlaneReady))
}

func (f *Fixture[R, P]) observe(t *testing.T) sdk.AllocationObservation {
	t.Helper()
	observed, err := f.Lifecycle(f.Client).Observe(t.Context(), f.Request.Key)
	if err != nil {
		t.Fatal(err)
	}
	return observed
}

// Contract runs everything the shared framework promises on behalf of a
// provider, against that provider's own journal and backend.
func Contract[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	prepared := func(t *testing.T) *Fixture[R, P] {
		t.Helper()
		f := newFixture(t)
		f.Prepare(t)
		return f
	}
	for name, test := range map[string]func(*testing.T, New[R, P]){
		"DisabledProviderLostJournalPreservesUncertaintyAndFence":             disabledProviderLostJournalPreservesUncertaintyAndFence[R, P],
		"DisabledProviderNeverAllocatesAndUsesHeartbeat":                      disabledProviderNeverAllocatesAndUsesHeartbeat[R, P],
		"DisabledProviderWithdrawsSignalsWithoutProgressingAllocation":        disabledProviderWithdrawsSignalsWithoutProgressingAllocation[R, P],
		"JournalProtectionKeepsRecoveryFenceThroughCoreFinalization":          journalProtectionKeepsRecoveryFenceThroughCoreFinalization[R, P],
		"JournalReleaseKeepsTombstoneWhileWorkspaceIsRetained":                journalReleaseKeepsTombstoneWhileWorkspaceIsRetained[R, P],
		"JournalProtectionLegacyObserveIsReadOnlyBeforeBackfill":              journalProtectionLegacyObserveIsReadOnlyBeforeBackfill[R, P],
		"JournalProtectionOrdersHistoricalReleaseAndRetainsIncompleteOrphans": journalProtectionOrdersHistoricalReleaseAndRetainsIncompleteOrphans[R, P],
		"JournalProtectionRetainsCorruptTerminalRecoveryRecord":               journalProtectionRetainsCorruptTerminalRecoveryRecord[R, P],
		"ProviderConditionErrorsWithdrawMilestonesWithoutClaimingAbsence":     providerConditionErrorsWithdrawMilestonesWithoutClaimingAbsence[R, P],
		"ProviderConditionFinalizedRejectsInvalidCleanupDisposition":          providerConditionFinalizedRejectsInvalidCleanupDisposition[R, P],
		"ProviderConditionMilestonesAcrossAllocationAndCleanup":               providerConditionMilestonesAcrossAllocationAndCleanup[R, P],
		"ProviderConditionsForNeverAllocatedDeletion":                         providerConditionsForNeverAllocatedDeletion[R, P],
		"QuarantineStopAuthorizationStopsExactInstance":                       quarantineStopAuthorizationStopsExactInstance[R, P],
		"ReconcileAttachmentRevocationSurvivesInvalidWorkload":                reconcileAttachmentRevocationSurvivesInvalidWorkload[R, P],
		"ReconcileDoesNotAcknowledgeMismatchedAttachmentEpoch":                reconcileDoesNotAcknowledgeMismatchedAttachmentEpoch[R, P],
		"ReconcileInvalidWorkloadPreservesExactOwnedCleanup":                  reconcileInvalidWorkloadPreservesExactOwnedCleanup[R, P],
		"ReconcileRejectsAnotherWorkspaceWorkload":                            reconcileRejectsAnotherWorkspaceWorkload[R, P],
	} {
		t.Run(name, func(t *testing.T) { test(t, prepared) })
	}
}

type conditionUnavailableClient struct {
	client.Client
	journal client.ObjectKey
}

func (c *conditionUnavailableClient) Get(ctx context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	if _, ok := object.(*corev1.ConfigMap); ok && key == c.journal {
		return errors.New("allocation observation unavailable")
	}
	return c.Client.Get(ctx, key, object, options...)
}

// Prepare adds core-owned conditions, finalizer and credential the provider
// must never touch.
func (f *Fixture[R, P]) Prepare(t *testing.T) {
	t.Helper()
	workspace := f.Workspace(t)
	workspace.Finalizers = []string{"workspace.orka.ai/finalizer"}
	workspace.Status.Conditions = append(workspace.Status.Conditions,
		metav1.Condition{Type: string(api.ConditionWorkspaceQuarantined), Status: metav1.ConditionFalse, Reason: "CoreDecision", ObservedGeneration: workspace.Generation, LastTransitionTime: metav1.Now()},
		metav1.Condition{Type: "CoreHealth", Status: metav1.ConditionTrue, Reason: "CoreOnly", ObservedGeneration: workspace.Generation, LastTransitionTime: metav1.Now()},
	)
	status := workspace.Status.DeepCopy()
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	workspace.Status = *status
	if err := f.Client.Status().Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	workspace = f.Workspace(t)
	f.coreConditions = append([]metav1.Condition(nil), workspace.Status.Conditions...)
	f.credential = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: workspace.Namespace, Name: "core-credential", UID: "core-credential-uid"}, Data: map[string][]byte{"token": []byte("fixture-only")}}
	if err := f.Client.Create(t.Context(), f.credential); err != nil {
		t.Fatal(err)
	}
	f.credential = f.credential.DeepCopy()
}

// Workspace reads the fixture's workspace.
func (f *Fixture[R, P]) Workspace(t *testing.T) *api.ExecutionWorkspace {
	t.Helper()
	workspace := &api.ExecutionWorkspace{}
	if err := f.Client.Get(t.Context(), kit.WorkspaceKey(f.Request.Key), workspace); err != nil {
		t.Fatal(err)
	}
	return workspace
}

// Reconcile runs one successful pass, then the backend.
func (f *Fixture[R, P]) Reconcile(t *testing.T) {
	t.Helper()
	if _, err := f.Pass(t); err != nil {
		t.Fatal(err)
	}
	f.Tick()
}

// Pass runs one reconcile pass.
func (f *Fixture[R, P]) Pass(t *testing.T) (reconcile.Result, error) {
	t.Helper()
	return f.Reconciler(f.Client).Reconcile(t.Context(), reconcile.Request{NamespacedName: kit.WorkspaceKey(f.Request.Key)})
}

// AssertConditions checks current provider milestones and that nothing core
// owns has changed.
func (f *Fixture[R, P]) AssertConditions(t *testing.T, provisioned, finalized metav1.ConditionStatus) *api.ExecutionWorkspace {
	t.Helper()
	workspace := f.Workspace(t)
	for _, wanted := range []struct {
		typ    api.ExecutionWorkspaceConditionType
		status metav1.ConditionStatus
	}{
		{api.ConditionWorkspaceProvisioned, provisioned}, {api.ConditionWorkspaceFinalized, finalized},
	} {
		condition := sdk.FindCondition(workspace.Status.Conditions, string(wanted.typ))
		if condition == nil || condition.Status != wanted.status || condition.ObservedGeneration != workspace.Generation || condition.LastTransitionTime.IsZero() {
			t.Fatalf("%s waiter cannot observe current milestone: %+v, want %s at generation %d", wanted.typ, condition, wanted.status, workspace.Generation)
		}
	}
	for _, wanted := range f.coreConditions {
		actual := sdk.FindCondition(workspace.Status.Conditions, wanted.Type)
		if actual == nil || !reflect.DeepEqual(*actual, wanted) {
			t.Fatalf("provider changed Core condition %q", wanted.Type)
		}
	}
	if !reflect.DeepEqual(workspace.Finalizers, []string{"workspace.orka.ai/finalizer"}) {
		t.Fatal("provider removed Core's finalizer")
	}
	secret := &corev1.Secret{}
	if err := f.Client.Get(t.Context(), client.ObjectKeyFromObject(f.credential), secret); err != nil || !reflect.DeepEqual(secret, f.credential) {
		t.Fatal("provider altered Core-owned credentials")
	}
	return workspace
}
