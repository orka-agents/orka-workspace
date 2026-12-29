package sandbox

import (
	"testing"

	"github.com/orka-agents/orka-workspace/providers/internal/kit/kittest"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func newContractFixture(t *testing.T) *kittest.Fixture[journalRecord, *journalRecord] {
	t.Helper()
	c, request := fixture(t, false)
	f := &kittest.Fixture[journalRecord, *journalRecord]{
		Client: c, Request: request,
		Reconciler: func(c client.Client) reconcile.Reconciler { return &ExecutionWorkspaceReconciler{Client: c} },
		Lifecycle:  func(c client.Client) sdk.Lifecycle { return New(c) },
		Journals:   journals,
		Corrupt:    func(record *journalRecord) { record.MaxSuspended = new(int32(-1)) },
		Tick: func() {
			if err := nativeTick(t.Context(), c); err != nil {
				t.Fatal(err)
			}
		},
		AssertNoEffects: func(t *testing.T) {
			t.Helper()
			pods := &corev1.PodList{}
			if err := c.List(t.Context(), pods); err != nil || len(pods.Items) != 0 {
				t.Fatalf("created compute: %d Pods, %v", len(pods.Items), err)
			}
		},
	}
	f.WaitReady = func(t *testing.T) {
		t.Helper()
		for range 6 {
			if f.Reconciled(t) {
				return
			}
		}
		t.Fatal("materialized Pod did not publish data-plane readiness")
	}
	return f
}

func TestProviderContract(t *testing.T) { kittest.Contract(t, newContractFixture) }

func TestSettledJournalRequiresItsWorkspaceMarker(t *testing.T) {
	f := newContractFixture(t)
	f.Prepare(t)
	kittest.SettledJournalRequiresMarker(t, f)
}

func TestReadsPersistedRecords(t *testing.T) {
	kittest.Persisted(t, journals(nil), "testdata/persisted-resumed.json")
}
