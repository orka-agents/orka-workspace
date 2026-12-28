package substrate

import (
	"testing"

	"github.com/orka-agents/orka-workspace/providers/internal/kit/kittest"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestProviderContract(t *testing.T) {
	kittest.Contract(t, func(t *testing.T) *kittest.Fixture[journalRecord, *journalRecord] {
		t.Helper()
		c, native, request := fixture(t, false)
		f := &kittest.Fixture[journalRecord, *journalRecord]{
			Client: c, Request: request, Tick: func() {},
			Reconciler: func(c client.Client) reconcile.Reconciler {
				return &ExecutionWorkspaceReconciler{Client: c, Control: native, Config: Config{RouterEndpoint: fixtureRouter}, challengeClient: native}
			},
			Lifecycle: func(c client.Client) sdk.Lifecycle { return driver(c, native) },
			Journals:  journals,
			Corrupt:   func(record *journalRecord) { record.TemplateSpec = nil },
			AssertNoEffects: func(t *testing.T) {
				t.Helper()
				if len(native.actors) != 0 || len(native.workers) != 0 || len(native.templates) != 1 {
					t.Fatal("created native resources")
				}
			},
		}
		f.WaitReady = func(t *testing.T) {
			t.Helper()
			for range 12 {
				if f.Reconciled(t) {
					return
				}
			}
			t.Fatal("native Actor did not publish data-plane readiness")
		}
		return f
	})
}
