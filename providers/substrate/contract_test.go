package substrate

import (
	"testing"

	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	"github.com/orka-agents/orka-workspace/providers/internal/kit/kittest"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	"google.golang.org/protobuf/proto"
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

// Retained data outlives the release that captured it. Its records must stay
// readable, and the template it was captured under must still compile to the
// same Actor, or a cold resume would refuse it.
func TestReadsPersistedRecords(t *testing.T) {
	catalogs, exports := 0, 0
	for _, file := range []string{"testdata/persisted-resumed.json", "testdata/persisted-exported.json"} {
		for _, cm := range kittest.Persisted(t, journals(nil), file, "workerRetiring") {
			switch {
			case cm.Data[catalogDataKey] != "":
				if _, err := decodeCatalog(&cm); err != nil {
					t.Fatalf("catalog %s: %v", cm.Name, err)
				}
				catalogs++
			case cm.Data[exportDataKey] != "":
				if _, err := exportRecord(&cm); err != nil {
					t.Fatalf("export %s: %v", cm.Name, err)
				}
				exports++
			case cm.Data[kit.JournalDataKey] != "":
				record, _, err := format.Decode(&cm, nil)
				if err != nil {
					t.Fatal(err)
				}
				container, err := compileContainer(record)
				if err != nil {
					t.Fatal(err)
				}
				if stored := record.TemplateSpec.GetContainers(); len(stored) != 1 || !proto.Equal(stored[0], container) {
					t.Fatalf("compiled container changed:\n%v\n%v", stored, container)
				}
				if hash, err := templateDigest(record.TemplateSpec); err != nil || hash != record.Template.Digest {
					t.Fatalf("template digest changed: %s, %v", hash, err)
				}
			}
		}
	}
	if catalogs == 0 || exports == 0 {
		t.Fatalf("checked %d catalogs and %d exports", catalogs, exports)
	}
}
