package substrate

import (
	"context"
	"errors"
	"testing"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	"github.com/orka-agents/orka-workspace/providers/internal/kit/kittest"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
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
				pods := &corev1.PodList{}
				if err := c.List(t.Context(), pods); err != nil || len(pods.Items) != 0 {
					t.Fatalf("created compute: %d Pods, %v", len(pods.Items), err)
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

// workerless never assigns a worker.
type workerless struct{ *nativeFixture }

func (workerless) ListWorkers(context.Context, *pb.ListWorkersRequest, ...grpc.CallOption) (*pb.ListWorkersResponse, error) {
	return &pb.ListWorkersResponse{}, nil
}

func TestUnassignedWorkerIsProvisionedButNotReady(t *testing.T) {
	c, native, request := fixture(t, false)
	r := &ExecutionWorkspaceReconciler{Client: c, Control: workerless{native}, Config: Config{RouterEndpoint: fixtureRouter}, challengeClient: native}
	for range 12 {
		if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: kit.WorkspaceKey(request.Key)}); err != nil {
			t.Fatal(err)
		}
	}
	conditions := kittest.Workspace(t, c, request.Key).Status.Conditions
	if !sdk.ConditionIsTrue(conditions, string(api.ConditionWorkspaceProvisioned)) {
		t.Fatal("a durable allocation without a worker is not Provisioned")
	}
	if sdk.ConditionIsTrue(conditions, string(api.ConditionWorkspaceDataPlaneReady)) {
		t.Fatal("an unassigned worker claimed data-plane readiness")
	}
}

func TestObserveReportsAbsentAllocation(t *testing.T) {
	c, native, request := fixture(t, false)
	key := request.Key
	key.Name = "absent"
	if _, err := driver(c, native).Observe(t.Context(), key); !errors.Is(err, sdk.ErrNotFound) {
		t.Fatalf("absent workspace and journal: %v", err)
	}
}

func TestObserveRequiresExactAnchorReference(t *testing.T) {
	for _, field := range []string{"journalName", "journalNamespace", "journalUID"} {
		t.Run(field, func(t *testing.T) {
			c, native, request := fixture(t, false)
			ready(t, c, native, request)
			d := driver(c, native)
			cm, record, err := d.Read(t.Context(), request.Key)
			if err != nil {
				t.Fatal(err)
			}
			anchor, err := d.anchor(t.Context(), cm, record)
			if err != nil || anchor == nil {
				t.Fatalf("read anchor: %v", err)
			}
			anchor.Data[field] = "another"
			if err := c.Update(t.Context(), anchor); err != nil {
				t.Fatal(err)
			}
			if observed, err := d.Observe(t.Context(), request.Key); !errors.Is(err, sdk.ErrStaleIdentity) {
				t.Fatalf("changed anchor stayed %q: %v", observed.State, err)
			}
		})
	}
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
