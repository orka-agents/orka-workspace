package fake

import (
	"errors"
	"reflect"
	"testing"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit/kittest"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type contractFixture = kittest.Fixture[journalRecord, *journalRecord]

func TestProviderContract(t *testing.T) {
	kittest.Contract(t, func(t *testing.T) *contractFixture {
		t.Helper()
		c, request := runtimeFixture(t)
		return newContractFixture(t, c, request, api.ExecutionWorkspaceModeInteractive)
	})
}

func newContractFixture(t *testing.T, c client.Client, request sdk.WorkloadRequest, mode api.ExecutionWorkspaceMode) *contractFixture {
	t.Helper()
	workspace := workspaceFor(t, c, request.Key)
	workspace.Spec.Mode = mode
	workspace.Spec.Workload = &request
	workspace.Spec.Lifecycle.DeletionPolicy = deletionPolicy()
	if err := c.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	class := &api.ExecutionWorkspaceClass{ObjectMeta: metav1.ObjectMeta{Namespace: workspace.Namespace, Name: workspace.Spec.ClassBinding.Name, UID: workspace.Spec.ClassBinding.UID}}
	if err := c.Create(t.Context(), class); err != nil {
		t.Fatal(err)
	}
	f := &contractFixture{
		Client: c, Request: request, Tick: func() {},
		Reconciler: func(c client.Client) reconcile.Reconciler { return &FakeExecutionWorkspaceReconciler{Client: c} },
		Lifecycle:  func(c client.Client) sdk.Lifecycle { return New(c) },
		Journals:   journals,
		Corrupt:    func(record *journalRecord) { record.DeletionPolicy = nil },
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
		if !f.Reconciled(t) {
			t.Fatal("Pod did not publish data-plane readiness")
		}
	}
	return f
}

func statusOnlyFixture(t *testing.T) *contractFixture {
	t.Helper()
	c, request := fixture(t)
	f := newContractFixture(t, c, request, api.ExecutionWorkspaceModeService)
	f.Prepare(t)
	return f
}

func TestGenericFixtureConditionsDoNotClaimRuntimeOrCredentialEvidence(t *testing.T) {
	f := statusOnlyFixture(t)
	f.Reconcile(t)
	workspace := f.AssertConditions(t, metav1.ConditionTrue, metav1.ConditionFalse)
	if startup := workspace.Status.Allocation.Startup; startup == nil || startup.Pod != nil || startup.Process != nil || startup.Endpoint != "http://"+workspace.Status.Allocation.Identity.InstanceID+".invalid" {
		t.Fatal("status-only fixture did not preserve its synthetic endpoint without native evidence")
	}
	f.AssertNoEffects(t)
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	workspace.Spec.Retirement = &api.WorkloadRetirement{Sequence: f.Request.Sequence, Identity: workspace.Status.Allocation.Identity, Action: api.WorkloadRetirementDelete}
	workspace.Generation++
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	f.Reconcile(t)
	workspace = f.AssertConditions(t, metav1.ConditionFalse, metav1.ConditionTrue)
	if workspace.Status.Disposition.AccessCredentials != api.DispositionNotApplicable || workspace.Status.Disposition.EphemeralSecrets != api.DispositionNotApplicable {
		t.Fatal("generic Finalized claimed independently owned credential revocation")
	}
}

// A tombstone proves nothing about the allocation its workspace requires when
// the workspace's marker names another one.
func TestSettledJournalRequiresItsWorkspaceMarker(t *testing.T) {
	f := statusOnlyFixture(t)
	f.Reconcile(t)
	workspace := f.Workspace(t)
	identity := workspace.Status.Allocation.Identity
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	workspace.Spec.Retirement = &api.WorkloadRetirement{Sequence: f.Request.Sequence, Identity: identity, Action: api.WorkloadRetirementDelete}
	workspace.Generation++
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	f.Reconcile(t)
	workspace = f.AssertConditions(t, metav1.ConditionFalse, metav1.ConditionTrue)
	workspace.Annotations[FakeWorkspaceControllerName+"/journal-required"] = "fake-another"
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Pass(t); !errors.Is(err, sdk.ErrStaleIdentity) {
		t.Fatalf("cleanup accepted another allocation's journal: %v", err)
	}
	f.AssertConditions(t, metav1.ConditionUnknown, metav1.ConditionFalse)
	driver := New(f.Client)
	_, ensure := driver.EnsureAllocation(t.Context(), f.Request)
	_, stop := driver.StopInstance(t.Context(), f.Request.Key, identity)
	_, remove := driver.DeleteAllocation(t.Context(), f.Request.Key, identity, workspace.Spec.Lifecycle.DeletionPolicy)
	for operation, err := range map[string]error{"ensure": ensure, "stop": stop, "delete": remove} {
		if !errors.Is(err, sdk.ErrStaleIdentity) {
			t.Fatalf("%s replayed another allocation's tombstone: %v", operation, err)
		}
	}
}

func TestDisabledProviderGenericFixtureWithdrawsReadinessWithOptionalWorkload(t *testing.T) {
	for name, omitWorkload := range map[string]bool{"published-fixture": false, "nil-workload": true} {
		t.Run(name, func(t *testing.T) {
			f := statusOnlyFixture(t)
			f.Reconcile(t)
			workspace := f.AssertConditions(t, metav1.ConditionTrue, metav1.ConditionFalse)
			if workspace.Status.State != api.ExecutionWorkspaceStateReady || f.Request.Runtime != nil {
				t.Fatal("generic fixture did not establish its simulation-only Ready status")
			}
			identity := workspace.Status.Allocation.Identity
			before := f.Journal(t, format.Key(f.Request.Key)).DeepCopy()
			if omitWorkload {
				workspace.Spec.Workload = nil
				if err := f.Client.Update(t.Context(), workspace); err != nil {
					t.Fatal(err)
				}
			}
			f.Disable(t, "missing", true)
			result, err := f.Pass(t)
			if err != nil || result.RequeueAfter <= time.Second {
				t.Fatalf("Disabled generic fixture spun or failed: %+v %v", result, err)
			}
			workspace = f.AssertDisabled(t, metav1.ConditionTrue)
			if workspace.Status.Allocation.Identity != identity || !reflect.DeepEqual(before, f.Journal(t, format.Key(f.Request.Key))) {
				t.Fatal("Disabled generic fixture changed durable allocation identity or intent")
			}
		})
	}
}

func TestReadsPersistedRecords(t *testing.T) {
	kittest.Persisted(t, journals(nil), "testdata/persisted-deleted.json")
}
