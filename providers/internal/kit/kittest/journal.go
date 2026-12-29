// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kittest

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Journal reads one journal object.
func (f *Fixture[R, P]) Journal(t *testing.T, name client.ObjectKey) *corev1.ConfigMap {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := f.Client.Get(t.Context(), name, cm); err != nil {
		t.Fatal(err)
	}
	return cm
}

func (f *Fixture[R, P]) protect(t *testing.T, name client.ObjectKey) (reconcile.Result, error) {
	t.Helper()
	return f.Journals(f.Client).Reconcile(t.Context(), reconcile.Request{NamespacedName: name})
}

func journalProtectionKeepsRecoveryFenceThroughCoreFinalization[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	f.Reconcile(t)
	workspace := f.Workspace(t)
	identity := workspace.Status.Allocation.Identity
	name := f.Journals(f.Client).Key(f.Request.Key)
	cm := f.Journal(t, name)
	if !slices.Contains(cm.Finalizers, f.Journals(f.Client).Finalizer()) || len(cm.OwnerReferences) != 1 ||
		(cm.OwnerReferences[0].BlockOwnerDeletion != nil && *cm.OwnerReferences[0].BlockOwnerDeletion) {
		t.Fatal("allocation did not durably protect a nonblocking exact-owner journal")
	}
	cm.Finalizers = append(cm.Finalizers, "other.example/retain")
	if err := f.Client.Update(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	// Foreground GC and namespace cleanup can both DELETE the journal while
	// Core still holds the Workspace. The fake client models finalizer storage,
	// so explicitly issue the dependent DELETE that the real controllers issue.
	if err := f.Client.Delete(t.Context(), workspace, client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil {
		t.Fatal(err)
	}
	if err := f.Client.Delete(t.Context(), cm, client.Preconditions{UID: &cm.UID}); err != nil {
		t.Fatal(err)
	}
	before := f.Journal(t, name).DeepCopy()
	if before.DeletionTimestamp.IsZero() {
		t.Fatal("dependent deletion was not requested")
	}
	if result, err := f.protect(t, name); err != nil || result.RequeueAfter <= 0 {
		t.Fatalf("Core finalizer did not retain the journal: %+v %v", result, err)
	}
	if !reflect.DeepEqual(before, f.Journal(t, name)) {
		t.Fatal("waiting for Core finalization changed the recovery journal")
	}
	workspace = f.Workspace(t)
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	workspace.Spec.Retirement = &api.WorkloadRetirement{Sequence: f.Request.Sequence, Identity: identity, Action: api.WorkloadRetirementDelete}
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
	workspace = f.AssertConditions(t, metav1.ConditionFalse, metav1.ConditionTrue)
	// Terminal tombstones must remain usable for delayed exact lifecycle retries.
	driver := f.Lifecycle(f.Client)
	if observation, err := driver.StopInstance(t.Context(), f.Request.Key, identity); err != nil || observation.State != sdk.AllocationDeleted {
		t.Fatalf("late Stop lost its terminal tombstone: %+v %v", observation, err)
	}
	if observation, err := driver.DeleteAllocation(t.Context(), f.Request.Key, identity, workspace.Spec.Lifecycle.DeletionPolicy); err != nil || observation.State != sdk.AllocationDeleted {
		t.Fatalf("late Delete lost its terminal tombstone: %+v %v", observation, err)
	}
	if result, err := f.protect(t, name); err != nil || result.RequeueAfter <= 0 {
		t.Fatalf("provider cleanup prematurely released the Core fence: %+v %v", result, err)
	}
	workspace.Finalizers = nil // Core has accepted provider and its own cleanup.
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	if err := f.Client.Get(t.Context(), client.ObjectKeyFromObject(workspace), &api.ExecutionWorkspace{}); !apierrors.IsNotFound(err) {
		t.Fatal("Core finalizer removal did not finish owner deletion")
	}
	if _, err := f.protect(t, name); err != nil {
		t.Fatal(err)
	}
	cm = f.Journal(t, name)
	if slices.Contains(cm.Finalizers, f.Journals(f.Client).Finalizer()) || !reflect.DeepEqual(cm.Finalizers, []string{"other.example/retain"}) {
		t.Fatal("terminal journal release changed foreign finalizers")
	}
	before = cm.DeepCopy()
	if _, err := f.protect(t, name); err != nil || !reflect.DeepEqual(before, f.Journal(t, name)) {
		t.Fatal("late release reconcile reprotected or changed an accepted journal")
	}
	secret := &corev1.Secret{}
	if err := f.Client.Get(t.Context(), client.ObjectKeyFromObject(f.credential), secret); err != nil || !reflect.DeepEqual(secret, f.credential) {
		t.Fatal("journal protection changed Core credentials")
	}
}

func journalProtectionLegacyObserveIsReadOnlyBeforeBackfill[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	f.Reconcile(t)
	name := f.Journals(f.Client).Key(f.Request.Key)
	cm := f.Journal(t, name)
	cm.Finalizers = []string{"other.example/retain"}
	if err := f.Client.Update(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	before := f.Journal(t, name).DeepCopy()
	driver := f.Lifecycle(f.Client)
	if _, err := driver.Observe(t.Context(), f.Request.Key); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, f.Journal(t, name)) {
		t.Fatal("Observe mutated a valid unprotected legacy journal")
	}
	if _, err := f.protect(t, name); err != nil {
		t.Fatal(err)
	}
	cm = f.Journal(t, name)
	if !slices.Contains(cm.Finalizers, f.Journals(f.Client).Finalizer()) || !slices.Contains(cm.Finalizers, "other.example/retain") || !reflect.DeepEqual(cm.Data, before.Data) {
		t.Fatal("legacy backfill changed identity data or foreign finalizers")
	}
	cm.Finalizers = []string{"other.example/retain"}
	if err := f.Client.Update(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	identity := f.Workspace(t).Status.Allocation.Identity
	for range 20 {
		observation, err := driver.StopInstance(t.Context(), f.Request.Key, identity)
		if err != nil {
			t.Fatal(err)
		}
		f.Tick()
		if observation.State == sdk.AllocationStopped {
			break
		}
	}
	cm = f.Journal(t, name)
	if !slices.Contains(cm.Finalizers, f.Journals(f.Client).Finalizer()) {
		t.Fatal("legacy Stop effected cleanup without durable journal protection")
	}
	cm.Finalizers = []string{"other.example/retain"}
	if err := f.Client.Update(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	if err := f.Client.Delete(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	before = f.Journal(t, name).DeepCopy()
	if _, err := driver.Observe(t.Context(), f.Request.Key); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, f.Journal(t, name)) {
		t.Fatal("Observe mutated a deleting legacy journal")
	}
	if _, err := f.protect(t, name); err == nil {
		t.Fatal("already-deleting legacy journal claimed retrospective protection")
	}
}

type journalReleaseUnavailableClient struct {
	client.Client
	history client.ObjectKey
}

func (c *journalReleaseUnavailableClient) Update(ctx context.Context, object client.Object, options ...client.UpdateOption) error {
	if _, ok := object.(*corev1.ConfigMap); ok && client.ObjectKeyFromObject(object) == c.history {
		return errors.New("historical release unavailable")
	}
	return c.Client.Update(ctx, object, options...)
}

func journalProtectionOrdersHistoricalReleaseAndRetainsIncompleteOrphans[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	for _, complete := range []bool{false, true} {
		name := "nonterminal"
		if complete {
			name = "terminal"
		}
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.Reconcile(t)
			workspace := f.Workspace(t)
			driver := f.Lifecycle(f.Client)
			identity := workspace.Status.Allocation.Identity
			stopped := false
			for range 20 {
				observation, err := driver.StopInstance(t.Context(), f.Request.Key, identity)
				if err != nil {
					t.Fatal(err)
				}
				f.Tick()
				if observation.State == sdk.AllocationStopped {
					stopped = true
					break
				}
			}
			if !stopped {
				t.Fatal("exact incarnation never stopped")
			}
			cm, record, err := f.Journals(f.Client).Read(t.Context(), f.Request.Key)
			if err != nil {
				t.Fatal(err)
			}
			// Seed the historical sibling through the same durable archive seam
			// used by a sequence transition; GC behavior uses the public reconciler.
			if err := f.Journals(f.Client).Archive(t.Context(), cm, record); err != nil {
				t.Fatal(err)
			}
			history := f.Journals(f.Client).HistoryKey(f.Request.Key, f.Request.Sequence)
			if complete {
				for range 25 {
					observation, err := driver.DeleteAllocation(t.Context(), f.Request.Key, identity, workspace.Spec.Lifecycle.DeletionPolicy)
					if err != nil {
						t.Fatal(err)
					}
					f.Tick()
					if observation.State == sdk.AllocationDeleted {
						break
					}
				}
			}
			for _, key := range []client.ObjectKey{f.Journals(f.Client).Key(f.Request.Key), history} {
				object := f.Journal(t, key)
				object.Finalizers = append(object.Finalizers, "other.example/retain")
				if complete && key == history {
					// A legacy history might not have been backfilled before
					// terminal-current release. It still needs a release receipt.
					object.Finalizers = []string{"other.example/retain"}
				}
				if err := f.Client.Update(t.Context(), object); err != nil {
					t.Fatal(err)
				}
				if err := f.Client.Delete(t.Context(), object); err != nil {
					t.Fatal(err)
				}
			}
			workspace = f.Workspace(t)
			workspace.Finalizers = nil
			if err := f.Client.Update(t.Context(), workspace); err != nil {
				t.Fatal(err)
			}
			if err := f.Client.Delete(t.Context(), workspace); err != nil {
				t.Fatal(err)
			}
			if !complete {
				for _, key := range []client.ObjectKey{f.Journals(f.Client).Key(f.Request.Key), history} {
					if _, err := f.protect(t, key); err == nil || !slices.Contains(f.Journal(t, key).Finalizers, f.Journals(f.Client).Finalizer()) {
						t.Fatal("unexpected owner loss discarded unresolved recovery evidence")
					}
				}
				return
			}
			blocked := f.Journals(&journalReleaseUnavailableClient{Client: f.Client, history: history})
			if _, err := blocked.Reconcile(t.Context(), reconcile.Request{NamespacedName: f.Journals(f.Client).Key(f.Request.Key)}); err == nil ||
				!slices.Contains(f.Journal(t, f.Journals(f.Client).Key(f.Request.Key)).Finalizers, f.Journals(f.Client).Finalizer()) {
				t.Fatal("current cleanup proof released before a historical release succeeded")
			}
			if _, err := f.protect(t, f.Journals(f.Client).Key(f.Request.Key)); err != nil {
				t.Fatal(err)
			}
			for _, key := range []client.ObjectKey{f.Journals(f.Client).Key(f.Request.Key), history} {
				object := f.Journal(t, key)
				if !reflect.DeepEqual(object.Finalizers, []string{"other.example/retain"}) {
					t.Fatal("terminal release stranded a protected sibling or removed another controller's finalizer")
				}
				before := object.DeepCopy()
				if _, err := f.protect(t, key); err != nil || !reflect.DeepEqual(before, f.Journal(t, key)) {
					t.Fatal("late historical/current reconcile changed an accepted release")
				}
			}
			current := f.Journal(t, f.Journals(f.Client).Key(f.Request.Key))
			current.Finalizers = nil
			if err := f.Client.Update(t.Context(), current); err != nil {
				t.Fatal(err)
			}
			before := f.Journal(t, history).DeepCopy()
			if _, err := f.protect(t, history); err != nil || !reflect.DeepEqual(before, f.Journal(t, history)) {
				t.Fatal("legacy history reprotected after the terminal current journal disappeared")
			}
		})
	}
}

func journalProtectionRetainsCorruptTerminalRecoveryRecord[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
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
	workspace = f.AssertConditions(t, metav1.ConditionFalse, metav1.ConditionTrue)
	driver := f.Lifecycle(f.Client)
	cm, record, err := f.Journals(f.Client).Read(t.Context(), f.Request.Key)
	if err != nil {
		t.Fatal(err)
	}
	f.Corrupt(record)
	if err := f.Journals(f.Client).Save(t.Context(), cm, record); err != nil {
		t.Fatal(err)
	}
	if _, err := driver.Observe(t.Context(), f.Request.Key); err == nil {
		t.Fatal("corrupted terminal record passed public lifecycle validation")
	}
	workspace.Finalizers = nil
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	if err := f.Client.Delete(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	if _, err := f.protect(t, f.Journals(f.Client).Key(f.Request.Key)); err == nil ||
		!slices.Contains(f.Journal(t, f.Journals(f.Client).Key(f.Request.Key)).Finalizers, f.Journals(f.Client).Finalizer()) {
		t.Fatal("GC release discarded a terminal record that public lifecycle recovery rejects")
	}
}

// Another controller's finalizer can hold a workspace after core finished with
// it. Its journal is released by then; rechecks must keep its Deleted status.
func journalReleaseKeepsTombstoneWhileWorkspaceIsRetained[R any, P kit.RecordPointer[R]](t *testing.T, newFixture New[R, P]) {
	f := newFixture(t)
	f.Reconcile(t)
	workspace := f.Workspace(t)
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	workspace.Spec.Retirement = &api.WorkloadRetirement{Sequence: f.Request.Sequence, Identity: workspace.Status.Allocation.Identity, Action: api.WorkloadRetirementDelete}
	workspace.Finalizers = append(workspace.Finalizers, "other.example/retain")
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	if err := f.Client.Delete(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	for range 25 {
		f.Reconcile(t)
		if sdk.ConditionIsTrue(f.Workspace(t).Status.Conditions, string(api.ConditionWorkspaceFinalized)) {
			break
		}
	}
	workspace = f.Workspace(t)
	if workspace.Status.State != api.ExecutionWorkspaceStateDeleted || workspace.Status.Disposition == nil {
		t.Fatalf("workspace was not deleted: %#v", workspace.Status)
	}
	want := workspace.Status.Disposition.DeepCopy()
	workspace.Finalizers = []string{"other.example/retain"}
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	name := f.Journals(f.Client).Key(f.Request.Key)
	if _, err := f.protect(t, name); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(f.Journal(t, name).Finalizers, f.Journals(f.Client).Finalizer()) {
		t.Fatal("finalized journal was not released")
	}
	f.Reconcile(t)
	workspace = f.Workspace(t)
	if workspace.Status.State != api.ExecutionWorkspaceStateDeleted || !reflect.DeepEqual(workspace.Status.Disposition, want) {
		t.Fatalf("released journal withdrew deletion evidence: %#v", workspace.Status)
	}
}

// SettledJournalRequiresMarker checks a provider with MarkedReads: a tombstone
// proves nothing about the allocation its workspace requires when the
// workspace's marker names another journal.
func SettledJournalRequiresMarker[R any, P kit.RecordPointer[R]](t *testing.T, f *Fixture[R, P]) {
	t.Helper()
	f.Reconcile(t)
	workspace := f.Workspace(t)
	identity := workspace.Status.Allocation.Identity
	workspace.Spec.DesiredState = api.ExecutionWorkspaceDesiredDeleted
	workspace.Spec.Retirement = &api.WorkloadRetirement{Sequence: f.Request.Sequence, Identity: identity, Action: api.WorkloadRetirementDelete}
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
	workspace = f.AssertConditions(t, metav1.ConditionFalse, metav1.ConditionTrue)
	workspace.Annotations[f.Journals(f.Client).Controller+"/journal-required"] = "another"
	if err := f.Client.Update(t.Context(), workspace); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Pass(t); !errors.Is(err, sdk.ErrStaleIdentity) {
		t.Fatalf("cleanup accepted another allocation's journal: %v", err)
	}
	f.AssertConditions(t, metav1.ConditionUnknown, metav1.ConditionFalse)
	driver := f.Lifecycle(f.Client)
	_, observe := driver.Observe(t.Context(), f.Request.Key)
	_, ensure := driver.EnsureAllocation(t.Context(), f.Request)
	_, stop := driver.StopInstance(t.Context(), f.Request.Key, identity)
	_, remove := driver.DeleteAllocation(t.Context(), f.Request.Key, identity, workspace.Spec.Lifecycle.DeletionPolicy)
	for operation, err := range map[string]error{"observe": observe, "ensure": ensure, "stop": stop, "delete": remove} {
		if !errors.Is(err, sdk.ErrStaleIdentity) {
			t.Fatalf("%s replayed another allocation's tombstone: %v", operation, err)
		}
	}
}
