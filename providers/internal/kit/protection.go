// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kit

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// HeartbeatPeriod paces provider heartbeats and settled rechecks.
const HeartbeatPeriod = 20 * time.Second

const coreWorkspaceFinalizer = "workspace.orka.ai/finalizer"

// Protect adds the recovery finalizer before effects. Owner finalizers do not
// protect dependents from foreground garbage collection; a deletionTimestamp
// still permits journal updates while exact physical cleanup completes.
func (j Journal[R, P]) Protect(ctx context.Context, cm *corev1.ConfigMap) error {
	if slices.Contains(cm.Finalizers, j.Finalizer()) {
		return nil
	}
	if _, _, err := j.Decode(cm, nil); err != nil {
		return err
	}
	if cm.Annotations[j.released()] != "" {
		return fmt.Errorf("released allocation journal cannot authorize new effects")
	}
	if !cm.DeletionTimestamp.IsZero() {
		return fmt.Errorf("unprotected allocation journal is already deleting; recovery requires operator intervention")
	}
	cm.Finalizers = append(cm.Finalizers, j.Finalizer())
	return j.Client.Update(ctx, cm)
}

// Protected reports whether a ConfigMap is one of this provider's journals.
func (f Format[R, P]) Protected(cm client.Object) bool {
	if slices.Contains(cm.GetFinalizers(), f.Finalizer()) {
		return true
	}
	for label := range f.Selector(sdk.AllocationKey{}) {
		if cm.GetLabels()[label] == "" {
			return false
		}
	}
	return strings.HasPrefix(cm.GetName(), f.Name+"-workspace-") || strings.HasPrefix(cm.GetName(), f.Name+"-history-")
}

// Reconcile retains recovery fences through core finalization. Owner
// references remain nonblocking, so protection cannot prevent core from
// removing its finalizer. The timed retry also handles absent owners and
// namespace deletion without relying on a workspace event.
func (j Journal[R, P]) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cm := &corev1.ConfigMap{}
	if found, err := Find(ctx, j.Client, req.NamespacedName, cm); !found || !j.Protected(cm) {
		return ctrl.Result{}, err
	}
	record, historical, err := j.Decode(cm, nil)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !slices.Contains(cm.Finalizers, j.Finalizer()) {
		if cm.Annotations[j.released()] == releaseProof(cm) {
			return ctrl.Result{}, nil
		}
		// Backfill valid legacy journals outside the read-only Observe path.
		return ctrl.Result{RequeueAfter: HeartbeatPeriod}, j.Protect(ctx, cm)
	}
	if held, err := j.heldByCore(ctx, record.Common().Request.Key); held || err != nil {
		return ctrl.Result{RequeueAfter: HeartbeatPeriod}, err
	}
	if historical {
		err = j.verifyRetired(ctx, record.Common())
	} else {
		err = j.releaseHistory(ctx, record.Common())
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, j.release(ctx, cm)
}

// heldByCore reports a workspace that core has not finalized. A finalized one
// must carry this provider's current cleanup evidence.
func (j Journal[R, P]) heldByCore(ctx context.Context, key sdk.AllocationKey) (bool, error) {
	workspace := &api.ExecutionWorkspace{}
	found, err := Find(ctx, j.Client, WorkspaceKey(key), workspace)
	switch {
	case !found || workspace.UID != key.WorkspaceUID:
		return false, err
	case workspace.Spec.ProviderBinding.UID != key.ProviderUID:
		return false, sdk.ErrStaleIdentity
	case workspace.DeletionTimestamp.IsZero() || slices.Contains(workspace.Finalizers, coreWorkspaceFinalizer):
		return true, nil
	case workspace.Status.ObservedGeneration != workspace.Generation || workspace.Status.State != api.ExecutionWorkspaceStateDeleted ||
		sdk.ValidateDeletedDisposition(workspace.Status.Disposition, workspace.Spec.Lifecycle.DeletionPolicy) != nil:
		return false, fmt.Errorf("workspace finalization has no current provider cleanup evidence")
	default:
		return false, nil
	}
}

func (r *Record) retired() bool {
	return r.Observation.State == sdk.AllocationStopped && r.Observation.Startup == nil
}

// verifyRetired requires the current journal's cleanup proof: a historical
// fence cannot certify cleanup of later compute or data.
func (j Journal[R, P]) verifyRetired(ctx context.Context, record *Record) error {
	if !record.retired() {
		return fmt.Errorf("historical allocation journal has no exact termination evidence")
	}
	// The workspace may already be gone.
	_, current, err := j.ReadAt(ctx, record.Request.Key, j.Key(record.Request.Key), nil)
	if err != nil || !current.Common().cleanupComplete() {
		return fmt.Errorf("historical journal's allocation still requires physical cleanup (current journal: %v)", err)
	}
	return nil
}

// releaseHistory releases every tombstone before the current journal, so
// collecting it cannot strand a protected historical sibling.
func (j Journal[R, P]) releaseHistory(ctx context.Context, current *Record) error {
	if !current.cleanupComplete() {
		return fmt.Errorf("orphan allocation journal still requires physical cleanup")
	}
	key := current.Request.Key
	journals := &corev1.ConfigMapList{}
	if err := j.Client.List(ctx, journals, client.InNamespace(key.Namespace), client.MatchingLabels(j.Selector(key))); err != nil {
		return err
	}
	for i := range journals.Items {
		cm := &journals.Items[i]
		if cm.Name == j.Key(key).Name || !j.Protected(cm) || !reflect.DeepEqual(cm.OwnerReferences, workspaceOwner(key)) {
			continue
		}
		record, historical, err := j.Decode(cm, nil)
		if err != nil || !historical || record.Common().Request.Key != key || !record.Common().retired() {
			return fmt.Errorf("historical journal has no exact terminated-incarnation proof")
		}
		if err := j.release(ctx, cm); err != nil {
			return err
		}
	}
	return nil
}

func releaseProof(cm *corev1.ConfigMap) string {
	return strings.TrimPrefix(Digest([]byte(cm.Data[JournalDataKey])), "sha256:")
}

// release binds the acknowledgement to these exact frozen journal bytes. Late
// watch events can then distinguish accepted cleanup from an unprotected
// legacy journal, including records held by another controller's finalizer.
func (j Journal[R, P]) release(ctx context.Context, cm *corev1.ConfigMap) error {
	metav1.SetMetaDataAnnotation(&cm.ObjectMeta, j.released(), releaseProof(cm))
	cm.Finalizers = slices.DeleteFunc(cm.Finalizers, func(value string) bool { return value == j.Finalizer() })
	return j.Client.Update(ctx, cm)
}

// SetupProtection watches a provider's journals.
func (f Format[R, P]) SetupProtection(mgr ctrl.Manager, r reconcile.Reconciler) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.ConfigMap{}, builder.WithPredicates(predicate.NewPredicateFuncs(f.Protected))).
		Named(f.Name + "-workspace-journal-protection").Complete(r)
}
