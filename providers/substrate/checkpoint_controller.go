package substrate

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const checkpointFinalizer = ControllerName + "/checkpoint-reference"

// Published checkpoint phases.
const (
	phasePending  = "Pending"
	phaseReady    = "Ready"
	phaseFailed   = "Failed"
	phaseDeleting = "Deleting"
)

const (
	reasonReferenceReleased = "ReferenceReleased"
	conditionReady          = "Ready"
)

// Watch requests for provider ConfigMaps share the checkpoint queue under
// these name prefixes, which no Kubernetes object name can contain.
const (
	catalogRequest = "catalog/"
	exportRequest  = "export/"
)

const (
	checkpointRecheck  = 30 * time.Second
	checkpointProgress = time.Second
	checkpointAdvance  = time.Millisecond
)

// CheckpointReconciler exports retained data independently of its source.
type CheckpointReconciler struct {
	client.Client
	Control pb.ControlClient
	Config  Config
}

func (d *Lifecycle) readExport(ctx context.Context, checkpoint *api.ExecutionWorkspaceCheckpoint) (*corev1.ConfigMap, *checkpointExport, error) {
	cm := &corev1.ConfigMap{}
	if err := d.Client.Get(ctx, exportKey(checkpoint.Namespace, checkpoint.UID), cm); err != nil {
		return nil, nil, err
	}
	index, err := exportRecord(cm)
	if err != nil {
		return nil, nil, err
	}
	if index.Checkpoint.Name != checkpoint.Name || index.Checkpoint.UID != checkpoint.UID || index.SourceWorkspace != checkpoint.Spec.WorkspaceRef {
		return nil, nil, sdk.ErrStaleIdentity
	}
	return cm, index, nil
}

// Reconcile advances one checkpoint, export index or data catalog.
func (r *CheckpointReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	d := New(r.Client, r.Control, r.Config)
	var result ctrl.Result
	var err error
	if name, ok := strings.CutPrefix(req.Name, catalogRequest); ok {
		result, err = r.reconcileCatalog(ctx, d, types.NamespacedName{Namespace: req.Namespace, Name: name})
	} else if name, ok := strings.CutPrefix(req.Name, exportRequest); ok {
		result, err = r.reconcileExport(ctx, d, types.NamespacedName{Namespace: req.Namespace, Name: name})
	} else {
		result, err = r.reconcileCheckpoint(ctx, d, req.NamespacedName)
	}
	switch {
	case errors.Is(err, errAdvance):
		return ctrl.Result{RequeueAfter: checkpointAdvance}, nil
	case errors.Is(err, kit.ErrPending):
		return ctrl.Result{RequeueAfter: checkpointProgress}, nil
	default:
		return result, err
	}
}

func (r *CheckpointReconciler) reconcileCheckpoint(ctx context.Context, d *Lifecycle, key types.NamespacedName) (ctrl.Result, error) {
	checkpoint := &api.ExecutionWorkspaceCheckpoint{}
	if found, err := kit.Find(ctx, r, key, checkpoint); !found {
		return ctrl.Result{}, err
	}
	cm, index, err := d.readExport(ctx, checkpoint)
	if client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	if index != nil {
		if err := d.protectExport(ctx, cm); err != nil {
			return ctrl.Result{}, err
		}
	}
	switch {
	case checkpoint.DeletionTimestamp != nil:
		return r.retire(ctx, d, checkpoint, cm, index)
	case checkpoint.UID == "":
		return ctrl.Result{}, fmt.Errorf("checkpoint requires an exact Kubernetes UID")
	case index == nil:
		return r.selectSource(ctx, d, checkpoint)
	case exportReleased(cm) || index.Retiring:
		return ctrl.Result{}, fmt.Errorf("released checkpoint export cannot publish or acquire retained data")
	default:
		return r.publish(ctx, d, checkpoint, cm, index)
	}
}

// retire closes new restore admission, transfers published references, and
// releases the finalizer once the exact reference is given up.
func (r *CheckpointReconciler) retire(ctx context.Context, d *Lifecycle, checkpoint *api.ExecutionWorkspaceCheckpoint, cm *corev1.ConfigMap, index *checkpointExport) (ctrl.Result, error) {
	protected := controllerutil.ContainsFinalizer(checkpoint, checkpointFinalizer)
	switch {
	case !protected && index != nil:
		return r.reconcileExport(ctx, d, client.ObjectKeyFromObject(cm))
	case !protected:
		return ctrl.Result{}, nil
	case index == nil && checkpoint.Status.Digest != "" && !checkpointReleaseAccepted(checkpoint):
		return ctrl.Result{}, fmt.Errorf("checkpoint export catalog disappeared; cleanup is closed")
	case index == nil:
		return ctrl.Result{}, r.unprotect(ctx, checkpoint)
	case exportReleased(cm):
		if err := d.releaseExport(ctx, cm); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.unprotect(ctx, checkpoint)
	case checkpoint.Status.Phase != phaseDeleting:
		return r.phase(ctx, checkpoint, phaseDeleting, "TransferringReferences", "closed new restore admission before freezing previously published workspace references")
	}
	neverAcquired, err := d.releaseReference(ctx, cm, index)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !checkpointReleaseAccepted(checkpoint) {
		message := "the exact checkpoint reference was released after inheriting workspaces acquired their own references"
		if neverAcquired {
			message = "released only the exact export metadata; no retained-reference acquisition was ever issued"
		}
		return r.phase(ctx, checkpoint, phaseDeleting, reasonReferenceReleased, message)
	}
	return ctrl.Result{RequeueAfter: checkpointAdvance}, d.releaseExport(ctx, cm)
}

func (r *CheckpointReconciler) unprotect(ctx context.Context, checkpoint *api.ExecutionWorkspaceCheckpoint) error {
	controllerutil.RemoveFinalizer(checkpoint, checkpointFinalizer)
	return r.Update(ctx, checkpoint)
}

// selectSource freezes which Data artifact a new checkpoint exports.
func (r *CheckpointReconciler) selectSource(ctx context.Context, d *Lifecycle, checkpoint *api.ExecutionWorkspaceCheckpoint) (ctrl.Result, error) {
	if checkpoint.Status.Digest != "" {
		return ctrl.Result{}, fmt.Errorf("checkpoint export catalog disappeared; reselection is closed")
	}
	workspace, provider := &api.ExecutionWorkspace{}, &api.ExecutionWorkspaceProvider{}
	found, err := kit.Find(ctx, r, types.NamespacedName{Namespace: checkpoint.Namespace, Name: checkpoint.Spec.WorkspaceRef.Name}, workspace)
	if err == nil && !found && !controllerutil.ContainsFinalizer(checkpoint, checkpointFinalizer) {
		// Without a source or export record, ownership is not established.
		// Retry a possible cache miss without claiming status or finalizers.
		return ctrl.Result{RequeueAfter: checkpointRecheck}, nil
	}
	if !found {
		return r.phase(ctx, checkpoint, phasePending, "SourceUnavailable", "the pinned source workspace is unavailable")
	}
	if err := r.Get(ctx, types.NamespacedName{Name: workspace.Spec.ProviderBinding.Name}, provider); err != nil {
		return ctrl.Result{}, err
	}
	switch {
	case provider.Spec.ControllerName != ControllerName:
		return ctrl.Result{}, nil
	case workspace.UID != checkpoint.Spec.WorkspaceRef.UID || provider.UID != workspace.Spec.ProviderBinding.UID:
		return r.phase(ctx, checkpoint, phaseFailed, "SourceChanged", "the exact source workspace or provider binding changed")
	case !provider.DeletionTimestamp.IsZero():
		return r.phase(ctx, checkpoint, phasePending, "Deleting", "new checkpoint export is blocked while the provider registration is deleting")
	case provider.Spec.LifecycleState == api.ExecutionWorkspaceProviderDisabled:
		return r.phase(ctx, checkpoint, phasePending, "Disabled", "checkpoint export is disabled")
	case controllerutil.AddFinalizer(checkpoint, checkpointFinalizer):
		return ctrl.Result{RequeueAfter: checkpointAdvance}, r.Update(ctx, checkpoint)
	}
	cm, record, err := d.Read(ctx, kit.KeyOf(workspace))
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := d.Marked(workspace, cm, record); err != nil {
		return ctrl.Result{}, err
	}
	switch source := selectCheckpoint(checkpoint, workspace, record).(type) {
	case notReady:
		return r.phase(ctx, checkpoint, source.phase, source.reason, source.message)
	case retained:
		return r.export(ctx, d, checkpoint, workspace, source)
	}
	return ctrl.Result{}, nil
}

// export freezes one retained artifact as the checkpoint's own.
func (r *CheckpointReconciler) export(ctx context.Context, d *Lifecycle, checkpoint *api.ExecutionWorkspaceCheckpoint, workspace *api.ExecutionWorkspace, source retained) (ctrl.Result, error) {
	_, artifact, err := d.readCatalogReference(ctx, checkpoint.Namespace, source.catalog)
	if err != nil {
		return ctrl.Result{}, err
	}
	if artifact.ClassBinding != workspace.Spec.ClassBinding || artifact.ProviderBinding != workspace.Spec.ProviderBinding || !artifact.Owners[workspaceArtifactOwner(kit.KeyOf(workspace))] || !reflect.DeepEqual(artifact.Checkpoint, *source.checkpoint) {
		return r.phase(ctx, checkpoint, phaseFailed, "ArtifactUnavailable", "the exact source no longer owns the verified Data artifact")
	}
	// The exact UID index freezes selection before the public digest or
	// retained reference is published. A retry cannot choose newer data.
	if err := r.createExport(ctx, checkpoint, workspace.Spec.ProviderBinding.UID, source.catalog); err != nil {
		return ctrl.Result{}, err
	}
	describe(checkpoint, artifact)
	return r.phase(ctx, checkpoint, phasePending, "CapturingReference", "recorded the immutable Data checkpoint selected for export")
}

// exportSource is what a source workspace offers a checkpoint.
//
//sumtype:decl
type exportSource interface{ exportSource() }

type (
	// retained is verified Data the source still owns.
	retained struct {
		checkpoint *checkpointRecord
		catalog    *catalogReference
	}
	// notReady explains why there is no artifact to export yet, or ever.
	notReady struct{ phase, reason, message string }
)

func (retained) exportSource() {}
func (notReady) exportSource() {}

func selectCheckpoint(checkpoint *api.ExecutionWorkspaceCheckpoint, workspace *api.ExecutionWorkspace, record *journalRecord) exportSource {
	awaitingSuspension := notReady{phasePending, "AwaitingSuspension", "waiting for idle DataOnly suspension; failed work requires explicit recovery"}
	failed := workspace.Status.State == api.ExecutionWorkspaceStateFailed || workspace.Status.State == api.ExecutionWorkspaceStateQuarantined
	recovery := checkpoint.Spec.RecoverLastCheckpoint && failed
	source := retained{record.Checkpoint, record.CheckpointCatalog}
	if recovery && source.checkpoint == nil {
		source = retained{record.InheritedCheckpoint, record.InheritedCatalog}
	}
	idle := record.Operation == kit.OperationSuspend && record.Observation.State == sdk.AllocationStopped && record.Observation.RetainedData != nil &&
		workspace.Spec.Attachment == nil && workspace.Status.State == api.ExecutionWorkspaceStateSuspended && workspace.Spec.DesiredState == api.ExecutionWorkspaceDesiredSuspended
	switch {
	case !record.SuspendEnabled:
		return notReady{phaseFailed, "UnsupportedSource", "checkpoint export requires a DataOnly workspace"}
	case failed && !recovery:
		// A failed source never suspends again; only explicit recovery exports it.
		return awaitingSuspension
	case source.checkpoint == nil || source.catalog == nil:
		return notReady{phasePending, "AwaitingCheckpoint", "waiting for a verified Data checkpoint; attached work is never interrupted"}
	case !recovery && !idle:
		return awaitingSuspension
	default:
		return source
	}
}

func (r *CheckpointReconciler) createExport(ctx context.Context, checkpoint *api.ExecutionWorkspaceCheckpoint, provider types.UID, ref *catalogReference) error {
	identity, key := api.ObjectIdentityReference{Name: checkpoint.Name, UID: checkpoint.UID}, exportKey(checkpoint.Namespace, checkpoint.UID)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: key.Namespace, Name: key.Name, Finalizers: []string{exportProtectionFinalizer}, OwnerReferences: checkpointOwner(identity),
		Labels: map[string]string{exportLabel: string(checkpoint.UID), providerLabel: string(provider)},
	}}
	if err := encodeRecord(cm, exportDataKey, &checkpointExport{Version: catalogVersion, Checkpoint: identity, SourceWorkspace: checkpoint.Spec.WorkspaceRef, ProviderUID: provider, Artifact: *ref, AcquisitionIssued: new(false)}); err != nil {
		return err
	}
	return r.Create(ctx, cm)
}

func describe(checkpoint *api.ExecutionWorkspaceCheckpoint, artifact *checkpointArtifact) {
	checkpoint.Status.Digest = artifact.Digest
	checkpoint.Status.ClassBinding = &artifact.ClassBinding
	checkpoint.Status.CreatedAt = artifact.Checkpoint.CreatedAt.DeepCopy()
}

// publish acquires the retained reference and verifies the artifact it names.
func (r *CheckpointReconciler) publish(ctx context.Context, d *Lifecycle, checkpoint *api.ExecutionWorkspaceCheckpoint, cm *corev1.ConfigMap, index *checkpointExport) (ctrl.Result, error) {
	catalog, artifact, err := d.readCatalogReference(ctx, checkpoint.Namespace, &index.Artifact)
	if err != nil {
		return ctrl.Result{}, err
	}
	status := checkpoint.Status
	if index.ProviderUID != artifact.ProviderBinding.UID || status.Digest != "" && status.Digest != artifact.Digest || status.ClassBinding != nil && *status.ClassBinding != artifact.ClassBinding {
		return ctrl.Result{}, sdk.ErrStaleIdentity
	}
	source, public := index.sourceOwner(checkpoint.Namespace), index.publicOwner(checkpoint.Namespace)
	if index.AcquisitionIssued == nil || !*index.AcquisitionIssued {
		if artifact.Deleting || artifact.Collected || !catalog.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(catalog, catalogFinalizer) || !artifact.Owners[source] && !artifact.Owners[public] {
			return r.phase(ctx, checkpoint, phaseFailed, "ReferenceUnavailable", "the selected Data artifact is unavailable; retained-reference acquisition was not issued")
		}
		index.AcquisitionIssued = new(true)
		return ctrl.Result{}, cmp.Or(d.saveExport(ctx, cm, index), errAdvance)
	}
	if err := d.acquireCatalog(ctx, checkpoint.Namespace, &index.Artifact, source, public); err != nil {
		return r.phase(ctx, checkpoint, phaseFailed, "ReferenceUnavailable", "the selected Data artifact was released before export completed")
	}
	if err := d.verifyCheckpoint(ctx, &artifact.Checkpoint); err != nil {
		return r.phase(ctx, checkpoint, phaseFailed, "VerificationFailed", "the retained Data artifact or immutable restore template changed")
	}
	describe(checkpoint, artifact)
	return r.phase(ctx, checkpoint, phaseReady, "DataRetained", "verified Data is retained independently of its source workspace")
}

func checkpointReleaseAccepted(checkpoint *api.ExecutionWorkspaceCheckpoint) bool {
	condition := meta.FindStatusCondition(checkpoint.Status.Conditions, conditionReady)
	return checkpoint.Status.Phase == phaseDeleting && condition != nil && condition.Status == metav1.ConditionFalse && condition.Reason == reasonReferenceReleased && condition.ObservedGeneration == checkpoint.Generation
}

// phase publishes progress only against the exact version it was derived from.
func (r *CheckpointReconciler) phase(ctx context.Context, checkpoint *api.ExecutionWorkspaceCheckpoint, phase, reason, message string) (ctrl.Result, error) {
	before := &api.ExecutionWorkspaceCheckpoint{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(checkpoint), before); err != nil {
		return ctrl.Result{}, err
	}
	if before.UID != checkpoint.UID {
		return ctrl.Result{}, sdk.ErrStaleIdentity
	}
	if before.ResourceVersion != checkpoint.ResourceVersion || before.Generation != checkpoint.Generation {
		return ctrl.Result{}, apierrors.NewConflict(api.GroupVersion.WithResource("executionworkspacecheckpoints").GroupResource(), checkpoint.Name, fmt.Errorf("checkpoint changed before phase publication"))
	}
	checkpoint.Status.Phase = phase
	status := metav1.ConditionFalse
	if phase == phaseReady {
		status = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&checkpoint.Status.Conditions, metav1.Condition{Type: conditionReady, Status: status, Reason: reason, Message: message, ObservedGeneration: checkpoint.Generation})
	if reflect.DeepEqual(before.Status, checkpoint.Status) {
		return ctrl.Result{RequeueAfter: checkpointRecheck}, nil
	}
	return ctrl.Result{RequeueAfter: checkpointRecheck}, kit.PatchStatus(ctx, r, before, checkpoint)
}

// reconcileExport finishes an index that may outlive its checkpoint during
// namespace or foreground garbage collection. Its immutable identities still
// authorize release, never a new export or import.
func (r *CheckpointReconciler) reconcileExport(ctx context.Context, d *Lifecycle, key client.ObjectKey) (ctrl.Result, error) {
	cm := &corev1.ConfigMap{}
	if found, err := kit.Find(ctx, r, key, cm); !found {
		return ctrl.Result{}, err
	}
	index, err := exportRecord(cm)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := d.protectExport(ctx, cm); err != nil {
		return ctrl.Result{}, err
	}
	checkpoint := &api.ExecutionWorkspaceCheckpoint{}
	found, err := kit.Find(ctx, r, client.ObjectKey{Namespace: cm.Namespace, Name: index.Checkpoint.Name}, checkpoint)
	if err != nil {
		return ctrl.Result{}, err
	}
	if found && checkpoint.UID == index.Checkpoint.UID && (checkpoint.DeletionTimestamp.IsZero() || controllerutil.ContainsFinalizer(checkpoint, checkpointFinalizer)) {
		return r.reconcileCheckpoint(ctx, d, client.ObjectKeyFromObject(checkpoint))
	}
	if !exportReleased(cm) {
		// Without the checkpoint, only this provider's own recorded lifetime
		// authorizes giving up its reference.
		if err := r.verifyProvider(ctx, index.ProviderUID); err != nil {
			return ctrl.Result{}, err
		}
		if _, err := d.releaseReference(ctx, cm, index); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, d.releaseExport(ctx, cm)
}

func (r *CheckpointReconciler) verifyProvider(ctx context.Context, uid types.UID) error {
	providers := &api.ExecutionWorkspaceProviderList{}
	if err := r.List(ctx, providers); err != nil {
		return err
	}
	if !slices.ContainsFunc(providers.Items, func(provider api.ExecutionWorkspaceProvider) bool {
		return provider.UID == uid && provider.Spec.ControllerName == ControllerName
	}) {
		return sdk.ErrStaleIdentity
	}
	return nil
}

// reconcileCatalog releases vanished owners and collects unowned data. The
// exact registration is kept through retained-data cleanup: a missing or
// replaced one cannot establish this controller's catalog ownership.
func (r *CheckpointReconciler) reconcileCatalog(ctx context.Context, d *Lifecycle, key types.NamespacedName) (ctrl.Result, error) {
	cm, artifact, err := d.readCatalog(ctx, key)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	provider := &api.ExecutionWorkspaceProvider{}
	if found, err := kit.Find(ctx, r, types.NamespacedName{Name: artifact.ProviderBinding.Name}, provider); !found || provider.UID != artifact.ProviderBinding.UID || provider.Spec.ControllerName != ControllerName {
		return ctrl.Result{}, err
	}
	released := false
	for owner, active := range artifact.Owners {
		if !active {
			continue
		}
		exists, err := d.ownerLifetime(ctx, key.Namespace, owner)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !exists {
			artifact.release(owner)
			released = true
		}
	}
	if released {
		if err := d.saveCatalog(ctx, cm, artifact); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: checkpointRecheck}, d.collectCatalog(ctx, key)
}

// SetupWithManager watches checkpoints and the ConfigMaps that retain them.
func (r *CheckpointReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).Named("substrate-workspace-checkpoint").For(&api.ExecutionWorkspaceCheckpoint{}).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, object client.Object) []reconcile.Request {
			var prefix string
			switch {
			case object.GetLabels()[exportLabel] != "" || controllerutil.ContainsFinalizer(object, exportProtectionFinalizer):
				prefix = exportRequest
			case object.GetLabels()[catalogLabel] == catalogVersion:
				prefix = catalogRequest
			default:
				return nil
			}
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: object.GetNamespace(), Name: prefix + object.GetName()}}}
		})).Complete(r)
}
