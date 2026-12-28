package sandbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	extv1beta1 "sigs.k8s.io/agent-sandbox/extensions/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// StopInstance implements sdk.Lifecycle.
func (d *Lifecycle) StopInstance(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity) (sdk.AllocationObservation, error) {
	return d.Update(ctx, key, identity, func(cm *corev1.ConfigMap, record *journalRecord) error {
		if record.Observation.State == sdk.AllocationDeleted {
			return validateRuntimeVolumes(record.Request.Runtime)
		}
		if err := d.Require(ctx, cm, record); err != nil {
			return err
		}
		if record.Observation.State == sdk.AllocationStopped {
			return nil
		}
		if record.Operation == kit.OperationDelete {
			return sdk.ErrRequestConflict
		}
		if err := d.recoverIssued(ctx, cm, record); err != nil {
			return err
		}
		sb, err := d.readSandbox(ctx, record, false)
		if client.IgnoreNotFound(err) != nil {
			return err
		}
		if sb != nil {
			record.Sandbox = objectReference{Name: sb.Name, UID: sb.UID}
			if err := d.identifyPod(ctx, record, sb); err != nil {
				return err
			}
		}
		if err := d.journalRetirement(ctx, cm, record, kit.OperationStop); err != nil {
			return err
		}
		if sb == nil {
			err = d.stopUnmaterialized(ctx, record)
		} else {
			err = d.stopSandbox(ctx, record, sb)
		}
		if err != nil {
			return err
		}
		record.Observation.State = sdk.AllocationStopped
		return d.Save(ctx, cm, record)
	})
}

// SuspendInstance implements sdk.SuspensionController. The suspension starts
// with the Sandbox update that issues it.
func (d *Lifecycle) SuspendInstance(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity, notAfter *metav1.Time) (sdk.AllocationObservation, error) {
	return d.Update(ctx, key, identity, func(cm *corev1.ConfigMap, record *journalRecord) error {
		if record.Observation.State == sdk.AllocationDeleted {
			return validateRuntimeVolumes(record.Request.Runtime)
		}
		if err := d.Require(ctx, cm, record); err != nil {
			return err
		}
		if err := d.verifySuspension(ctx, cm, record, notAfter); err != nil || record.Observation.State == sdk.AllocationStopped {
			return err
		}
		if err := d.recoverIssued(ctx, cm, record); err != nil {
			return err
		}
		sb, err := d.sandbox(ctx, record)
		if err != nil {
			return fmt.Errorf("cannot suspend an unverified Sandbox: %w", err)
		}
		record.Sandbox = objectReference{Name: sb.Name, UID: sb.UID}
		pod, err := d.pod(ctx, record, sb)
		if client.IgnoreNotFound(err) != nil {
			return err
		}
		if err == nil {
			record.Pod = podReference(pod)
		}
		if err := attestBlueprint(record, sb); err != nil {
			return err
		}
		if record.Pod == nil {
			return fmt.Errorf("data suspension requires an observed exact runtime Pod")
		}
		if record.Storage, err = d.verifyStorage(ctx, record, sb); err != nil {
			return err
		}
		if err := d.reserveSuspended(ctx, cm, record); err != nil {
			return err
		}
		if err := d.journalRetirement(ctx, cm, record, kit.OperationSuspend); err != nil {
			return err
		}
		if err := d.quiesce(ctx, record, sb, notAfter); err != nil {
			return err
		}
		record.Observation.State = sdk.AllocationStopped
		if record.Observation.RetainedData, err = retainedData(record); err != nil {
			return err
		}
		return d.Save(ctx, cm, record)
	})
}

// verifySuspension decides whether a suspension may start or continue. Past
// the authorization's deadline one that has not reached the Sandbox never
// starts. That check precedes suspension-only validation, which must not
// block the caller's fallback Stop.
func (d *Lifecycle) verifySuspension(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, notAfter *metav1.Time) error {
	if record.Failure != "" {
		return fmt.Errorf("a failed runtime Pod has no data to suspend; Stop retires it")
	}
	if sdk.SuspendDeadlineExceeded(notAfter, time.Now()) {
		issued, err := d.suspensionIssued(ctx, record)
		if err != nil {
			return err
		}
		if !issued {
			return sdk.ErrSuspendDeadlineExceeded
		}
	}
	if err := d.verifySuspendable(ctx, record); err != nil {
		return err
	}
	if record.Operation == kit.OperationSuspend {
		if err := d.verifySuspendedReservation(ctx, cm, record); err != nil {
			return err
		}
	}
	stopped := record.Observation.State == sdk.AllocationStopped
	switch {
	case stopped && record.Observation.RetainedData != nil:
		return nil
	case record.Volume == nil && !stopped:
		return fmt.Errorf("Sandbox profile does not permit data-only suspension")
	case stopped || !record.Live() && record.Operation != kit.OperationSuspend:
		return sdk.ErrRequestConflict
	default:
		return nil
	}
}

func (d *Lifecycle) journalRetirement(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, operation kit.Operation) error {
	record.Operation = operation
	record.Observation = record.Withdrawn()
	return d.Save(ctx, cm, record)
}

// identifyPod binds the exact Pod a Stop must terminate. Metadata loss permits
// cleanup only while the separately journaled Pod still has its exact UID and
// the Sandbox controls no other. A failed instance's Pod is already lost;
// suspending its Sandbox retires any upstream replacement.
func (d *Lifecycle) identifyPod(ctx context.Context, record *journalRecord, sb *sandboxv1beta1.Sandbox) error {
	pod, err := d.pod(ctx, record, sb)
	switch {
	case err == nil && record.Pod == nil:
		record.Pod = podReference(pod)
		return nil
	case client.IgnoreNotFound(err) == nil || record.Pod != nil && record.Failure != "" && errors.Is(err, sdk.ErrStaleIdentity):
		return nil
	case record.Pod == nil || !errors.Is(err, sdk.ErrStaleIdentity):
		return err
	}
	exact, err := d.journaledPod(ctx, record)
	if err != nil {
		return err
	}
	pods := &corev1.PodList{}
	if err := d.Client.List(ctx, pods, client.InNamespace(record.Namespace)); err != nil {
		return err
	}
	for _, candidate := range pods.Items {
		if candidate.UID != exact.UID && metav1.IsControlledBy(&candidate, sb) {
			return sdk.ErrStaleIdentity
		}
	}
	return nil
}

func (d *Lifecycle) stopSandbox(ctx context.Context, record *journalRecord, sb *sandboxv1beta1.Sandbox) error {
	if err := d.issueSuspended(ctx, record, sb, nil); err != nil {
		return err
	}
	if _, err := d.journaledPod(ctx, record); record.Failure != "" && errors.Is(err, sdk.ErrStaleIdentity) {
		// Wait for the suspended Sandbox to retire a replacement Pod under the
		// journaled name rather than treating it as the journaled one.
		return kit.ErrPending
	}
	if err := d.stopJournaledPod(ctx, record); err != nil {
		return err
	}
	return d.awaitSuspended(ctx, record, sb)
}

// stopUnmaterialized closes the claim, which can still have a pending upstream
// create, before absence of its Sandbox and Pod counts.
func (d *Lifecycle) stopUnmaterialized(ctx context.Context, record *journalRecord) error {
	return kit.Run(ctx,
		func(ctx context.Context) error {
			return d.deleteObject(ctx, record, record.Claim, &extv1beta1.SandboxClaim{}, metav1.DeletePropagationForeground)
		},
		func(ctx context.Context) error { return d.stopJournaledPod(ctx, record) },
		func(ctx context.Context) error { return d.verifyUnmaterialized(ctx, record) },
	)
}

func (d *Lifecycle) verifyUnmaterialized(ctx context.Context, record *journalRecord) error {
	return d.verifyAbsent(ctx, record.key(record.Claim.Name), &sandboxv1beta1.Sandbox{}, &corev1.Pod{})
}

// verifyAbsent requires that no object of any given kind has a name.
func (d *Lifecycle) verifyAbsent(ctx context.Context, key types.NamespacedName, objects ...client.Object) error {
	for _, object := range objects {
		if err := d.Client.Get(ctx, key, object); !apierrors.IsNotFound(err) {
			return runningUnless(err)
		}
	}
	return nil
}

func (d *Lifecycle) quiesce(ctx context.Context, record *journalRecord, sb *sandboxv1beta1.Sandbox, notAfter *metav1.Time) error {
	if err := d.issueSuspended(ctx, record, sb, notAfter); err != nil {
		return err
	}
	return d.awaitSuspended(ctx, record, sb)
}

func (d *Lifecycle) awaitSuspended(ctx context.Context, record *journalRecord, sb *sandboxv1beta1.Sandbox) error {
	err := d.confirmSuspended(ctx, record, sb)
	if errors.Is(err, sdk.ErrInstanceRunning) {
		return kit.ErrPending
	}
	return err
}

func issuedSuspended(record *journalRecord, sb *sandboxv1beta1.Sandbox) bool {
	return sb.Spec.OperatingMode == sandboxv1beta1.SandboxOperatingModeSuspended && sb.Annotations[nativeOperationAnnotation] == operationMarker(record)
}

// issueSuspended stops the Sandbox under this operation's marker. A journaled
// suspension not yet issued here never issues after its deadline; the
// caller's exact Stop supersedes it.
func (d *Lifecycle) issueSuspended(ctx context.Context, record *journalRecord, sb *sandboxv1beta1.Sandbox, notAfter *metav1.Time) error {
	if issuedSuspended(record, sb) {
		return nil
	}
	if sdk.SuspendDeadlineExceeded(notAfter, time.Now()) {
		return sdk.ErrSuspendDeadlineExceeded
	}
	sb.Spec.OperatingMode = sandboxv1beta1.SandboxOperatingModeSuspended
	metav1.SetMetaDataAnnotation(&sb.ObjectMeta, nativeOperationAnnotation, operationMarker(record))
	if err := d.Client.Update(ctx, sb); err != nil {
		return err
	}
	return kit.ErrPending
}

// suspensionIssued reports whether this sequence's journaled suspension
// reached the Sandbox, which is when it starts.
func (d *Lifecycle) suspensionIssued(ctx context.Context, record *journalRecord) (bool, error) {
	if record.Operation != kit.OperationSuspend {
		return false, nil
	}
	sb, err := d.readSandbox(ctx, record, false)
	if err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return issuedSuspended(record, sb), nil
}

// stopJournaledPod uses the committed Pod UID even if ownership metadata has
// drifted. The upstream producer must already be suspended or deleted.
func (d *Lifecycle) stopJournaledPod(ctx context.Context, record *journalRecord) error {
	if record.Pod == nil {
		return nil
	}
	pod, err := d.journaledPod(ctx, record)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	return d.deleteExact(ctx, pod, metav1.DeletePropagationBackground)
}

func (d *Lifecycle) journaledPod(ctx context.Context, record *journalRecord) (*corev1.Pod, error) {
	ref := record.Pod
	if ref == nil || ref.Namespace != record.Namespace || ref.Name == "" || ref.UID == "" {
		return nil, sdk.ErrStaleIdentity
	}
	pod := &corev1.Pod{}
	if err := d.Client.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, pod); err != nil {
		return nil, err
	}
	if pod.UID != ref.UID {
		return nil, sdk.ErrStaleIdentity
	}
	return pod, nil
}

// recoverIssued resolves creates whose response or UID save was lost.
func (d *Lifecycle) recoverIssued(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	for _, native := range natives(cm, record) {
		if !native.ref.CreateIssued || native.ref.UID != "" {
			continue
		}
		object := kit.Empty(native.desired)
		if err := d.Client.Get(ctx, client.ObjectKeyFromObject(native.desired), object); err != nil {
			return fmt.Errorf("native creation outcome remains unresolved: %w", err)
		}
		if !owned(object, native.desired, *native.ref) {
			return sdk.ErrStaleIdentity
		}
		native.ref.UID = object.GetUID()
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	return nil
}

func deletedDisposition(hasVolume bool) *api.ExecutionWorkspaceDisposition {
	data := api.DispositionNotApplicable
	if hasVolume {
		data = api.DispositionDeleted
	}
	return &api.ExecutionWorkspaceDisposition{
		Compute: api.DispositionDeleted, ProviderResources: api.DispositionDeleted, WorkspaceData: data, PersistentVolumes: data,
		AccessCredentials: api.DispositionNotApplicable, EphemeralSecrets: api.DispositionNotApplicable, Checkpoints: api.DispositionNotApplicable,
	}
}

// DeleteAllocation implements sdk.Lifecycle.
func (d *Lifecycle) DeleteAllocation(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity, policy api.ExecutionWorkspaceDeletionPolicy) (sdk.AllocationObservation, error) {
	if err := validateDeletionPolicy(policy); err != nil {
		return sdk.AllocationObservation{}, err
	}
	return d.Update(ctx, key, identity, func(cm *corev1.ConfigMap, record *journalRecord) error {
		if err := record.AcceptsPolicy(policy); err != nil {
			return err
		}
		if record.Observation.State == sdk.AllocationDeleted {
			if record.DeletionPolicy == nil {
				return sdk.ErrRequestConflict
			}
			if err := validateRuntimeVolumes(record.Request.Runtime); err != nil {
				return err
			}
			if record.RetentionReservation != nil {
				// Releasing it also writes this journal.
				if err := d.Require(ctx, cm, record); err != nil {
					return err
				}
			}
			return d.releaseSuspended(ctx, cm, record)
		}
		if err := d.Require(ctx, cm, record); err != nil {
			return err
		}
		if err := d.verifyCleanupDescendants(ctx, cm, record); err != nil {
			return err
		}
		record.Operation, record.DeletionPolicy = kit.OperationDelete, &policy
		if err := d.captureCleanupStorage(ctx, record); err != nil {
			return err
		}
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
		if err := d.deleteNative(ctx, record, metav1.DeletePropagationOrphan); err != nil {
			return err
		}
		if err := validateRuntimeVolumes(record.Request.Runtime); err != nil {
			return fmt.Errorf("Sandbox compute cleanup completed, but unmanaged storage prevents data disposition: %w", err)
		}
		record.Deleted(deletedDisposition(record.Volume != nil))
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
		return d.releaseSuspended(ctx, cm, record)
	})
}

// deleteNative closes both producers without cascading into replacement
// descendants, then deletes the journaled Pod, storage and infrastructure by
// their own identities.
func (d *Lifecycle) deleteNative(ctx context.Context, record *journalRecord, claim metav1.DeletionPropagation) error {
	remove := func(ref objectReference, object client.Object, propagation metav1.DeletionPropagation) kit.Step {
		return func(ctx context.Context) error { return d.deleteObject(ctx, record, ref, object, propagation) }
	}
	steps := []kit.Step{
		remove(record.Claim, &extv1beta1.SandboxClaim{}, claim),
		remove(record.sandboxReference(), &sandboxv1beta1.Sandbox{}, metav1.DeletePropagationOrphan),
		func(ctx context.Context) error { return d.stopJournaledPod(ctx, record) },
	}
	if storage := record.Storage; storage != nil {
		steps = append(steps, remove(objectReference{Name: storage.ClaimName, UID: storage.ClaimUID}, &corev1.PersistentVolumeClaim{}, metav1.DeletePropagationForeground))
	}
	return kit.Run(ctx, append(steps,
		func(ctx context.Context) error { return d.awaitVolumesDeleted(ctx, record) },
		remove(record.WarmPool, &extv1beta1.SandboxWarmPool{}, metav1.DeletePropagationForeground),
		remove(record.Template, &extv1beta1.SandboxTemplate{}, metav1.DeletePropagationForeground),
		remove(record.Anchor, &corev1.ConfigMap{}, metav1.DeletePropagationForeground),
	)...)
}

// awaitVolumesDeleted waits for the dynamic provisioner, which owns the
// backing volume: its finalizers are never bypassed. Provisioning may race
// cancellation, so a volume bound after the last claim read also blocks.
func (d *Lifecycle) awaitVolumesDeleted(ctx context.Context, record *journalRecord) error {
	if storage := record.Storage; storage != nil && storage.VolumeName != "" {
		volume := &corev1.PersistentVolume{}
		found, err := kit.Find(ctx, d.Client, types.NamespacedName{Name: storage.VolumeName}, volume)
		if err != nil {
			return err
		}
		if found && volume.UID != storage.VolumeUID {
			return sdk.ErrStaleIdentity
		}
		if found {
			return kit.ErrPending
		}
	}
	if record.Volume == nil {
		return nil
	}
	volumes := &corev1.PersistentVolumeList{}
	if err := d.Client.List(ctx, volumes); err != nil {
		return err
	}
	for _, volume := range volumes.Items {
		if ref := volume.Spec.ClaimRef; ref != nil && ref.Namespace == record.Namespace && ref.Name == record.claimName() {
			return kit.ErrPending
		}
	}
	return nil
}

// A stopped journal is insufficient authority to delete live native objects.
// Recheck every recorded identity and the exact producer's stop proof before
// the first cleanup mutation; retries allow prior deletion.
func (d *Lifecycle) verifyCleanupDescendants(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	for _, native := range natives(cm, record) {
		if _, err := d.exact(ctx, record, *native.ref, kit.Empty(native.desired)); err != nil {
			return err
		}
	}
	sb := &sandboxv1beta1.Sandbox{}
	if found, err := d.exact(ctx, record, record.sandboxReference(), sb); err != nil || found {
		if err != nil {
			return err
		}
		return d.confirmSuspended(ctx, record, sb)
	}
	// A missing Sandbox cannot hide a process whose owner metadata disappeared.
	if record.Pod != nil {
		if _, err := d.journaledPod(ctx, record); !apierrors.IsNotFound(err) {
			return runningUnless(err)
		}
	}
	// Its deterministic name also fences materialization that appeared before
	// its Sandbox or Pod UID was ever committed.
	ref := record.sandboxReference()
	_, err := d.pod(ctx, record, &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Namespace: record.Namespace, Name: ref.Name, UID: ref.UID}})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return runningUnless(err)
}

func (d *Lifecycle) captureCleanupStorage(ctx context.Context, record *journalRecord) error {
	if record.Volume == nil {
		return nil
	}
	claim := &corev1.PersistentVolumeClaim{}
	if found, err := kit.Find(ctx, d.Client, record.key(record.claimName()), claim); !found {
		return err
	}
	if record.Storage == nil {
		owner := metav1.GetControllerOf(claim)
		if record.Sandbox.UID == "" || owner == nil || owner.UID != record.Sandbox.UID || owner.Kind != "Sandbox" || owner.Name != record.Sandbox.Name {
			return fmt.Errorf("cleanup PVC does not belong to the exact Sandbox")
		}
		record.Storage = &storageIdentity{ClaimName: claim.Name, ClaimUID: claim.UID}
	}
	if record.Storage.ClaimUID != claim.UID {
		return sdk.ErrStaleIdentity
	}
	if claim.Spec.VolumeName == "" {
		return nil
	}
	volume := &corev1.PersistentVolume{}
	if err := d.Client.Get(ctx, types.NamespacedName{Name: claim.Spec.VolumeName}, volume); err != nil {
		return err
	}
	storage := record.Storage
	if volume.Spec.ClaimRef == nil || volume.Spec.ClaimRef.UID != claim.UID || storage.VolumeUID != "" && (storage.VolumeUID != volume.UID || storage.VolumeName != volume.Name) {
		return sdk.ErrStaleIdentity
	}
	storage.VolumeName, storage.VolumeUID = volume.Name, volume.UID
	return nil
}

// removeUnmaterialized deletes the producers of a request retired before
// native materialization, before its successor gets new native names. The old
// stopped tombstone still retains every attempted identity.
func (d *Lifecycle) removeUnmaterialized(ctx context.Context, record *journalRecord) error {
	if err := d.verifyUnmaterialized(ctx, record); err != nil {
		return err
	}
	return d.deleteNative(ctx, record, metav1.DeletePropagationForeground)
}

// exact reads a recorded object and requires its recorded lifetime.
func (d *Lifecycle) exact(ctx context.Context, record *journalRecord, ref objectReference, object client.Object) (bool, error) {
	found, err := kit.Find(ctx, d.Client, record.key(ref.Name), object)
	switch {
	case err != nil:
		return false, err
	case !found && ref.UID == "" && ref.CreateIssued:
		return false, fmt.Errorf("native creation outcome is unresolved")
	case found && (ref.UID == "" || object.GetUID() != ref.UID):
		return false, sdk.ErrStaleIdentity
	default:
		return found, nil
	}
}

func (d *Lifecycle) deleteObject(ctx context.Context, record *journalRecord, ref objectReference, object client.Object, propagation metav1.DeletionPropagation) error {
	if found, err := d.exact(ctx, record, ref, object); !found {
		return err
	}
	return d.deleteExact(ctx, object, propagation)
}

// deleteExact deletes one observed object version and waits for its absence.
func (d *Lifecycle) deleteExact(ctx context.Context, object client.Object, propagation metav1.DeletionPropagation) error {
	if object.GetDeletionTimestamp() == nil {
		uid, version := object.GetUID(), object.GetResourceVersion()
		if err := client.IgnoreNotFound(d.Client.Delete(ctx, object, client.Preconditions{UID: &uid, ResourceVersion: &version}, client.PropagationPolicy(propagation))); err != nil {
			return err
		}
	}
	return kit.ErrPending
}
