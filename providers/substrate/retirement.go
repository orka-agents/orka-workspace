package substrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// verifyRetiringWorker proves a live fenced worker is this instance's private,
// single-Actor worker and hosts no other Actor before its Pod is terminated.
// DrainWorker needs global ownership and is not used: deleting the exact
// private Pod and pool terminates the sandbox, and exact Pod UID absence is
// the termination proof.
func (d *Lifecycle) verifyRetiringWorker(ctx context.Context, record *journalRecord, fence *workerFence) error {
	if fence == nil {
		return fmt.Errorf("native worker fence is missing")
	}
	worker, err := d.control.GetWorker(ctx, &pb.GetWorkerRequest{Worker: &pb.ObjectRef{Name: fence.Name}})
	if err != nil {
		return err
	}
	if worker.GetMetadata().GetUid() != fence.UID || placementOf(worker) != fence.placement {
		return sdk.ErrStaleIdentity
	}
	if err := verifySingleActorWorkerShape(record, worker, true); err != nil {
		return err
	}
	pod, err := d.workerPod(ctx, fence.placement, workerLabels(record), record.ChallengeSHA256 != "")
	if err != nil {
		return err
	}
	if pod == nil {
		return sdk.ErrStaleIdentity
	}
	return d.verifyWorkerExclusive(ctx, record, fence.Name, false)
}

// workerAbsent reports that a worker's exact Pod lifetime has ended.
func (d *Lifecycle) workerAbsent(ctx context.Context, at placement) (bool, error) {
	pod := &corev1.Pod{}
	found, err := kit.Find(ctx, d.Client, at.key(), pod)
	return err == nil && (!found || string(pod.UID) != at.PodUID), err
}

// Native scheduling cannot pin a Pod UID atomically with Resume. Keep startup
// bound to the original worker, but permit exact authorized retirement of a
// replacement in this instance's independently owned private pool.
func (d *Lifecycle) captureRetirementWorker(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, actor *pb.Actor) error {
	assignment := actor.GetStatus().GetWorkerAssignment()
	if assignment == nil {
		return nil
	}
	at := assignedPlacement(assignment)
	for _, fence := range record.fences() {
		if fence.placement == at {
			return nil
		}
	}
	if record.Worker != nil {
		absent, err := d.workerAbsent(ctx, record.Worker.placement)
		if err != nil {
			return err
		}
		if !absent {
			return sdk.ErrStaleIdentity
		}
	}
	pool, err := d.runtimePool(ctx, record)
	if err != nil {
		return err
	}
	if pool == nil || record.RuntimePool.UID == "" || at.Namespace != record.Placement.Namespace || at.Pool != record.RuntimePool.Name || at.PodUID == "" || at.Pod == "" {
		return sdk.ErrStaleIdentity
	}
	absent, err := d.workerAbsent(ctx, at)
	if err != nil {
		return err
	}
	// An already absent Pod is retirement evidence by its UID alone; it can
	// never become startup evidence.
	worker := newFence(record, at, "", 0)
	if !absent {
		if worker, err = d.worker(ctx, record, actor); err != nil {
			return err
		}
	}
	switch {
	case record.Worker == nil:
		record.Worker = worker
	case len(record.RetirementWorkers) == maxRetirementWorkers:
		return fmt.Errorf("native replacement retirement evidence exceeded bound")
	default:
		record.RetirementWorkers = append(record.RetirementWorkers, *worker)
	}
	return d.Save(ctx, cm, record)
}

// stop terminates the exact workers and private pool, deletes the Actor once
// its process is proven absent, and publishes the stopped tombstone.
func (d *Lifecycle) stop(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	actor, err := d.actor(ctx, record)
	if err != nil {
		return err
	}
	if actor == nil && record.Actor.UID == "" && record.Actor.CreateIssued {
		return fmt.Errorf("native Actor creation outcome is unresolved; preserving the journal")
	}
	if actor != nil {
		if record.Actor.UID == "" {
			record.Actor.UID = actor.GetMetadata().GetUid()
			if err := d.Save(ctx, cm, record); err != nil {
				return err
			}
		}
		if err := d.captureRetirementWorker(ctx, cm, record, actor); err != nil {
			return err
		}
	}
	if err := d.terminateWorkers(ctx, cm, record); err != nil {
		return err
	}
	if !record.WorkloadAbsent {
		record.WorkloadAbsent = true
		stamp(&record.Timing.WorkerAbsentAt)
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	if actor != nil {
		return d.deleteActor(ctx, cm, record, actor)
	}
	return d.publishStopped(ctx, cm, record)
}

func (d *Lifecycle) terminateWorkers(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	var live []workerFence
	for _, fence := range record.fences() {
		absent, err := d.workerAbsent(ctx, fence.placement)
		if err != nil {
			return err
		}
		if absent {
			continue
		}
		if err := d.verifyRetiringWorker(ctx, record, &fence); err != nil {
			return err
		}
		live = append(live, fence)
	}
	poolErr := d.deleteRuntimePool(ctx, cm, record)
	if kit.Settled(poolErr) != nil {
		return poolErr
	}
	for _, fence := range live {
		pod, err := d.workerPod(ctx, fence.placement, workerLabels(record), true)
		if err != nil {
			return err
		}
		if pod == nil || pod.DeletionTimestamp != nil {
			continue
		}
		if err := client.IgnoreNotFound(d.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}, client.GracePeriodSeconds(10))); err != nil {
			return err
		}
	}
	if len(live) != 0 || poolErr != nil {
		return kit.ErrPending
	}
	if record.BootRequested && record.Worker == nil {
		return fmt.Errorf("native boot has no independent exact worker termination proof")
	}
	return nil
}

// deleteActor removes the Actor in any state; the UID precondition keeps a
// recreated Actor under the same name out of reach.
func (d *Lifecycle) deleteActor(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, actor *pb.Actor) error {
	if !record.DeleteIssued {
		record.DeleteIssued = true
		stamp(&record.Timing.ActorDeleteIssuedAt)
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	if _, err := optional(d.control.DeleteActor(ctx, &pb.DeleteActorRequest{Actor: actorRef(record), Options: &pb.DeleteOptions{Uid: actor.GetMetadata().GetUid()}})); err != nil {
		return err
	}
	return kit.ErrPending
}

func (d *Lifecycle) publishStopped(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	first := record.Observation.State != sdk.AllocationStopped && record.Timing.StoppedAt == nil
	record.Observation.State, record.Observation.Startup = sdk.AllocationStopped, nil
	if first {
		stamp(&record.Timing.StoppedAt)
	}
	if record.Operation == kit.OperationSuspend {
		// Fails closed on a suspension without a verified Data Tag.
		if err := d.verifyCheckpoint(ctx, record.Checkpoint); err != nil {
			return err
		}
		data, err := json.Marshal(record.Checkpoint)
		if err != nil {
			return err
		}
		record.Observation.RetainedData = &sdk.RetainedDataReference{ID: record.Checkpoint.Tag.Name, SourceInstance: record.Observation.Identity, ProofSHA256: kit.Digest(data)}
	}
	if err := d.Save(ctx, cm, record); err != nil {
		return err
	}
	if first {
		// Best-effort structured timing log; a crash after the save may omit it.
		logRuntimeStopped(ctx, record)
	}
	return nil
}

// latestSnapshot returns the Actor's highest-generation snapshot.
func latestSnapshot(actor *pb.Actor) *pb.Snapshot {
	var latest *pb.Snapshot
	for _, snapshot := range actor.GetStatus().GetSnapshots() {
		if latest == nil || snapshot.GetGeneration() > latest.GetGeneration() {
			latest = snapshot
		}
	}
	return latest
}

// snapshotDigest pins a snapshot's immutable identity. Locality is a node
// cache binding that detach or revert clears, so it is excluded.
func snapshotDigest(snapshot *pb.Snapshot) string {
	if snapshot == nil {
		return ""
	}
	stable := proto.CloneOf(snapshot)
	stable.Locality = ""
	hash, err := protoDigest(stable)
	if err != nil {
		return ""
	}
	return hash
}

func protoDigest(message proto.Message) (string, error) {
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
	return kit.Digest(data), err
}

func snapshotURI(snapshot *pb.Snapshot) string {
	return snapshot.GetDurableSnapshot().GetObject().GetSnapshotUri()
}

func durable(snapshot *pb.Snapshot) bool {
	return snapshot.GetDurableSnapshot().GetState() == pb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
}

// completedDataSnapshot accepts only a completed, durable, data-only snapshot.
func completedDataSnapshot(snapshot *pb.Snapshot, owner pb.SnapshotOwner) bool {
	return snapshot.GetOwner() == owner && snapshot.GetFidelity() == pb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES && durable(snapshot) && snapshotURI(snapshot) != ""
}

func identified(snapshot *pb.Snapshot) bool {
	return snapshot.GetUuid() != "" && snapshot.GetGeneration() >= 1
}

// tagDigest pins a completed data-only Tag. v1 Tags report the template the
// snapshot was captured under but not their source Actor UID.
func tagDigest(tag *pb.Tag) (string, error) {
	meta, snapshot := tag.GetMetadata(), tag.GetStatus().GetSnapshot()
	if meta.GetUid() == "" || tag.GetScope() != pb.TagScope_TAG_SCOPE_ATESPACE || tag.GetStatus().GetActorTemplateUid() == "" || !identified(snapshot) || !completedDataSnapshot(snapshot, pb.SnapshotOwner_SNAPSHOT_OWNER_TAG) {
		return "", fmt.Errorf("native Tag has no complete immutable data-only provenance")
	}
	stable := proto.CloneOf(tag.GetStatus())
	stable.Snapshot.Locality = ""
	return protoDigest(&pb.Tag{Metadata: &pb.ResourceMetadata{Atespace: meta.GetAtespace(), Name: meta.GetName(), Uid: meta.GetUid()}, Scope: tag.GetScope(), SourceActor: tag.GetSourceActor(), Status: stable})
}

func (d *Lifecycle) verifyCheckpoint(ctx context.Context, checkpoint *checkpointRecord) error {
	if checkpoint == nil || !kit.Present(checkpoint.Tag.UID, checkpoint.Tag.Digest, checkpoint.SourceUID, checkpoint.SnapshotURI) {
		return fmt.Errorf("native checkpoint record is incomplete")
	}
	tag, err := d.control.GetTag(ctx, &pb.GetTagRequest{Tag: &pb.ObjectRef{Atespace: checkpoint.Atespace, Name: checkpoint.Tag.Name}})
	if err != nil {
		return err
	}
	hash, err := tagDigest(tag)
	if err != nil {
		return err
	}
	snapshot := tag.GetStatus().GetSnapshot()
	runtime, err := checkpointSandboxRuntime(snapshot)
	if err != nil {
		return err
	}
	// A checkpoint recorded before runtime stamping carries none; its Tag
	// digest already pins the snapshot, including any runtime stamp.
	if checkpoint.SandboxRuntime != nil && (runtime == nil || *runtime != *checkpoint.SandboxRuntime) {
		return sdk.ErrStaleIdentity
	}
	meta, source := tag.GetMetadata(), &pb.ObjectRef{Atespace: checkpoint.Atespace, Name: checkpoint.SourceName}
	named := nativeReference{Name: meta.GetName(), UID: meta.GetUid(), Digest: hash, CreateIssued: checkpoint.Tag.CreateIssued}
	if named != checkpoint.Tag || meta.GetAtespace() != checkpoint.Atespace || !proto.Equal(tag.GetSourceActor(), source) || tag.GetStatus().GetActorTemplateUid() != checkpoint.Template.UID || snapshotURI(snapshot) != checkpoint.SnapshotURI {
		return sdk.ErrStaleIdentity
	}
	return d.verifyTemplate(ctx, checkpoint.Atespace, checkpoint.Template)
}

// SuspendInstance implements sdk.SuspensionController. The suspension starts
// when SuspendActor is issued and the Actor acts on it. The optimistic
// journal write makes the deadline check and the record that it started one
// atomic update.
func (d *Lifecycle) SuspendInstance(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity, notAfter *metav1.Time) (sdk.AllocationObservation, error) {
	return d.Revisit(ctx, key, identity, func(cm *corev1.ConfigMap, record *journalRecord) error {
		if record.Failure != "" {
			return fmt.Errorf("a failed native instance has no data to suspend; Stop retires it")
		}
		// Past the authorization's deadline one that has not started never
		// starts. This precedes suspension-only checks, which must not block
		// the caller's fallback Stop.
		if sdk.SuspendDeadlineExceeded(notAfter, time.Now()) {
			if started, err := d.suspensionStarted(ctx, record); err != nil {
				return err
			} else if !started {
				return sdk.ErrSuspendDeadlineExceeded
			}
		}
		switch {
		case record.Operation == kit.OperationSuspend:
			if err := d.reserveSuspended(ctx, record); err != nil {
				return err
			}
			if record.Observation.State == sdk.AllocationStopped {
				return d.verifyCheckpoint(ctx, record.Checkpoint)
			}
		case !record.SuspendEnabled || record.Operation != kit.OperationEnsure:
			return fmt.Errorf("native suspension is unsupported or already retired")
		}
		if err := d.Require(ctx, cm, record); err != nil {
			return err
		}
		if record.Operation != kit.OperationSuspend {
			if err := d.beginSuspension(ctx, cm, record); err != nil {
				return err
			}
		}
		if record.Pending != nil {
			// A lost capture source can never finish; the failed instance then
			// retires through the exact Stop path.
			if err := d.capture(ctx, cm, record, notAfter); err != nil {
				return d.FailLost(ctx, cm, record, err)
			}
		}
		return d.stop(ctx, cm, record)
	})
}

func (d *Lifecycle) beginSuspension(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	if record.ChallengeSHA256 == "" || record.Worker == nil {
		return fmt.Errorf("native suspension requires the exact process and worker identities")
	}
	actor, err := d.actor(ctx, record)
	if err != nil {
		return err
	}
	if !running(actor) {
		return fmt.Errorf("native checkpoint requires the admitted running Actor")
	}
	if err := d.reserveSuspended(ctx, record); err != nil {
		return err
	}
	name := "orka-data-" + kit.RandomID()
	record.Pending = &checkpointIntent{Name: name, Tag: nativeReference{Name: name}, PriorGeneration: actor.GetStatus().GetLastAssignedGeneration(), PriorSnapshotDigest: snapshotDigest(latestSnapshot(actor))}
	return d.journalRetirement(ctx, cm, record, kit.OperationSuspend)
}

// suspensionStarted reports whether this instance's journaled suspension
// started. An issuance the Actor still runs past was never acted on: its
// outcome is unresolved and is never replayed, so it cannot finish either.
// Any other Actor state, including its loss, is left to capture.
func (d *Lifecycle) suspensionStarted(ctx context.Context, record *journalRecord) (bool, error) {
	if record.Operation != kit.OperationSuspend || record.Pending == nil {
		return record.Operation == kit.OperationSuspend, nil
	}
	if !record.Pending.SuspendIssued {
		return false, nil
	}
	actor, err := d.actor(ctx, record)
	return err == nil && !running(actor), err
}

// capture suspends the Actor once, then copies its new data-only snapshot to
// an immutable Tag and registers that checkpoint.
func (d *Lifecycle) capture(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, notAfter *metav1.Time) error {
	actor, err := d.actor(ctx, record)
	if err != nil {
		return err
	}
	state := actor.GetStatus().GetState()
	switch {
	case actor == nil && record.Actor.UID != "":
		return lost(record, nativeActorDisappeared)
	case state == pb.ActorState_ACTOR_STATE_CRASHED:
		return lost(record, nativeActorStopped)
	case actor == nil || record.Worker == nil || actor.GetActorTemplate().GetName() != record.Template.Name:
		return fmt.Errorf("native checkpoint lost its source lifetime or template")
	}
	// The template is immutable and pinned by UID; its snapshots are data-only.
	if err := d.verifyTemplate(ctx, record.Atespace, record.Template); err != nil {
		return err
	}
	switch {
	case !record.Pending.SuspendIssued:
		return d.issueSuspend(ctx, cm, record, actor, notAfter)
	case state == pb.ActorState_ACTOR_STATE_SUSPENDING:
		return kit.ErrPending
	case state != pb.ActorState_ACTOR_STATE_SUSPENDED:
		return fmt.Errorf("native suspension outcome is unresolved for Actor state %s after request issuance; refusing replay", state)
	}
	if err := d.pinSource(ctx, cm, record, actor); err != nil {
		return err
	}
	tag, err := d.ensureTag(ctx, cm, record)
	if err != nil {
		return err
	}
	return d.completeCheckpoint(ctx, cm, record, tag)
}

func (d *Lifecycle) issueSuspend(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, actor *pb.Actor, notAfter *metav1.Time) error {
	if !running(actor) {
		return fmt.Errorf("native Actor stopped before checkpoint intent was issued")
	}
	if err := d.verifyRetiringWorker(ctx, record, record.Worker); err != nil {
		return err
	}
	// Recheck after the verification calls.
	if sdk.SuspendDeadlineExceeded(notAfter, time.Now()) {
		return sdk.ErrSuspendDeadlineExceeded
	}
	record.Pending.SuspendIssued = true
	stamp(&record.Timing.SuspendIssuedAt)
	if err := d.Save(ctx, cm, record); err != nil {
		return err
	}
	// The journal write can consume the rest of the window, so check once more
	// with nothing but the RPC left. Withdraw the issuance marker to keep the
	// unissued intent abandonable. If that write fails, the marker records an
	// issuance the Actor never acted on, which suspensionStarted also abandons.
	if sdk.SuspendDeadlineExceeded(notAfter, time.Now()) {
		record.Pending.SuspendIssued = false
		return errors.Join(sdk.ErrSuspendDeadlineExceeded, d.Save(ctx, cm, record))
	}
	// Synchronous durability returns only after the snapshot is uploaded, so
	// CreateTag copies it without changing the Actor.
	if _, err := d.control.SuspendActor(ctx, &pb.SuspendActorRequest{Actor: actorRef(record), Options: &pb.SuspendOptions{Mode: pb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}}); err != nil {
		return err
	}
	return kit.ErrPending
}

// pinSource records the one new snapshot this suspension produced.
func (d *Lifecycle) pinSource(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, actor *pb.Actor) error {
	operation, snapshot, version := record.Pending, latestSnapshot(actor), actor.GetMetadata().GetVersion()
	hash := snapshotDigest(snapshot)
	if !identified(snapshot) || !completedDataSnapshot(snapshot, pb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR) || snapshot.GetActorTemplateUid() != record.Template.UID || snapshot.GetGeneration() <= operation.PriorGeneration || hash == operation.PriorSnapshotDigest {
		return fmt.Errorf("native suspension exposed no new completed data-only snapshot under the recorded template")
	}
	if operation.SourceSnapshotDigest == "" {
		operation.SourceSnapshotDigest, operation.SourceVersion = hash, version
		stamp(&record.Timing.SuspendedObservedAt)
		return d.Save(ctx, cm, record)
	}
	if hash != operation.SourceSnapshotDigest || version != operation.SourceVersion {
		return fmt.Errorf("native source changed during Tag capture")
	}
	return nil
}

func (d *Lifecycle) ensureTag(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) (*pb.Tag, error) {
	ref := &record.Pending.Tag
	tag, err := optional(d.control.GetTag(ctx, &pb.GetTagRequest{Tag: &pb.ObjectRef{Atespace: record.Atespace, Name: ref.Name}}))
	if err != nil {
		return nil, err
	}
	if tag == nil {
		if ref.UID != "" {
			return nil, sdk.ErrStaleIdentity
		}
		if err := d.markIssued(ctx, cm, record, ref); err != nil {
			return nil, err
		}
		tag, err = d.control.CreateTag(ctx, &pb.CreateTagRequest{Tag: &pb.Tag{Metadata: &pb.ResourceMetadata{Atespace: record.Atespace, Name: ref.Name}, Scope: pb.TagScope_TAG_SCOPE_ATESPACE, SourceActor: actorRef(record)}})
		if status.Code(err) == codes.AlreadyExists {
			return nil, kit.ErrPending
		}
		if err != nil {
			return nil, err
		}
	}
	meta := tag.GetMetadata()
	if !ref.admits(meta.GetUid()) || meta.GetAtespace() != record.Atespace || meta.GetName() != ref.Name || !proto.Equal(tag.GetSourceActor(), actorRef(record)) || tag.GetScope() != pb.TagScope_TAG_SCOPE_ATESPACE {
		return nil, sdk.ErrStaleIdentity
	}
	if ref.UID == "" {
		ref.UID = meta.GetUid()
		if err := d.Save(ctx, cm, record); err != nil {
			return nil, err
		}
	}
	if !durable(tag.GetStatus().GetSnapshot()) {
		return nil, kit.ErrPending
	}
	return tag, nil
}

func (d *Lifecycle) completeCheckpoint(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, tag *pb.Tag) error {
	operation, snapshot := record.Pending, tag.GetStatus().GetSnapshot()
	if tag.GetStatus().GetActorTemplateUid() != record.Template.UID {
		return fmt.Errorf("native Tag has incorrect template provenance")
	}
	hash, err := tagDigest(tag)
	if err != nil {
		return err
	}
	// Before/after fence: the same Actor at the same version still holds the
	// same snapshot, so the Tag copied exactly this capture.
	current, err := d.actor(ctx, record)
	if err != nil {
		return err
	}
	if current == nil || current.GetMetadata().GetVersion() != operation.SourceVersion || current.GetStatus().GetState() != pb.ActorState_ACTOR_STATE_SUSPENDED || snapshotDigest(latestSnapshot(current)) != operation.SourceSnapshotDigest {
		return fmt.Errorf("native source changed during immutable Tag copy")
	}
	runtime, err := checkpointSandboxRuntime(snapshot)
	if err != nil {
		return err
	}
	operation.Tag.Digest = hash
	completed := milestone()
	checkpoint := &checkpointRecord{
		Tag: operation.Tag, Atespace: record.Atespace, SourceName: record.Actor.Name, SourceUID: record.Actor.UID, Template: record.Template,
		SnapshotURI: snapshotURI(snapshot), CreatedAt: metav1.Time{Time: completed.Time}, SandboxRuntime: runtime,
	}
	reference, recovered, err := d.registerCheckpoint(ctx, record, checkpoint)
	if err != nil {
		return err
	}
	record.Checkpoint, record.CheckpointCatalog, record.Pending = checkpoint, reference, nil
	// CreatedAt keeps seconds only; this copy keeps the same instant precisely.
	// A recovered checkpoint keeps the catalog's earlier CreatedAt, so this
	// pass's time is not its completion; the timing log falls back to CreatedAt.
	if !recovered {
		record.Timing.TagCompletedAt = completed
	}
	return d.Save(ctx, cm, record)
}

func deletedDisposition(data bool) *api.ExecutionWorkspaceDisposition {
	outcome := api.DispositionNotApplicable
	if data {
		outcome = api.DispositionDeleted
	}
	return &api.ExecutionWorkspaceDisposition{
		Compute: api.DispositionDeleted, ProviderResources: api.DispositionDeleted, WorkspaceData: outcome, Checkpoints: outcome,
		AccessCredentials: api.DispositionNotApplicable, EphemeralSecrets: api.DispositionNotApplicable, PersistentVolumes: api.DispositionNotApplicable,
	}
}

// DeleteAllocation implements sdk.Lifecycle.
func (d *Lifecycle) DeleteAllocation(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity, policy api.ExecutionWorkspaceDeletionPolicy) (sdk.AllocationObservation, error) {
	return d.Revisit(ctx, key, identity, func(cm *corev1.ConfigMap, record *journalRecord) error {
		if err := record.AcceptsPolicy(policy); err != nil || record.Observation.State == sdk.AllocationDeleted {
			return err
		}
		if !kit.AllDelete(policy) {
			return fmt.Errorf("native runtime currently requires delete policy")
		}
		if err := d.Require(ctx, cm, record); err != nil {
			return err
		}
		if record.Operation != kit.OperationDelete {
			record.Operation, record.DeletionPolicy = kit.OperationDelete, &policy
			if err := d.Save(ctx, cm, record); err != nil {
				return err
			}
		}
		for sequence := int64(1); sequence < record.Request.Sequence; sequence++ {
			historyCM, history, err := d.ReadAt(ctx, key, d.HistoryKey(key, sequence), nil)
			if err != nil {
				return err
			}
			if err := d.cleanupRecord(ctx, cm, historyCM, history); err != nil {
				return err
			}
		}
		if err := d.cleanupRecord(ctx, cm, cm, record); err != nil {
			return err
		}
		if err := d.releaseSuspended(ctx, record); err != nil {
			return err
		}
		record.SuspendedReservation = false
		record.Deleted(deletedDisposition(record.SuspendEnabled))
		return d.Save(ctx, cm, record)
	})
}

// cleanupRecord deletes everything one sequence created that nothing else
// still references. The anchor names the current journal, whichever sequence
// created it; cm holds the record itself.
func (d *Lifecycle) cleanupRecord(ctx context.Context, current, cm *corev1.ConfigMap, record *journalRecord) error {
	if actor, err := d.actor(ctx, record); err != nil {
		return err
	} else if actor != nil {
		return sdk.ErrInstanceRunning
	}
	return kit.Run(ctx,
		func(ctx context.Context) error { return d.releaseArtifacts(ctx, record) },
		func(ctx context.Context) error { return d.cleanupTags(ctx, cm, record) },
		func(ctx context.Context) error { return d.cleanupTemplate(ctx, cm, record) },
		func(ctx context.Context) error { return d.cleanupAnchor(ctx, current, cm, record) },
	)
}

func (d *Lifecycle) cleanupTags(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	for _, checkpoint := range []*checkpointRecord{record.Checkpoint, record.InheritedCheckpoint} {
		if checkpoint == nil {
			continue
		}
		referenced, err := d.catalogReferenced(ctx, record.Request.Key.Namespace, checkpoint.Atespace, checkpoint.Tag.UID, tagReference, "")
		if err != nil {
			return err
		}
		if referenced {
			continue
		}
		if err := d.retireTag(ctx, checkpoint.Atespace, checkpoint.Tag); err != nil {
			return err
		}
	}
	if record.Pending == nil || !record.Pending.Tag.CreateIssued {
		return nil
	}
	err := d.recoverIssued(ctx, cm, record, "Tag", &record.Pending.Tag, func() (string, bool, error) {
		tag, err := optional(d.control.GetTag(ctx, &pb.GetTagRequest{Tag: &pb.ObjectRef{Atespace: record.Atespace, Name: record.Pending.Name}}))
		return tag.GetMetadata().GetUid(), tag != nil, err
	})
	if err != nil {
		return err
	}
	return d.retireTag(ctx, record.Atespace, record.Pending.Tag)
}

// recoverIssued resolves a create whose response or UID save was lost, so
// cancellation deletes that exact lifetime. read reports its UID if it exists.
func (d *Lifecycle) recoverIssued(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, kind string, ref *nativeReference, read func() (uid string, found bool, err error)) error {
	if ref.UID != "" {
		return nil
	}
	uid, found, err := read()
	switch {
	case err != nil:
		return err
	case !found:
		return fmt.Errorf("native %s creation outcome is unresolved", kind)
	case uid == "":
		return sdk.ErrStaleIdentity
	}
	ref.UID = uid
	return d.Save(ctx, cm, record)
}

func (d *Lifecycle) cleanupTemplate(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	if !record.Template.CreateIssued {
		return nil
	}
	err := d.recoverIssued(ctx, cm, record, "template", &record.Template, func() (string, bool, error) {
		template, err := optional(d.template(ctx, record.Atespace, record.Template.Name))
		if err != nil || template == nil {
			return "", false, err
		}
		hash, err := templateDigest(template)
		if err == nil && hash != record.Template.Digest {
			err = sdk.ErrStaleIdentity
		}
		return template.GetMetadata().GetUid(), true, err
	})
	if err != nil {
		return err
	}
	referenced, err := d.catalogReferenced(ctx, record.Request.Key.Namespace, record.Atespace, record.Template.UID, templateReference, "")
	if err != nil || referenced {
		return err
	}
	return d.retireTemplate(ctx, record.Atespace, record.Template)
}

func (d *Lifecycle) cleanupAnchor(ctx context.Context, current, cm *corev1.ConfigMap, record *journalRecord) error {
	if !record.Anchor.CreateIssued {
		return nil
	}
	anchor, err := d.anchor(ctx, current, record)
	if err != nil {
		return err
	}
	if err := d.recoverIssued(ctx, cm, record, "infrastructure", &record.Anchor, func() (string, bool, error) {
		if anchor == nil {
			return "", false, nil
		}
		return string(anchor.UID), true, nil
	}); err != nil || anchor == nil {
		return err
	}
	if err := client.IgnoreNotFound(d.Client.Delete(ctx, anchor, client.Preconditions{UID: &anchor.UID})); err != nil {
		return err
	}
	return kit.ErrPending
}
