package substrate

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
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
)

// defaultNativeBootTimeout matches the in-tree recovery window: the larger
// of three claim timeouts (2m each) and six minutes.
const defaultNativeBootTimeout = 6 * time.Minute

const (
	nativeActorDisappeared = "the recorded native Actor disappeared; retained checkpoints are available for explicit recovery, but uncertain work is never replayed"
	nativeActorStopped     = "the native Actor stopped outside the recorded lifecycle; admission is closed and uncertain work is never replayed"
)

// EnsureAllocation implements sdk.Lifecycle.
func (d *Lifecycle) EnsureAllocation(ctx context.Context, request sdk.WorkloadRequest) (sdk.AllocationObservation, error) {
	if err := validateRequest(request); err != nil {
		return sdk.AllocationObservation{}, err
	}
	if err := d.config.admitEgressCredentials(request); err != nil {
		return sdk.AllocationObservation{}, errors.Join(err, d.RevokeWithdrawn(ctx, request.Key))
	}
	if d.control == nil || d.endpoint() == "" {
		return sdk.AllocationObservation{}, fmt.Errorf("native control and router-based Actor routing are required")
	}
	return d.Ensure(ctx, request, kit.Allocation[*journalRecord]{
		Admit: func(*journalRecord) error { return d.admitted(ctx, request) },
		First: func() (*journalRecord, error) {
			record := newRecord(request)
			if err := d.resolveProfile(ctx, record); err != nil {
				return nil, err
			}
			if slices.Contains(request.Runtime.RequiredFeatures, api.WorkspaceFeatureSuspend) && !record.SuspendEnabled {
				return nil, fmt.Errorf("suspend feature requires a data-only profile")
			}
			return record, nil
		},
		Next: func(_ *corev1.ConfigMap, previous *journalRecord) (*journalRecord, error) {
			return d.succeed(ctx, previous, request)
		},
		Converge: func(cm *corev1.ConfigMap, record *journalRecord) error { return d.converge(ctx, cm, record) },
	})
}

func (d *Lifecycle) admitted(ctx context.Context, request sdk.WorkloadRequest) error {
	_, err := kit.Admitted(ctx, d.Client, ControllerName, request)
	return err
}

// succeed derives a cold boot from a proven retired predecessor, on its
// retained data when it has any.
func (d *Lifecycle) succeed(ctx context.Context, previous *journalRecord, request sdk.WorkloadRequest) (*journalRecord, error) {
	if previous.SuspendEnabled && previous.Checkpoint == nil {
		return nil, fmt.Errorf("cold resume requires verified retained data")
	}
	if previous.Checkpoint != nil {
		if err := d.reserveSuspended(ctx, previous); err != nil {
			return nil, err
		}
		if err := d.verifyCheckpoint(ctx, previous.Checkpoint); err != nil {
			return nil, err
		}
	}
	if actor, err := d.actor(ctx, previous); err != nil {
		return nil, err
	} else if actor != nil {
		return nil, sdk.ErrInstanceRunning
	}
	fresh := newRecord(request)
	fresh.Observation.Identity.AllocationID = previous.Observation.Identity.AllocationID
	if err := d.resolveProfile(ctx, fresh); err != nil {
		return nil, err
	}
	fresh.SuspendedReservation = previous.SuspendedReservation || previous.Checkpoint != nil && previous.MaxSuspended != nil
	if !previous.SuspendEnabled {
		return fresh, nil
	}
	if !fresh.SuspendEnabled || !compatibleRestore(previous.TemplateSpec, fresh.TemplateSpec) || previous.Placement != fresh.Placement {
		return nil, fmt.Errorf("native resume changed immutable infrastructure or durable layout")
	}
	// A data-only cold boot may follow the operator pool's current,
	// digest-pinned worker image; nothing else about the worker, nor the
	// operator pool's own labels, may change.
	transition, err := dataResumeRuntimePool(previous.RuntimePoolSpec, fresh.RuntimePoolSpec, metav1.Now())
	if err != nil {
		return nil, err
	}
	if !maps.Equal(operatorPoolLabels(previous), operatorPoolLabels(fresh)) {
		return nil, fmt.Errorf("native resume changed the operator worker pool labels")
	}
	fresh.InheritedCheckpoint, fresh.InheritedCatalog = previous.Checkpoint, previous.CheckpointCatalog
	fresh.CreateTemplate = previous.Checkpoint.Template
	fresh.WorkerImageProvenance, err = inheritWorkerImageProvenance(previous.WorkerImageProvenance, transition)
	return fresh, err
}

func (d *Lifecycle) converge(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	if err := d.verifyBootWindow(ctx, cm, record); err != nil {
		return err
	}
	if err := d.importCheckpoint(ctx, cm, record); err != nil {
		return err
	}
	if err := d.verifyInheritedCheckpoint(ctx, record); err != nil {
		return err
	}
	if err := d.ensureInfrastructure(ctx, cm, record); err != nil {
		return err
	}
	if err := d.ensureNative(ctx, cm, record); err != nil {
		return err
	}
	actor, err := d.actor(ctx, record)
	if err != nil {
		return err
	}
	if !running(actor) {
		return kit.ErrPending
	}
	if err := d.recordProcess(ctx, cm, record, actor); err != nil {
		return err
	}
	observed, err := d.observeReady(ctx, cm, record)
	if err != nil {
		return err
	}
	first := firstReady(record, observed)
	if first {
		stamp(&record.Timing.ReadyAt)
	}
	record.Observation = observed
	if observed.State == sdk.AllocationReady && record.Request.Sequence > 1 {
		if err := d.releaseSuspended(ctx, record); err != nil {
			return err
		}
		record.SuspendedReservation = false
	}
	if err := d.Save(ctx, cm, record); err != nil {
		return err
	}
	if first {
		logRuntimeReady(ctx, record)
	}
	return nil
}

// verifyBootWindow bounds creation and boot until first process evidence.
func (d *Lifecycle) verifyBootWindow(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	if record.ChallengeSHA256 != "" {
		return nil
	}
	if record.StartedAt.IsZero() {
		// A journal written before the boot window starts it now.
		start := milestone()
		record.StartedAt, record.Timing.AllocationStartedAt = metav1.Time{Time: start.Time}, start
		return d.Save(ctx, cm, record)
	}
	if timeout := cmp.Or(d.config.BootTimeout, defaultNativeBootTimeout); time.Since(record.StartedAt.Time) > timeout {
		return lost(record, fmt.Sprintf("native allocation produced no process evidence within %s; the creation intent is preserved for exact cleanup and explicit recovery", timeout))
	}
	return nil
}

// recordProcess fences the running Actor's worker and supervisor process.
func (d *Lifecycle) recordProcess(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, actor *pb.Actor) error {
	worker, err := d.worker(ctx, record, actor)
	if err != nil {
		return err
	}
	if record.Worker == nil {
		record.Worker = worker
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	if *record.Worker != *worker {
		return sdk.ErrStaleIdentity
	}
	if err := d.bindWorker(ctx, record); err != nil {
		return err
	}
	hash, err := d.challenge(ctx, record, actor)
	if err != nil || record.ChallengeSHA256 != "" {
		return err
	}
	record.ChallengeSHA256, record.ChallengeVersion = hash, actor.GetMetadata().GetVersion()
	stamp(&record.Timing.ChallengeObservedAt)
	return d.Save(ctx, cm, record)
}

// ensureNative advances the template, Actor and its single boot.
func (d *Lifecycle) ensureNative(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	if err := d.ensureTemplate(ctx, cm, record); err != nil {
		return err
	}
	actor, err := d.ensureActor(ctx, cm, record)
	if err != nil {
		return err
	}
	if actor.GetActorTemplate().GetName() != record.Template.Name {
		if actor, err = d.rotateActorTemplate(ctx, record, actor); err != nil {
			return err
		}
	}
	if !record.BootRequested {
		return d.boot(ctx, cm, record, actor)
	}
	if err := d.recordRestoreRuntime(ctx, cm, record, actor); err != nil {
		return err
	}
	if actor.GetStatus().GetState() == pb.ActorState_ACTOR_STATE_CRASHED || record.ChallengeSHA256 != "" && !running(actor) {
		return lost(record, cmp.Or(d.restoreRuntimeMismatch(ctx, record, actor), nativeActorStopped))
	}
	return nil
}

func (d *Lifecycle) ensureTemplate(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	template, err := optional(d.template(ctx, record.Atespace, record.Template.Name))
	if err != nil {
		return err
	}
	if template == nil {
		if record.Template.UID != "" {
			return sdk.ErrStaleIdentity
		}
		if err := d.markIssued(ctx, cm, record, &record.Template); err != nil {
			return err
		}
		template, err = d.control.CreateActorTemplate(ctx, &pb.CreateActorTemplateRequest{ActorTemplate: record.TemplateSpec})
		if status.Code(err) == codes.AlreadyExists {
			return kit.ErrPending
		}
		if err != nil {
			return err
		}
	}
	hash, err := templateDigest(template)
	if err != nil {
		return err
	}
	if hash != record.Template.Digest || !record.Template.admits(template.GetMetadata().GetUid()) {
		return sdk.ErrStaleIdentity
	}
	if record.Template.UID == "" {
		record.Template.UID = template.GetMetadata().GetUid()
		if record.CreateTemplate.UID == "" {
			record.CreateTemplate = record.Template
		}
		stamp(&record.Timing.TemplateCreatedAt)
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	for _, ref := range slices.Compact([]nativeReference{record.Template, record.CreateTemplate}) {
		if err := d.verifyTemplate(ctx, record.Atespace, ref); err != nil {
			return err
		}
	}
	return nil
}

// ensureActor creates the suspended Actor at most once and binds its lifetime.
func (d *Lifecycle) ensureActor(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) (*pb.Actor, error) {
	actor, err := d.actor(ctx, record)
	if err != nil {
		return nil, err
	}
	if actor == nil {
		if actor, err = d.createActor(ctx, cm, record); err != nil {
			return nil, err
		}
	}
	if record.Actor.UID != "" {
		return actor, nil
	}
	meta := actor.GetMetadata()
	if meta.GetUid() == "" || meta.GetAtespace() != record.Atespace || meta.GetName() != record.Actor.Name || actor.GetActorTemplate().GetName() != record.CreateTemplate.Name {
		return nil, sdk.ErrStaleIdentity
	}
	if err := verifyCreatedActorSnapshots(record, actor); err != nil {
		return nil, err
	}
	record.Actor.UID = meta.GetUid()
	stamp(&record.Timing.ActorCreatedAt)
	return actor, d.Save(ctx, cm, record)
}

func (d *Lifecycle) createActor(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) (*pb.Actor, error) {
	if record.Actor.UID != "" {
		return nil, lost(record, nativeActorDisappeared)
	}
	if record.Actor.CreateIssued {
		return nil, fmt.Errorf("native Actor creation was already issued without an observed lifetime; uncertain work is never replayed")
	}
	create := &pb.Actor{Metadata: &pb.ResourceMetadata{Atespace: record.Atespace, Name: record.Actor.Name}, ActorTemplate: &pb.ObjectRef{Atespace: record.Atespace, Name: record.CreateTemplate.Name}}
	if source := record.InheritedCheckpoint; source != nil {
		if err := d.verifyCheckpoint(ctx, source); err != nil {
			return nil, err
		}
		create.SourceTag = &pb.ObjectRef{Atespace: source.Atespace, Name: source.Tag.Name}
	}
	if err := d.markIssued(ctx, cm, record, &record.Actor); err != nil {
		return nil, err
	}
	actor, err := d.control.CreateActor(ctx, &pb.CreateActorRequest{Actor: create})
	if status.Code(err) == codes.AlreadyExists {
		return nil, kit.ErrPending
	}
	return actor, err
}

// rotateActorTemplate moves a restored, never-booted Actor from its
// checkpoint's template to this sequence's bootstrap template. The upstream
// UpdateActor checks the observed UID and version; that precondition belongs
// only to this operation, never to Suspend, Resume or Delete.
func (d *Lifecycle) rotateActorTemplate(ctx context.Context, record *journalRecord, actor *pb.Actor) (*pb.Actor, error) {
	if actor.GetStatus().GetState() != pb.ActorState_ACTOR_STATE_SUSPENDED || record.BootRequested {
		return nil, fmt.Errorf("restored native Actor left suspension before bootstrap rotation")
	}
	update := proto.CloneOf(actor)
	update.ActorTemplate = &pb.ObjectRef{Atespace: record.Atespace, Name: record.Template.Name}
	if _, err := d.control.UpdateActor(ctx, &pb.UpdateActorRequest{Actor: update}); err != nil {
		return nil, err
	}
	// Continue in this pass from a fresh, fully verified read. Anything but
	// the exact Actor on the rotated template is left to the next pass.
	rotated, err := d.actor(ctx, record)
	if err == nil && rotated.GetActorTemplate().GetName() != record.Template.Name {
		err = kit.ErrPending
	}
	return rotated, err
}

// boot issues the one Resume of this instance. Its source is fixed by the
// Actor's snapshots: none for a cold boot, or only the inherited data-only Tag
// snapshot. v1 has no boot flag, so that is rechecked before every Resume.
func (d *Lifecycle) boot(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, actor *pb.Actor) error {
	if actor.GetStatus().GetState() != pb.ActorState_ACTOR_STATE_SUSPENDED {
		return fmt.Errorf("native Actor boot changed outside the recorded intent")
	}
	if record.CreateTemplate.Name != record.Template.Name {
		// The template update has no save of its own; the next save in this
		// pass keeps the first time it was observed.
		stamp(&record.Timing.TemplateUpdateObservedAt)
	}
	if err := verifyCreatedActorSnapshots(record, actor); err != nil {
		return err
	}
	// The allowlist is applied before the process can run; DNS and
	// connections for any other name are denied from the first instruction.
	if err := d.ensureEgressPolicy(ctx, cm, record); err != nil {
		return err
	}
	if err := d.prepareWorker(ctx, cm, record); err != nil {
		return err
	}
	record.PreResumeRuntime = d.fencedWorkerRuntime(ctx, record)
	record.BootRequested = true
	// A rejected Resume is reissued later; time the issuance that boots.
	record.Timing.ResumeIssuedAt = milestone()
	if err := d.Save(ctx, cm, record); err != nil {
		return err
	}
	resumed, err := d.control.ResumeActor(ctx, &pb.ResumeActorRequest{Actor: actorRef(record)})
	if err == nil {
		return d.recordRestoreRuntime(ctx, cm, record, resumed.GetActor())
	}
	if nativeBootRejected(err) {
		// The API refused this request before applying it, so the Actor is
		// still suspended and a later request cannot replay a boot.
		record.BootRequested = false
		if saveErr := d.Save(ctx, cm, record); saveErr != nil {
			return saveErr
		}
	}
	return err
}

// These codes refuse a request before it takes effect. Any other outcome may
// have started the boot and stays recorded as requested.
func nativeBootRejected(err error) bool {
	return slices.Contains([]codes.Code{codes.ResourceExhausted, codes.PermissionDenied, codes.Unauthenticated}, status.Code(err))
}

// verifyCreatedActorSnapshots proves the resume source of a not-yet-booted
// Actor. A fresh Actor must hold no snapshot, so its Resume is a cold boot; a
// restored Actor holds exactly the inherited Tag's data-only snapshot, captured
// under the checkpoint's template.
func verifyCreatedActorSnapshots(record *journalRecord, actor *pb.Actor) error {
	snapshots, checkpoint := actor.GetStatus().GetSnapshots(), record.InheritedCheckpoint
	if checkpoint == nil {
		if actor.GetSourceTag() != nil || len(snapshots) != 0 || actor.GetStatus().GetLastAssignedGeneration() != 0 {
			return fmt.Errorf("fresh native Actor holds a snapshot; a cold boot cannot be proven")
		}
		return nil
	}
	if !proto.Equal(actor.GetSourceTag(), &pb.ObjectRef{Atespace: checkpoint.Atespace, Name: checkpoint.Tag.Name}) || len(snapshots) != 1 {
		return fmt.Errorf("native restore does not identify the expected data-only Tag")
	}
	snapshot := snapshots[0]
	if !completedDataSnapshot(snapshot, pb.SnapshotOwner_SNAPSHOT_OWNER_TAG) || snapshot.GetActorTemplateUid() != record.CreateTemplate.UID || snapshot.GetActorTemplateUid() != checkpoint.Template.UID || snapshotURI(snapshot) != checkpoint.SnapshotURI {
		return fmt.Errorf("native restore snapshot is not the expected completed data-only Tag snapshot")
	}
	return nil
}

// Observe implements sdk.Lifecycle.
func (d *Lifecycle) Observe(ctx context.Context, key sdk.AllocationKey) (sdk.AllocationObservation, error) {
	workspace, err := kit.Workspace(ctx, d.Client, key)
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	_, _, observed, err := d.observe(ctx, workspace)
	return observed, err
}

// observe also returns the journal it verified against native state.
func (d *Lifecycle) observe(ctx context.Context, workspace *api.ExecutionWorkspace) (*corev1.ConfigMap, *journalRecord, sdk.AllocationObservation, error) {
	cm, record, err := d.Read(ctx, kit.KeyOf(workspace))
	if err != nil {
		return nil, nil, sdk.AllocationObservation{}, err
	}
	if err := d.Marked(workspace, cm, record); err != nil {
		return nil, nil, sdk.AllocationObservation{}, err
	}
	if !record.Live() {
		return cm, record, record.Observation, nil
	}
	observed, err := d.observeReady(ctx, cm, record)
	return cm, record, observed, err
}

// StopInstance implements sdk.Lifecycle.
func (d *Lifecycle) StopInstance(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity) (sdk.AllocationObservation, error) {
	return d.Update(ctx, key, identity, func(cm *corev1.ConfigMap, record *journalRecord) error {
		if record.Observation.State == sdk.AllocationDeleted || record.Observation.State == sdk.AllocationStopped {
			return nil
		}
		if record.Operation != kit.OperationStop {
			if err := d.journalRetirement(ctx, cm, record, kit.OperationStop); err != nil {
				return err
			}
		}
		return d.stop(ctx, cm, record)
	})
}

func (d *Lifecycle) journalRetirement(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, operation kit.Operation) error {
	record.Operation = operation
	record.Observation = record.Withdrawn()
	stamp(&record.Timing.RetirementStartedAt)
	return d.Save(ctx, cm, record)
}
