// Copyright (c) 2026. MIT License - see LICENSE file for details.

// Package substrate runs admitted workloads as Agent Substrate Actors.
package substrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	ControllerName = "v1.substrate.workspace.orka.ai"
	AdapterVersion = "0.1.0-dev"
	journalVersion = "substrate.workspace.journal.v2"
	// legacyJournalVersion journals were written for Agent Substrate v0.1.0.
	// Upstream cannot upgrade that installation in place, so they are never
	// adopted; operators retire them before reinstalling the backend.
	legacyJournalVersion  = "substrate.workspace.journal.v1"
	ownershipLabel        = "substrate.workspace.orka.ai/workspace-uid"
	providerLabel         = "substrate.workspace.orka.ai/provider-uid"
	workerPoolLabel       = "ate.dev/worker-pool"
	workerAllocationLabel = "substrate.workspace.orka.ai/allocation-id"
	workerInstanceLabel   = "substrate.workspace.orka.ai/instance-id"
)

// nativeReference is the journaled identity of one native object.
type nativeReference struct {
	Name         string `json:"name"`
	UID          string `json:"uid,omitempty"`
	Digest       string `json:"digest,omitempty"`
	CreateIssued bool   `json:"createIssued,omitempty"`
}

// admits reports a native lifetime this reference is bound to, or may bind.
func (r nativeReference) admits(uid string) bool {
	return uid != "" && (r.UID == "" || r.UID == uid)
}

// placement names one worker Pod lifetime in its pool.
type placement struct {
	Name, Namespace, Pool, Pod, PodUID string
}

func (p placement) key() types.NamespacedName {
	return types.NamespacedName{Namespace: p.Namespace, Name: p.Pod}
}

type workerFence struct {
	placement
	UID                      string
	AllocationID, InstanceID string
	// Epoch is the worker process epoch registered before Resume. A restarted
	// worker process registers a higher epoch and loses its sandboxes.
	Epoch int64 `json:",omitempty"`
}

// errLegacyNativeState marks provider state written for Agent Substrate
// v0.1.0. It is never adopted, migrated, or cleaned up by this provider.
var errLegacyNativeState = errors.New("provider state was written for Agent Substrate v0.1.0 and cannot be adopted by the v1.0.0 provider; retire every v0.1.0 workspace and checkpoint with the previous provider release, reinstall Agent Substrate v1.0.0, then upgrade the provider")

type checkpointIntent struct {
	Name                 string          `json:"name"`
	SuspendIssued        bool            `json:"suspendIssued,omitempty"`
	PriorGeneration      int32           `json:"priorGeneration,omitempty"`
	PriorSnapshotDigest  string          `json:"priorSnapshotDigest,omitempty"`
	SourceVersion        int64           `json:"sourceVersion,omitempty"`
	SourceSnapshotDigest string          `json:"sourceSnapshotDigest,omitempty"`
	Tag                  nativeReference `json:"tag"`
}

type checkpointRecord struct {
	Tag        nativeReference `json:"tag"`
	Atespace   string          `json:"atespace"`
	SourceName string          `json:"sourceName"`
	SourceUID  string          `json:"sourceUID"`
	Template   nativeReference `json:"template"`
	// SnapshotURI is the Tag's own durable data-only snapshot location.
	SnapshotURI string      `json:"snapshotURI"`
	CreatedAt   metav1.Time `json:"createdAt"`
	// SandboxRuntime is the runtime the snapshot was taken under, when
	// Agent Substrate stamps it.
	SandboxRuntime *sandboxRuntimeStamp `json:"sandboxRuntime,omitempty"`
}

type catalogReference struct {
	Name   string `json:"name"`
	UID    string `json:"uid"`
	Digest string `json:"digest"`
}

type journalRecord struct {
	kit.Record
	Atespace            string            `json:"atespace"`
	SuspendEnabled      bool              `json:"suspendEnabled"`
	MaxSuspended        *int32            `json:"maxSuspended,omitempty"`
	Placement           api.PodReference  `json:"placement"`
	SourceSelector      map[string]string `json:"sourceSelector"`
	RuntimePool         nativeReference   `json:"runtimePool"`
	RuntimePoolSpec     json.RawMessage   `json:"runtimePoolSpec"`
	RuntimePoolLabels   map[string]string `json:"runtimePoolLabels"`
	RuntimePoolDeleting bool              `json:"runtimePoolDeleting,omitempty"`
	// SpareWorker records a selected pre-created spare WorkerPool. When set,
	// RuntimePool names the spare and its birth labels are the worker labels.
	SpareWorker *spareClaim `json:"spareWorker,omitempty"`
	// WorkerImageProvenance records each data-only resume or restore of this
	// lineage that followed the operator pool to a new worker image.
	WorkerImageProvenance []workerImageTransition `json:"workerImageProvenance,omitempty"`
	Anchor                nativeReference         `json:"anchor"`
	// EgressPolicy is the Actor's nested native egress policy. Digest pins the
	// compiled rules; deny-all is recorded with DenyAll.
	EgressPolicy        nativeReference   `json:"egressPolicy"`
	EgressDenyAll       bool              `json:"egressDenyAll,omitempty"`
	Template            nativeReference   `json:"template"`
	TemplateSpec        *pb.ActorTemplate `json:"templateSpec"`
	CreateTemplate      nativeReference   `json:"createTemplate"`
	Actor               nativeReference   `json:"actor"`
	BootRequested       bool              `json:"bootRequested,omitempty"`
	Worker              *workerFence      `json:"worker,omitempty"`
	RetirementWorkers   []workerFence     `json:"retirementWorkers,omitempty"`
	WorkloadAbsent      bool              `json:"workloadAbsent,omitempty"`
	ChallengeSHA256     string            `json:"challengeSHA256,omitempty"`
	ChallengeVersion    int64             `json:"challengeVersion,omitempty"`
	Pending             *checkpointIntent `json:"pending,omitempty"`
	Checkpoint          *checkpointRecord `json:"checkpoint,omitempty"`
	InheritedCheckpoint *checkpointRecord `json:"inheritedCheckpoint,omitempty"`
	// RestoreRuntime is the sandbox runtime stamped on the Actor's worker
	// assignment during this instance's single boot. It is the only evidence
	// of which runtime performed a restore: a CRASHED Actor has no assignment,
	// and a Worker's default runtime can change without a new epoch.
	RestoreRuntime *sandboxRuntimeStamp `json:"restoreRuntime,omitempty"`
	// PreResumeRuntime is the fenced Worker's default runtime for the
	// checkpoint's class, read just before Resume. Agent Substrate restores
	// a data-only gVisor snapshot under that default and clears the Actor's
	// assignment when a restore crashes synchronously, so this, revalidated
	// against an unchanged Worker after the crash, is the remaining evidence.
	PreResumeRuntime  *sandboxRuntimeStamp `json:"preResumeRuntime,omitempty"`
	CheckpointCatalog *catalogReference    `json:"checkpointCatalog,omitempty"`
	InheritedCatalog  *catalogReference    `json:"inheritedCatalog,omitempty"`
	DeleteIssued      bool                 `json:"deleteIssued,omitempty"`
	// StartedAt bounds creation and boot until first process evidence.
	StartedAt metav1.Time `json:"startedAt,omitempty"`
	// Timing holds this sequence's lifecycle milestones for latency logs.
	// It is diagnostic only and never gates a lifecycle decision.
	Timing lifecycleTiming `json:"timing,omitzero"`
	// SuspendedReservation marks a successor that still holds its suspended
	// predecessor's retention slot until it first reaches Ready.
	SuspendedReservation bool `json:"suspendedReservation,omitempty"`
}

type store = kit.Journal[journalRecord, *journalRecord]

var format = kit.Format[journalRecord, *journalRecord]{
	Controller: ControllerName,
	Name:       "substrate",
	Version:    journalVersion,
	Identity: func(key sdk.AllocationKey) string {
		return key.Namespace + "\x00" + key.Name + "\x00" + string(key.WorkspaceUID) + "\x00" + string(key.ProviderUID)
	},
	Labels:   labels,
	Selector: selector,
	Marker:   func(cm *corev1.ConfigMap, _ *journalRecord) string { return kit.UIDMarker(cm) },
	Issued:   func(record *journalRecord) bool { return record.Template.CreateIssued || record.Actor.CreateIssued },
	Validate: validateJournalRecord,
	Refuse: func(version string) error {
		if version == legacyJournalVersion {
			return errLegacyNativeState
		}
		return nil
	},
	Evidence: proveNoNativeEvidence,
}

func journals(c client.Client) store { return store{Client: c, Format: format} }

func selector(key sdk.AllocationKey) map[string]string {
	return map[string]string{ownershipLabel: string(key.WorkspaceUID), providerLabel: string(key.ProviderUID)}
}

func labels(record *journalRecord) map[string]string { return selector(record.Request.Key) }

func proveNoNativeEvidence(_ context.Context, _ client.Client, workspace *api.ExecutionWorkspace, _ string) error {
	if len(workspace.Status.Endpoints) != 0 {
		return fmt.Errorf("native lifecycle journal is missing after provider evidence")
	}
	for key, value := range workspace.Annotations {
		if strings.HasPrefix(key, "orka.ai/substrate-") && value != "" {
			return fmt.Errorf("legacy native lifecycle evidence cannot be adopted without its journal")
		}
	}
	return nil
}

func validateJournalRecord(record *journalRecord) error {
	if err := validateJournalStructure(record); err != nil {
		return err
	}
	return validateRequest(record.Request)
}

// validateJournalStructure checks infrastructure intent and instance fences,
// but not the admitted request.
func validateJournalStructure(record *journalRecord) error {
	if record.TemplateSpec == nil || record.Template.Name == "" || record.Actor.Name == "" || record.Atespace == "" || record.Placement.UID == "" || record.Anchor.Name == "" || record.EgressPolicy.Name != egressPolicyName {
		return fmt.Errorf("native journal has incomplete infrastructure intent")
	}
	if spare := record.SpareWorker; spare != nil && (spare.Name != record.RuntimePool.Name || spare.UID == "" || spare.ProfileUID == "" || spare.Birth == "" || record.RuntimePool.CreateIssued || record.RuntimePool.UID != "" && (record.RuntimePool.UID != spare.UID || spare.Released || !spare.ClaimIssued)) {
		return sdk.ErrStaleIdentity
	}
	identity := record.Observation.Identity
	for _, worker := range record.fences() {
		if worker.AllocationID != identity.AllocationID || worker.InstanceID != identity.InstanceID {
			return sdk.ErrStaleIdentity
		}
	}
	for _, worker := range record.RetirementWorkers {
		if worker.Namespace != record.Placement.Namespace || worker.Pool != record.RuntimePool.Name || worker.PodUID == "" {
			return sdk.ErrStaleIdentity
		}
	}
	if len(record.RetirementWorkers) > maxRetirementWorkers {
		return sdk.ErrStaleIdentity
	}
	return nil
}

const maxRetirementWorkers = 16

// fences lists every worker lifetime that may still host this instance.
func (r *journalRecord) fences() []workerFence {
	out := append([]workerFence(nil), r.RetirementWorkers...)
	if r.Worker != nil {
		out = append(out, *r.Worker)
	}
	return out
}

func newRecord(request sdk.WorkloadRequest) *journalRecord {
	id, start := "ate-"+kit.RandomID(), milestone()
	return &journalRecord{
		Record: kit.NewRecord(journalVersion, request, id, id), StartedAt: metav1.Time{Time: start.Time}, Timing: lifecycleTiming{AllocationStartedAt: start},
		Actor: nativeReference{Name: id}, Template: nativeReference{Name: id + "-template"}, Anchor: nativeReference{Name: id + "-owner"}, EgressPolicy: nativeReference{Name: egressPolicyName},
	}
}

// Lifecycle owns native resources; it never holds ACP credentials. Its client
// must bypass the manager cache for marker, journal and Pod identity.
type Lifecycle struct {
	store
	control         pb.ControlClient
	config          Config
	challengeClient challengeGetter
	router          *routerChallengeGetter
	// wait, set only by a workspace reconcile pass, learns the worker pool
	// that pass waits on (worker_wakes.go).
	wait *workerWait
}

// New returns a lifecycle over a durable store. Its challenge reads share one
// router connection until release.
func New(c client.Client, control pb.ControlClient, config Config) *Lifecycle {
	return &Lifecycle{store: journals(c), control: control, config: config, router: &routerChallengeGetter{config: config}}
}

func (d *Lifecycle) routerChallenges() *routerChallengeGetter { return d.router }

// release closes the idle router connection this driver's challenge reads
// kept open. The driver stays usable; a later read dials again.
func (d *Lifecycle) release() { d.router.closeIdle() }

// readForEgressRevocation reads a journal whose structure and identity are
// exact but whose admitted request may no longer validate, for example after
// a header became reserved. Only egress revocation may act on such a record.
func (d *Lifecycle) readForEgressRevocation(ctx context.Context, key sdk.AllocationKey) (*corev1.ConfigMap, *journalRecord, error) {
	return d.ReadAt(ctx, key, d.Key(key), validateJournalStructure)
}
