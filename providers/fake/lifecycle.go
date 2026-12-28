// Copyright (c) 2026. MIT License - see LICENSE file for details.

// Package fake provides a Kubernetes-backed development provider and a
// deterministic status fixture for lifecycle conformance.
package fake

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	journalVersion = "fake.workspace.journal.v2"
	journalLabel   = "fake.workspace.orka.ai/journal"
)

type journalRecord struct {
	kit.Record
	Pod          *sdk.PodReference `json:"pod,omitempty"`
	CreateIssued bool              `json:"createIssued,omitempty"`
}

type store = kit.Journal[journalRecord, *journalRecord]

var format = kit.Format[journalRecord, *journalRecord]{
	Controller: FakeWorkspaceControllerName,
	Name:       "fake",
	Version:    journalVersion,
	Identity: func(key sdk.AllocationKey) string {
		return key.Namespace + "\x00" + key.Name + "\x00" + string(key.WorkspaceUID)
	},
	Labels:   func(*journalRecord) map[string]string { return map[string]string{journalLabel: "v2"} },
	Selector: func(sdk.AllocationKey) map[string]string { return map[string]string{journalLabel: "v2"} },
	// The random allocation ID survives sequence changes and detects a
	// replaced journal even when a create response was lost.
	Marker: func(_ *corev1.ConfigMap, record *journalRecord) string {
		return record.Observation.Identity.AllocationID
	},
	Validate: validateJournalRecord,
	Upgrade:  disclaimCoreCredentials,
}

func journals(c client.Client) store { return store{Client: c, Format: format} }

func validateJournalRecord(record *journalRecord) error {
	if err := record.Request.Validate(); err != nil {
		return fmt.Errorf("invalid fake journal request: %w", err)
	}
	if record.Observation.State != sdk.AllocationDeleted {
		if record.Request.Runtime != nil && record.Pod == nil {
			return fmt.Errorf("runtime journal has no Pod intent")
		}
		return nil
	}
	if record.DeletionPolicy == nil {
		return fmt.Errorf("deleted fake journal has no deletion policy")
	}
	if err := sdk.ValidateDeletedDisposition(record.Observation.Disposition, *record.DeletionPolicy); err != nil {
		return fmt.Errorf("invalid deleted fake journal disposition: %w", err)
	}
	return nil
}

// Older journals claimed cleanup of credentials owned only by core. Correct
// the returned observation without rewriting their tombstones.
func disclaimCoreCredentials(record *journalRecord) {
	if record.Observation.State == sdk.AllocationDeleted {
		record.Observation.Disposition.AccessCredentials = api.DispositionNotApplicable
		record.Observation.Disposition.EphemeralSecrets = api.DispositionNotApplicable
	}
}

// Lifecycle requires an uncached client. Pod mode receives only public
// configuration, never bootstrap credentials.
type Lifecycle struct {
	store
	kit.NoLiveEffects
}

var _ kit.Driver = (*Lifecycle)(nil)

// New returns a lifecycle over a durable store.
func New(c client.Client) *Lifecycle { return &Lifecycle{store: journals(c)} }

func newRecord(request sdk.WorkloadRequest, allocation string) *journalRecord {
	record := &journalRecord{Record: kit.NewRecord(journalVersion, request, allocation, "fake-"+kit.RandomID())}
	if request.Runtime != nil {
		record.Pod = &sdk.PodReference{Namespace: kit.RuntimeNamespace(request), Name: record.Observation.Identity.InstanceID}
	}
	return record
}

// EnsureAllocation implements sdk.Lifecycle.
func (d *Lifecycle) EnsureAllocation(ctx context.Context, request sdk.WorkloadRequest) (sdk.AllocationObservation, error) {
	if err := validatePodRequest(request); err != nil {
		return sdk.AllocationObservation{}, err
	}
	return d.Ensure(ctx, request, kit.Allocation[*journalRecord]{
		Admit: func(*journalRecord) error { return d.admitted(ctx, request) },
		First: func() (*journalRecord, error) { return newRecord(request, "fake-"+kit.RandomID()), nil },
		Next: func(_ *corev1.ConfigMap, previous *journalRecord) (*journalRecord, error) {
			return newRecord(request, previous.Observation.Identity.AllocationID), nil
		},
		Converge: func(cm *corev1.ConfigMap, record *journalRecord) error {
			if request.Runtime != nil {
				return d.ensurePod(ctx, cm, record)
			}
			record.serve("http://"+record.Observation.Identity.InstanceID+".invalid", nil)
			return d.Save(ctx, cm, record)
		},
	})
}

func (r *journalRecord) serve(endpoint string, pod *sdk.PodReference) {
	identity := r.Observation.Identity
	r.Observation.State = sdk.AllocationReady
	r.Observation.Startup = &sdk.StartupEvidence{ContractVersion: sdk.LifecycleContractV1, Identity: identity, Endpoint: endpoint, Pod: pod}
}

func (d *Lifecycle) admitted(ctx context.Context, request sdk.WorkloadRequest) error {
	if _, err := kit.Admitted(ctx, d.Client, FakeWorkspaceControllerName, request); err != nil || request.Runtime == nil {
		return err
	}
	if err := kit.VerifyRuntimeServiceAccount(ctx, d.Client, request); err != nil {
		return err
	}
	return kit.VerifyNetworkPolicies(ctx, d.Client, request.Runtime, kit.RuntimeNamespace(request), request.Runtime.Template.Labels)
}

// Observe implements sdk.Lifecycle.
func (d *Lifecycle) Observe(ctx context.Context, key sdk.AllocationKey) (sdk.AllocationObservation, error) {
	cm, record, err := d.Read(ctx, key)
	if errors.Is(err, sdk.ErrNotFound) {
		// A lost journal is unknown native state, not an absent allocation.
		err = cmp.Or(d.ProveNoAllocation(ctx, key), err)
	}
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	workspace, err := kit.Workspace(ctx, d.Client, key)
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	if err := d.Marked(workspace, cm, record); err != nil {
		return sdk.AllocationObservation{}, err
	}
	switch {
	case record.Observation.State == sdk.AllocationDeleted:
		err = validatePodStorage(record.Request)
	case record.Pod != nil && record.Operation == kit.OperationEnsure:
		err = d.observePod(ctx, record)
	}
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	return record.Observation, nil
}

// StopInstance implements sdk.Lifecycle. An existing persistent-storage Pod
// can still be stopped by exact UID.
func (d *Lifecycle) StopInstance(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity) (sdk.AllocationObservation, error) {
	return d.Update(ctx, key, identity, func(cm *corev1.ConfigMap, record *journalRecord) error {
		switch record.Observation.State {
		case sdk.AllocationDeleted:
			return validatePodStorage(record.Request)
		case sdk.AllocationStopped:
			return nil
		case sdk.AllocationPending, sdk.AllocationReady:
		}
		if err := d.retire(ctx, cm, record, kit.OperationStop); err != nil {
			return err
		}
		record.Observation.State = sdk.AllocationStopped
		return d.Save(ctx, cm, record)
	})
}

// SuspendInstance implements sdk.SuspensionController for the fixture. It has
// no backend effect: a suspension starts when it publishes retained data.
func (d *Lifecycle) SuspendInstance(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity, notAfter *metav1.Time) (sdk.AllocationObservation, error) {
	return d.Update(ctx, key, identity, func(cm *corev1.ConfigMap, record *journalRecord) error {
		switch {
		case record.Operation != kit.OperationSuspend && sdk.SuspendDeadlineExceeded(notAfter, time.Now()):
			return sdk.ErrSuspendDeadlineExceeded
		case record.Request.Runtime != nil:
			return fmt.Errorf("fake Pod workloads do not implement data suspension")
		case record.Observation.State == sdk.AllocationStopped && record.Observation.RetainedData == nil:
			return sdk.ErrRequestConflict
		case record.Observation.State == sdk.AllocationStopped || record.Observation.State == sdk.AllocationDeleted:
			return nil
		}
		if err := d.retire(ctx, cm, record, kit.OperationSuspend); err != nil {
			return err
		}
		// The intent write can consume the rest of the window; the journaled
		// intent stays recoverable through this gate and the exact Stop.
		if sdk.SuspendDeadlineExceeded(notAfter, time.Now()) {
			return sdk.ErrSuspendDeadlineExceeded
		}
		proof, err := json.Marshal(struct {
			Key      sdk.AllocationKey
			Sequence int64
			Identity sdk.InstanceIdentity
		}{key, record.Request.Sequence, identity})
		if err != nil {
			return err
		}
		record.Observation.State = sdk.AllocationStopped
		record.Observation.RetainedData = &sdk.RetainedDataReference{ID: identity.AllocationID, SourceInstance: identity, ProofSHA256: kit.Digest(proof)}
		return d.Save(ctx, cm, record)
	})
}

// retire journals the intent, then stops the exact Pod.
func (d *Lifecycle) retire(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, operation kit.Operation) error {
	if record.Operation == kit.OperationDelete {
		return sdk.ErrRequestConflict
	}
	if err := d.Require(ctx, cm, record); err != nil {
		return err
	}
	if record.Pod != nil && record.Pod.UID == "" && record.CreateIssued {
		pod, err := d.pod(ctx, record)
		if client.IgnoreNotFound(err) != nil {
			return err
		}
		if err == nil {
			record.Pod.UID = pod.UID
		}
	}
	record.Operation = operation
	record.Observation = record.Withdrawn()
	if err := d.Save(ctx, cm, record); err != nil || record.Pod == nil {
		return err
	}
	return d.stopPod(ctx, record)
}

// DeleteAllocation implements sdk.Lifecycle. The fake cannot confirm storage
// deletion or replay a legacy deletion claim.
func (d *Lifecycle) DeleteAllocation(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity, policy api.ExecutionWorkspaceDeletionPolicy) (sdk.AllocationObservation, error) {
	disposition := fakeDeletedDisposition(policy)
	if err := sdk.ValidateDeletedDisposition(disposition, policy); err != nil {
		return sdk.AllocationObservation{}, err
	}
	return d.Update(ctx, key, identity, func(cm *corev1.ConfigMap, record *journalRecord) error {
		if err := validatePodStorage(record.Request); err != nil {
			return err
		}
		if err := record.AcceptsPolicy(policy); err != nil || record.Observation.State == sdk.AllocationDeleted {
			return err
		}
		if err := d.Require(ctx, cm, record); err != nil {
			return err
		}
		record.Operation, record.DeletionPolicy = kit.OperationDelete, &policy
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
		record.Deleted(disposition)
		return d.Save(ctx, cm, record)
	})
}

func fakeDeletedDisposition(policy api.ExecutionWorkspaceDeletionPolicy) *api.ExecutionWorkspaceDisposition {
	outcome := func(action api.WorkspaceDeletionAction) api.ExecutionWorkspaceDispositionState {
		if action == api.WorkspaceDeletionActionRetain {
			return api.DispositionRetained
		}
		return api.DispositionDeleted
	}
	return &api.ExecutionWorkspaceDisposition{
		Compute:           api.DispositionDeleted,
		WorkspaceData:     api.DispositionDeleted,
		PersistentVolumes: outcome(policy.PersistentVolumes),
		Checkpoints:       outcome(policy.Checkpoints),
		ProviderResources: outcome(policy.ProviderResources),
		// Core owns attachment and runtime credentials. Deleting provider
		// compute does not attest their revocation or deletion.
		AccessCredentials: api.DispositionNotApplicable,
		EphemeralSecrets:  api.DispositionNotApplicable,
	}
}
