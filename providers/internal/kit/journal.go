// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// JournalDataKey holds the serialized record in every journal ConfigMap.
const JournalDataKey = "record.json"

// MaxJournalBytes bounds one serialized record.
const MaxJournalBytes = 256 << 10

// Operation is the journaled intent for one instance.
type Operation string

// An instance moves from ensure to one of the retirements, never back.
const (
	OperationEnsure  Operation = "ensure"
	OperationStop    Operation = "stop"
	OperationSuspend Operation = "suspend"
	OperationDelete  Operation = "delete"
)

// Record is the part of a journal every provider shares. Providers embed it
// and add their native identities.
type Record struct {
	Version        string                                `json:"version"`
	Request        sdk.WorkloadRequest                   `json:"request"`
	Observation    sdk.AllocationObservation             `json:"observation"`
	Operation      Operation                             `json:"operation"`
	DeletionPolicy *api.ExecutionWorkspaceDeletionPolicy `json:"deletionPolicy,omitempty"`
	// Failure records the loss of the exact instance. It never runs again;
	// core authorizes its cleanup.
	Failure string `json:"failure,omitempty"`
}

// Common returns the shared part of a provider's record.
func (r *Record) Common() *Record { return r }

// RetainsData reports that a successor must prove it continues this record's
// data. A provider with durable storage answers from its frozen configuration:
// a missing proof must refuse the successor, not waive the requirement.
func (r *Record) RetainsData() bool { return r.Observation.RetainedData != nil }

// Withdrawn is the observation without its startup claim.
func (r *Record) Withdrawn() sdk.AllocationObservation {
	observed := r.Observation
	observed.State = sdk.AllocationPending
	observed.Startup = nil
	return observed
}

// Live reports an instance that is still wanted and has not been lost.
func (r *Record) Live() bool {
	return r.Operation == OperationEnsure && r.Failure == "" && !r.Settled()
}

// Settled reports an instance whose termination was proven.
func (r *Record) Settled() bool {
	return r.Observation.State == sdk.AllocationStopped || r.Observation.State == sdk.AllocationDeleted
}

// AcceptsPolicy reports whether a deletion may proceed under policy.
func (r *Record) AcceptsPolicy(policy api.ExecutionWorkspaceDeletionPolicy) error {
	switch {
	case !r.Settled():
		return sdk.ErrInstanceRunning
	case r.DeletionPolicy != nil && *r.DeletionPolicy != policy:
		return sdk.ErrRequestConflict
	default:
		return nil
	}
}

// Deleted publishes the terminal tombstone.
func (r *Record) Deleted(disposition *api.ExecutionWorkspaceDisposition) {
	r.Observation.State = sdk.AllocationDeleted
	r.Observation.Startup = nil
	r.Observation.RetainedData = nil
	r.Observation.Disposition = disposition
}

func (r *Record) cleanupComplete() bool {
	return r.Observation.State == sdk.AllocationDeleted && r.DeletionPolicy != nil &&
		sdk.ValidateDeletedDisposition(r.Observation.Disposition, *r.DeletionPolicy) == nil
}

// NewRecord starts the journal of one admitted request.
func NewRecord(version string, request sdk.WorkloadRequest, allocation, instance string) Record {
	return Record{Version: version, Request: request, Operation: OperationEnsure, Observation: sdk.AllocationObservation{
		Key: request.Key, Sequence: request.Sequence, State: sdk.AllocationPending,
		Identity: sdk.InstanceIdentity{AllocationID: allocation, InstanceID: instance, RequestRevision: request.Revision},
	}}
}

// LostError is authoritative evidence that the exact instance can never run
// again. Uncertain work is never replayed.
type LostError struct {
	Identity sdk.InstanceIdentity
	Reason   string
}

func (e *LostError) Error() string { return e.Reason }

// RecordPointer is a pointer to a provider record that embeds Record.
type RecordPointer[R any] interface {
	*R
	Common() *Record
	RetainsData() bool
}

// UIDMarker names one exact journal object lifetime.
func UIDMarker(cm *corev1.ConfigMap) string {
	if cm.UID == "" {
		return ""
	}
	return cm.Name + "/" + string(cm.UID)
}

// Format is the persisted identity of one provider's journals. Changing any
// value orphans existing records.
type Format[R any, P RecordPointer[R]] struct {
	// Controller prefixes the finalizer and annotations.
	Controller string
	// Name prefixes journal object names.
	Name    string
	Version string
	// Identity is hashed into the journal name.
	Identity func(sdk.AllocationKey) string
	// Labels are a journal's exact labels; Selector lists one workspace's.
	Labels   func(P) map[string]string
	Selector func(sdk.AllocationKey) map[string]string
	// Marker is the workspace annotation value that requires this journal,
	// empty while the journal has no API-assigned identity.
	Marker func(*corev1.ConfigMap, P) string
	// Issued, when set, reports native creation intent, after which the
	// workspace's marker must exist.
	Issued func(P) bool
	// Validate checks the provider's own fields and the admitted request.
	Validate func(P) error
	// Refuse, when set, rejects a version this provider must never adopt.
	Refuse func(version string) error
	// Upgrade, when set, corrects older claims in a record read back.
	Upgrade func(P)
	// Evidence, when set, finds provider evidence of an allocation beyond the
	// workspace's own when its journal is missing.
	Evidence func(ctx context.Context, c client.Client, workspace *api.ExecutionWorkspace, journal string) error
}

// Journal is a provider's durable operation record. The client must bypass
// the manager cache: every decision follows a fresh compare-and-swap read.
type Journal[R any, P RecordPointer[R]] struct {
	Client client.Client
	Format[R, P]
}

// Finalizer retains a journal until its cleanup is proven.
func (f Format[R, P]) Finalizer() string { return f.Controller + "/journal-protection" }

func (f Format[R, P]) released() string   { return f.Controller + "/journal-released" }
func (f Format[R, P]) annotation() string { return f.Controller + "/journal-required" }

// Key names the current journal of an allocation.
func (f Format[R, P]) Key(key sdk.AllocationKey) types.NamespacedName {
	return types.NamespacedName{Namespace: key.Namespace, Name: ObjectName(f.Name+"-workspace-", f.Identity(key))}
}

// HistoryKey names the tombstone of one retired sequence.
func (f Format[R, P]) HistoryKey(key sdk.AllocationKey, sequence int64) types.NamespacedName {
	return types.NamespacedName{Namespace: key.Namespace, Name: f.HistoryName(f.Key(key).Name, sequence)}
}

// HistoryName derives a tombstone name from its current journal's name.
func (f Format[R, P]) HistoryName(journal string, sequence int64) string {
	return ObjectName(f.Name+"-history-", journal+"\x00"+strconv.FormatInt(sequence, 10))
}

// Decode verifies one journal object and reports whether it is a tombstone of
// a retired sequence. A nil validate selects the format's own.
func (f Format[R, P]) Decode(cm *corev1.ConfigMap, validate func(P) error) (record P, historical bool, err error) {
	raw := []byte(cm.Data[JournalDataKey])
	if len(raw) == 0 || len(raw) > MaxJournalBytes {
		return nil, false, fmt.Errorf("allocation journal size is invalid")
	}
	var header struct {
		Version string `json:"version"`
	}
	if json.Unmarshal(raw, &header) != nil {
		return nil, false, fmt.Errorf("allocation journal is unreadable")
	}
	if f.Refuse != nil {
		if err := f.Refuse(header.Version); err != nil {
			return nil, false, err
		}
	}
	record = P(new(R))
	if json.Unmarshal(raw, record) != nil {
		return nil, false, fmt.Errorf("allocation journal is unreadable")
	}
	common := record.Common()
	key, observed, name := common.Request.Key, common.Observation, client.ObjectKeyFromObject(cm)
	historical = name == f.HistoryKey(key, common.Request.Sequence)
	if common.Version != f.Version || !historical && name != f.Key(key) ||
		observed.Key != key || observed.Sequence != common.Request.Sequence ||
		!observed.Identity.Valid() || observed.Identity.RequestRevision != common.Request.Revision ||
		!reflect.DeepEqual(cm.Labels, f.Labels(record)) || !reflect.DeepEqual(cm.OwnerReferences, workspaceOwner(key)) {
		return nil, false, sdk.ErrStaleIdentity
	}
	if validate == nil {
		validate = f.Validate
	}
	return record, historical, validate(record)
}

// Read returns the current journal of an allocation.
func (j Journal[R, P]) Read(ctx context.Context, key sdk.AllocationKey) (*corev1.ConfigMap, P, error) {
	return j.ReadAt(ctx, key, j.Key(key), nil)
}

// ReadAt returns a named journal of an allocation, checked by validate.
func (j Journal[R, P]) ReadAt(ctx context.Context, key sdk.AllocationKey, name types.NamespacedName, validate func(P) error) (*corev1.ConfigMap, P, error) {
	if err := key.Validate(); err != nil {
		return nil, nil, err
	}
	cm := &corev1.ConfigMap{}
	if err := j.Client.Get(ctx, name, cm); err != nil {
		if apierrors.IsNotFound(err) {
			err = sdk.ErrNotFound
		}
		return nil, nil, err
	}
	record, _, err := j.Decode(cm, validate)
	if err != nil {
		return nil, nil, err
	}
	if record.Common().Request.Key != key {
		return nil, nil, sdk.ErrStaleIdentity
	}
	if j.Upgrade != nil {
		j.Upgrade(record)
	}
	return cm, record, nil
}

// resolve finds what the journal already says about a request. It returns the
// final observation of a request that must not be ensured again, or the
// current journal, nil when none exists.
func (j Journal[R, P]) resolve(ctx context.Context, request sdk.WorkloadRequest) (cm *corev1.ConfigMap, record P, final *sdk.AllocationObservation, err error) {
	cm, record, err = j.Read(ctx, request.Key)
	if errors.Is(err, sdk.ErrNotFound) {
		return nil, nil, nil, nil
	}
	if err != nil || request.Sequence > record.Common().Request.Sequence {
		return cm, record, nil, err
	}
	retired := request.Sequence < record.Common().Request.Sequence
	if retired {
		if _, record, err = j.ReadAt(ctx, request.Key, j.HistoryKey(request.Key, request.Sequence), nil); err != nil {
			return nil, nil, nil, err
		}
	}
	common := record.Common()
	if common.Request.Revision != request.Revision {
		return nil, nil, nil, sdk.ErrRequestConflict
	}
	if retired || !common.Live() {
		final = &common.Observation
	}
	return cm, record, final, nil
}

// Allocation is one provider's part of EnsureAllocation.
type Allocation[P any] struct {
	// Admit rechecks core's admission. record is nil for a new allocation.
	Admit func(record P) error
	// First freezes the infrastructure of a new allocation.
	First func() (P, error)
	// Next proves the exact predecessor retired and derives its successor
	// without changing it.
	Next func(cm *corev1.ConfigMap, previous P) (P, error)
	// Converge advances the backend and leaves the resulting observation on
	// the record. A pending step publishes a pending one.
	Converge func(cm *corev1.ConfigMap, record P) error
}

// Ensure drives a request to its instance. Intent is journaled before any
// backend effect, and a retired request is never started again.
func (j Journal[R, P]) Ensure(ctx context.Context, request sdk.WorkloadRequest, allocation Allocation[P]) (observed sdk.AllocationObservation, err error) {
	err = Retry(func() error {
		observed = sdk.AllocationObservation{}
		cm, record, final, err := j.resolve(ctx, request)
		if err != nil {
			return err
		}
		if final != nil {
			observed = *final
			return nil
		}
		if err := allocation.Admit(record); err != nil {
			return err
		}
		switch {
		case record == nil:
			cm, record, err = j.first(ctx, request, allocation)
		case record.Common().Request.Sequence != request.Sequence:
			previous := record.Common().Observation
			if record, err = j.next(ctx, cm, record, request, allocation); errors.Is(err, ErrPending) {
				observed = previous
			}
		}
		if err != nil {
			return Settled(err)
		}
		if err := j.Require(ctx, cm, record); err != nil {
			return err
		}
		err = j.FailLost(ctx, cm, record, allocation.Converge(cm, record))
		observed = record.Common().Observation
		if errors.Is(err, ErrPending) {
			observed = record.Common().Withdrawn()
		}
		return Settled(err)
	})
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	return observed, nil
}

func (j Journal[R, P]) first(ctx context.Context, request sdk.WorkloadRequest, allocation Allocation[P]) (*corev1.ConfigMap, P, error) {
	if err := j.ProveNoAllocation(ctx, request.Key); err != nil {
		return nil, nil, err
	}
	if err := sdk.ValidateWorkloadTransition(nil, request, nil, false); err != nil {
		return nil, nil, err
	}
	record, err := allocation.First()
	if err != nil {
		return nil, nil, err
	}
	cm, err := j.Create(ctx, record)
	return cm, record, err
}

func (j Journal[R, P]) next(ctx context.Context, cm *corev1.ConfigMap, previous P, request sdk.WorkloadRequest, allocation Allocation[P]) (P, error) {
	common := previous.Common()
	if common.Operation == OperationDelete {
		return nil, sdk.ErrRequestConflict
	}
	if err := sdk.ValidateWorkloadTransition(&common.Request, request, &common.Observation, previous.RetainsData()); err != nil {
		return nil, err
	}
	if err := j.Require(ctx, cm, previous); err != nil {
		return nil, err
	}
	record, err := allocation.Next(cm, previous)
	if err != nil {
		return nil, err
	}
	if _, err := j.encode(record); err != nil {
		return nil, err
	}
	if err := j.Archive(ctx, cm, previous); err != nil {
		return nil, err
	}
	cm.Labels = j.Labels(record)
	return record, j.Save(ctx, cm, record)
}

// Issue creates a native object at most once: intent is saved first, and only
// a definitive rejection withdraws it. Any other outcome stays unresolved.
func (j Journal[R, P]) Issue(ctx context.Context, cm *corev1.ConfigMap, record P, issued *bool, object client.Object) error {
	*issued = true
	if err := j.Save(ctx, cm, record); err != nil {
		return err
	}
	err := j.Client.Create(ctx, object)
	if CreateRejected(err) {
		*issued = false
		if saveErr := j.Save(ctx, cm, record); saveErr != nil {
			return saveErr
		}
	}
	return err
}

func (f Format[R, P]) encode(record P) (map[string]string, error) {
	data, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	if len(data) > MaxJournalBytes {
		return nil, fmt.Errorf("allocation journal exceeds %d bytes", MaxJournalBytes)
	}
	return map[string]string{JournalDataKey: string(data)}, nil
}

// Create writes the first journal of an allocation, already protected.
func (j Journal[R, P]) Create(ctx context.Context, record P) (*corev1.ConfigMap, error) {
	data, err := j.encode(record)
	if err != nil {
		return nil, err
	}
	key := record.Common().Request.Key
	name := j.Key(key)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: name.Namespace, Name: name.Name, Labels: j.Labels(record),
		Finalizers: []string{j.Finalizer()}, OwnerReferences: workspaceOwner(key),
	}, Data: data}
	return cm, CreateOnce(ctx, j.Client, cm)
}

// CreateOnce creates a shared record. Losing the race is a conflict, so Retry
// rereads the winner's.
func CreateOnce(ctx context.Context, c client.Client, cm *corev1.ConfigMap) error {
	err := c.Create(ctx, cm)
	if apierrors.IsAlreadyExists(err) {
		return apierrors.NewConflict(corev1.Resource("configmaps"), cm.Name, err)
	}
	return err
}

// Save commits a record before or after the effect it describes.
func (j Journal[R, P]) Save(ctx context.Context, cm *corev1.ConfigMap, record P) error {
	if err := j.Protect(ctx, cm); err != nil {
		return err
	}
	data, err := j.encode(record)
	if err != nil {
		return err
	}
	cm.Data = data
	return j.Client.Update(ctx, cm)
}

// Archive writes a sequence's tombstone before its successor replaces it.
func (j Journal[R, P]) Archive(ctx context.Context, cm *corev1.ConfigMap, record P) error {
	common := record.Common()
	key := j.HistoryKey(common.Request.Key, common.Request.Sequence)
	archived := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: key.Namespace, Name: key.Name, Labels: cm.Labels, Annotations: cm.Annotations,
		Finalizers: slices.Clone(cm.Finalizers), OwnerReferences: cm.OwnerReferences,
	}, Data: cm.Data}
	archived = archived.DeepCopy()
	delete(archived.Annotations, j.released())
	if !slices.Contains(archived.Finalizers, j.Finalizer()) {
		archived.Finalizers = append(archived.Finalizers, j.Finalizer())
	}
	err := j.Client.Create(ctx, archived)
	if !apierrors.IsAlreadyExists(err) {
		return err
	}
	_, existing, err := j.ReadAt(ctx, common.Request.Key, key, nil)
	if err == nil && !reflect.DeepEqual(existing, record) {
		return sdk.ErrRequestConflict
	}
	return err
}

// Update runs one operation on the exact instance identity and returns what
// its journal then records. A pending step leaves the operation to a retry.
func (j Journal[R, P]) Update(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity, operation func(*corev1.ConfigMap, P) error) (sdk.AllocationObservation, error) {
	return j.update(ctx, key, identity, j.Require, operation)
}

// Revisit is Update for an operation that may find its work already settled.
// Settled evidence stays readable after the journal's protection was released,
// so the operation itself calls Require before any effect.
func (j Journal[R, P]) Revisit(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity, operation func(*corev1.ConfigMap, P) error) (sdk.AllocationObservation, error) {
	return j.update(ctx, key, identity, func(context.Context, *corev1.ConfigMap, P) error { return nil }, operation)
}

func (j Journal[R, P]) update(ctx context.Context, key sdk.AllocationKey, identity sdk.InstanceIdentity, require func(context.Context, *corev1.ConfigMap, P) error, operation func(*corev1.ConfigMap, P) error) (observed sdk.AllocationObservation, err error) {
	err = Retry(func() error {
		cm, record, err := j.Read(ctx, key)
		if err != nil {
			return err
		}
		if record.Common().Observation.Identity != identity {
			return sdk.ErrStaleIdentity
		}
		if err := require(ctx, cm, record); err != nil {
			return err
		}
		err = Settled(operation(cm, record))
		if observed = record.Common().Observation; err != nil {
			// A failed operation proves nothing beyond the exact fence.
			observed = record.Common().Withdrawn()
			observed.RetainedData, observed.Disposition = nil, nil
		}
		return err
	})
	return observed, err
}

// Fail records a terminal exact-instance failure. Startup evidence is
// withdrawn; physical cleanup waits for core's exact Stop authorization.
func (j Journal[R, P]) Fail(ctx context.Context, cm *corev1.ConfigMap, record P, reason string) error {
	common := record.Common()
	if common.Failure != "" {
		return nil
	}
	common.Failure = reason
	common.Observation = common.Withdrawn()
	return j.Save(ctx, cm, record)
}

// FailLost records a loss and settles it, passing any other error through.
func (j Journal[R, P]) FailLost(ctx context.Context, cm *corev1.ConfigMap, record P, err error) error {
	if lost, ok := errors.AsType[*LostError](err); ok {
		return j.Fail(ctx, cm, record, lost.Reason)
	}
	return err
}

// RecordFailure persists an exact-instance loss found by observation.
func (j Journal[R, P]) RecordFailure(ctx context.Context, key sdk.AllocationKey, lost *LostError) (sdk.AllocationObservation, error) {
	return j.Update(ctx, key, lost.Identity, func(cm *corev1.ConfigMap, record P) error {
		if record.Common().Operation != OperationEnsure {
			return lost
		}
		return j.Fail(ctx, cm, record, lost.Reason)
	})
}

// Require commits the workspace's recovery obligation before native effects,
// so a missing or replaced journal is always detected.
func (j Journal[R, P]) Require(ctx context.Context, cm *corev1.ConfigMap, record P) error {
	if err := j.Protect(ctx, cm); err != nil {
		return err
	}
	if j.Marker(cm, record) == "" {
		return fmt.Errorf("allocation journal has no API-assigned UID")
	}
	workspace, err := Workspace(ctx, j.Client, record.Common().Request.Key)
	if err != nil {
		return err
	}
	if err := j.Marked(workspace, cm, record); err != nil || workspace.Annotations[j.annotation()] != "" {
		return err
	}
	before := workspace.DeepCopy()
	metav1.SetMetaDataAnnotation(&workspace.ObjectMeta, j.annotation(), j.Marker(cm, record))
	return j.Client.Patch(ctx, workspace, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

// Marked checks, without writing, that a workspace requires exactly this
// journal. Before native creation intent the marker may not be written yet.
func (j Journal[R, P]) Marked(workspace *api.ExecutionWorkspace, cm *corev1.ConfigMap, record P) error {
	if KeyOf(workspace) != record.Common().Request.Key {
		return sdk.ErrStaleIdentity
	}
	marker := workspace.Annotations[j.annotation()]
	unissued := j.Issued == nil || !j.Issued(record)
	if marker != j.Marker(cm, record) && (marker != "" || !unissued) {
		return fmt.Errorf("allocation journal marker is missing or changed: %w", sdk.ErrStaleIdentity)
	}
	return nil
}

// ProveNoAllocation distinguishes a workspace that never had an allocation
// from one whose journal was lost.
func (j Journal[R, P]) ProveNoAllocation(ctx context.Context, key sdk.AllocationKey) error {
	workspace, err := Workspace(ctx, j.Client, key)
	if err != nil {
		return err
	}
	if workspace.Status.Allocation != nil || workspace.Status.ExternalID != "" || workspace.Annotations[j.annotation()] != "" {
		return fmt.Errorf("allocation journal is missing after lifecycle evidence; native state remains unknown")
	}
	if j.Evidence == nil {
		return nil
	}
	return j.Evidence(ctx, j.Client, workspace, j.Key(key).Name)
}

// Recorded returns the journal without consulting the backend.
func (j Journal[R, P]) Recorded(ctx context.Context, key sdk.AllocationKey) (*Record, error) {
	_, record, err := j.Read(ctx, key)
	if err != nil {
		return nil, err
	}
	return record.Common(), nil
}
