// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kit

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Driver is one provider's lifecycle as a reconcile pass drives it.
type Driver interface {
	sdk.SuspendableLifecycle
	// Recorded returns the journal without consulting the backend.
	Recorded(ctx context.Context, key sdk.AllocationKey) (*Record, error)
	// RecordFailure persists a loss Observe reported as a LostError.
	RecordFailure(ctx context.Context, key sdk.AllocationKey, lost *LostError) (sdk.AllocationObservation, error)
	// ProveNoAllocation fails unless a missing journal means no allocation.
	ProveNoAllocation(ctx context.Context, key sdk.AllocationKey) error
	// RevokeWithdrawn withdraws live effects the configuration stopped
	// admitting, when the pass cannot reach EnsureAllocation.
	RevokeWithdrawn(ctx context.Context, key sdk.AllocationKey) error
	// RevokeLive does the same after any operation, even a failed one.
	RevokeLive(ctx context.Context, key sdk.AllocationKey) error
}

// NoLiveEffects is embedded by drivers whose instances hold nothing that a
// configuration change could withdraw.
type NoLiveEffects struct{}

// RevokeWithdrawn does nothing.
func (NoLiveEffects) RevokeWithdrawn(context.Context, sdk.AllocationKey) error { return nil }

// RevokeLive does nothing.
func (NoLiveEffects) RevokeLive(context.Context, sdk.AllocationKey) error { return nil }

// Adapter identifies one provider implementation.
type Adapter struct {
	Controller string
	Version    string
	Backend    string
}

// Workspaces runs reconcile passes for one provider.
type Workspaces struct {
	client.Client
	Adapter
	// Driver returns the driver for one attempt at the workspace just read.
	Driver func(*api.ExecutionWorkspace) Driver
	// Absent is the disposition of a workspace that never had an allocation.
	Absent func(api.ExecutionWorkspaceDeletionPolicy) *api.ExecutionWorkspaceDisposition
	// HasCapacity, when set, gates new allocations on shared capacity.
	HasCapacity func(context.Context, *api.ExecutionWorkspace) (bool, error)
	// Reason, when set, refines the reason published for a failure.
	Reason func(fallback string, cause error) string
}

// Progress is what a pass established about its workspace.
type Progress int

const (
	// Unowned workspaces are absent or belong to another provider.
	Unowned Progress = iota
	// Waiting workspaces need another pass soon.
	Waiting
	// Steady workspaces need only the periodic recheck.
	Steady
)

// Reasons published beyond the shared API's.
const (
	ReasonOperationFailed = "ProviderOperationFailed"
	ReasonInstanceFailed  = "InstanceFailed"
)

// intent is the one thing core currently asks of a workspace, in precedence
// order: deletion outranks quarantine, which outranks any other retirement.
type intent int

const (
	hold intent = iota // nothing authorizes an allocation change
	serve
	stop
	suspend
	quarantine
	remove
)

// pass is one attempt at one workspace: what core asks for, then what the
// provider found and did.
type pass struct {
	*Workspaces
	driver    Driver
	workspace *api.ExecutionWorkspace
	key       sdk.AllocationKey
	intent    intent
	disabled  bool
	admitted  bool
	// maintenance work proceeds without current admission. It is what core
	// asked before this pass acknowledged anything.
	maintenance bool
	invalid     error // why spec.workload cannot be launched

	workload *sdk.WorkloadRequest
	observed sdk.AllocationObservation
	missing  bool   // no allocation was ever recorded
	failure  string // the instance's recorded terminal failure
	expired  bool   // the Suspend authorization passed before it started
	err      error
}

// Pass reads a workspace, performs the one operation core authorizes, and
// publishes what was observed. Every retry starts from fresh reads.
func (r *Workspaces) Pass(ctx context.Context, name types.NamespacedName) (progress Progress, err error) {
	var operation error
	err = Retry(func() error {
		progress, operation = Unowned, nil
		workspace, provider := &api.ExecutionWorkspace{}, &api.ExecutionWorkspaceProvider{}
		if found, err := Find(ctx, r, name, workspace); !found {
			return err
		}
		if found, err := Find(ctx, r, types.NamespacedName{Name: workspace.Spec.ProviderBinding.Name}, provider); !found {
			return err
		}
		if provider.UID != workspace.Spec.ProviderBinding.UID || provider.Spec.ControllerName != r.Controller {
			return nil
		}
		p := r.begin(workspace, provider)
		progress, err = p.run(ctx)
		operation = p.err
		return err
	})
	if err != nil {
		return progress, err
	}
	return progress, operation
}

func (r *Workspaces) begin(workspace *api.ExecutionWorkspace, provider *api.ExecutionWorkspaceProvider) *pass {
	p := &pass{Workspaces: r, workspace: workspace, key: KeyOf(workspace), workload: workspace.Spec.Workload}
	p.disabled = provider.Spec.LifecycleState == api.ExecutionWorkspaceProviderDisabled
	p.admitted = CurrentlyAdmitted(workspace) && !p.disabled
	if p.workload != nil {
		p.invalid = sdk.ValidateWorkspaceWorkload(workspace)
	}
	retirement := workspace.Spec.Retirement
	switch {
	case Deleting(workspace):
		p.intent = remove
	case workspace.Spec.DesiredState == api.ExecutionWorkspaceDesiredQuarantined:
		p.intent = quarantine
	case p.suspended() || retirement != nil && retirement.Action == api.WorkloadRetirementSuspend:
		p.intent = suspend
	case retirement != nil:
		p.intent = stop
	case !p.disabled && !needsRevocation(workspace) && p.workload != nil && p.invalid == nil:
		p.intent = serve
	default:
		p.intent = hold
	}
	p.maintenance = p.intent > serve || p.disabled || needsRevocation(workspace)
	return p
}

func (p *pass) suspended() bool {
	return p.workspace.Spec.DesiredState == api.ExecutionWorkspaceDesiredSuspended
}

func (p *pass) run(ctx context.Context) (Progress, error) {
	p.driver = p.Driver(p.workspace)
	if !p.maintenance {
		if !p.admitted {
			p.err = p.driver.RevokeWithdrawn(ctx, p.key)
			return Waiting, nil
		}
		if p.HasCapacity != nil && p.invalid == nil {
			if fits, err := p.HasCapacity(ctx, p.workspace); err != nil || !fits {
				return Waiting, err
			}
		}
	}
	if err := p.acknowledgeAttachment(ctx); err != nil {
		return Waiting, err
	}
	before := p.workspace.DeepCopy()
	p.observe(ctx)
	if p.err == nil {
		p.act(ctx)
	}
	p.verify(ctx)
	progress := p.publish(before.Status.State)
	return progress, PatchStatus(ctx, p, before, p.workspace)
}

// acknowledgeAttachment precedes Pod startup. This signal lets core establish
// runtime demand; it must not depend on its own bootstrap work.
func (p *pass) acknowledgeAttachment(ctx context.Context) error {
	before := p.workspace.DeepCopy()
	status := &p.workspace.Status
	status.AttachedEpoch = 0
	if p.invalid == nil && p.admitted && !Deleting(p.workspace) && p.workspace.Spec.DesiredState == api.ExecutionWorkspaceDesiredReady {
		status.AttachedEpoch = sdk.AttachmentEpochAcknowledgement(p.workspace)
	}
	// Failed stays terminal; later failure guards read it.
	if p.attached() && status.State != api.ExecutionWorkspaceStateFailed {
		status.State = api.ExecutionWorkspaceStateAttached
	}
	p.condition(api.ConditionWorkspaceAttached, p.attached(), string(api.ReasonAttachmentRevoked),
		"attachment epoch acknowledged; runtime startup is independent", "no attachment epoch is active")
	if reflect.DeepEqual(before.Status, p.workspace.Status) {
		return nil
	}
	return PatchStatus(ctx, p, before, p.workspace)
}

func (p *pass) attached() bool { return p.workspace.Status.AttachedEpoch > 0 }

// observe establishes the instance evidence every operation is fenced by.
func (p *pass) observe(ctx context.Context) {
	if p.err = p.invalid; p.err == nil {
		p.observed, p.err = p.driver.Observe(ctx, p.key)
	}
	if lost, ok := errors.AsType[*LostError](p.err); ok {
		p.observed, p.err = p.driver.RecordFailure(ctx, p.key, lost)
	} else if p.err != nil && !errors.Is(p.err, sdk.ErrNotFound) {
		// The pass will not reach EnsureAllocation's own revocation.
		p.err = errors.Join(p.err, p.driver.RevokeWithdrawn(ctx, p.key))
	}
	if p.workspace.Spec.Retirement != nil || p.intent >= quarantine || p.invalid != nil && p.maintenance {
		// Cleanup uses only this workspace's durable instance fence. A
		// malformed launch intent cannot authorize a different workspace.
		p.observed, p.err = p.recorded(ctx)
	}
	if p.missing = errors.Is(p.err, sdk.ErrNotFound); p.missing {
		if p.err = nil; p.intent != serve {
			// EnsureAllocation proves this itself.
			p.err = p.driver.ProveNoAllocation(ctx, p.key)
		}
		return
	}
	// An unreadable failure record must block every operation.
	p.readFailure(ctx)
}

func (p *pass) recorded(ctx context.Context) (sdk.AllocationObservation, error) {
	record, err := p.driver.Recorded(ctx, p.key)
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	bound := p.workspace.DeepCopy()
	bound.Spec.Workload = &record.Request
	if err := sdk.ValidateWorkspaceWorkload(bound); err != nil {
		return sdk.AllocationObservation{}, err
	}
	if p.workload == nil || p.invalid != nil {
		p.workload = &record.Request
	}
	return record.Observation, nil
}

func (p *pass) readFailure(ctx context.Context) {
	if p.err != nil || p.missing || p.failure != "" {
		return
	}
	record, err := p.driver.Recorded(ctx, p.key)
	switch {
	case errors.Is(err, sdk.ErrNotFound):
		p.err = fmt.Errorf("allocation journal disappeared during observation")
	case err != nil:
		p.err = err
	case p.observed.Key != p.key || record.Observation.Identity != p.observed.Identity:
		p.err = sdk.ErrStaleIdentity
	default:
		p.failure = record.Failure
	}
}

// authorized reports core's exact-instance authorization for an action. It is
// false for a missing allocation: no identity matches.
func (p *pass) authorized(action api.WorkloadRetirementAction) bool {
	return sdk.ValidateWorkloadRetirement(p.workload, &p.observed, p.workspace.Spec.Retirement, action) == nil
}

func (p *pass) act(ctx context.Context) {
	mayStop := p.authorized(api.WorkloadRetirementStop)
	maySuspend := p.authorized(api.WorkloadRetirementSuspend)
	want := p.intent
	if p.failure != "" && want < quarantine {
		// A failed instance never restarts and has no new data to capture, so
		// either exact Stop or Suspend authorization retires it.
		want, mayStop = stop, mayStop || maySuspend
	}
	switch want {
	case remove, quarantine, stop:
		if mayStop {
			p.observed, p.err = p.driver.StopInstance(ctx, p.key, p.observed.Identity)
		}
		// A tombstone can precede the last bookkeeping of its deletion, so a
		// Deleted instance is deleted again until that succeeds too.
		settled := p.observed.State == sdk.AllocationStopped || p.observed.State == sdk.AllocationDeleted
		if want == remove && p.err == nil && settled && p.authorized(api.WorkloadRetirementDelete) {
			p.observed, p.err = p.driver.DeleteAllocation(ctx, p.key, p.observed.Identity, p.workspace.Spec.Lifecycle.DeletionPolicy)
		}
	case suspend:
		if maySuspend {
			p.observed, p.expired, p.err = sdk.SuspendOrStop(ctx, p.driver, p.key, p.observed.Identity, p.workspace.Spec.Retirement)
		}
	case serve:
		p.observed, p.err = p.driver.EnsureAllocation(ctx, *p.workload)
		p.missing = p.missing && p.err != nil
	case hold:
	}
}

// verify rechecks the fence and failure record after the operation: ensuring
// an allocation can itself record a failure.
func (p *pass) verify(ctx context.Context) {
	p.readFailure(ctx)
	if !p.missing {
		p.err = errors.Join(p.err, p.driver.RevokeLive(ctx, p.key))
	}
	if p.observed.State == sdk.AllocationReady && (p.invalid != nil || p.disabled) {
		p.observed.State, p.observed.Startup = sdk.AllocationPending, nil
	}
}

func (p *pass) ready() bool {
	return p.err == nil && !p.missing && p.observed.State == sdk.AllocationReady
}

func (p *pass) publish(previous api.ExecutionWorkspaceState) Progress {
	status := &p.workspace.Status
	status.ObservedGeneration = p.workspace.Generation
	status.ProviderBinding = &api.ExecutionWorkspaceProviderBindingStatus{ContractVersion: api.ContractVersionV1, AdapterVersion: p.Version, BackendAPIVersion: p.Backend}
	status.Endpoints, status.ConnectionSecretRef, status.Disposition = nil, nil, nil
	if p.err != nil {
		// A read failure is not termination. Preserve the exact last fence while
		// withdrawing its startup claim so core cannot keep admission open.
		if status.Allocation != nil && status.Allocation.Key == p.key {
			p.observed = *status.Allocation
			p.observed.State, p.observed.Startup = sdk.AllocationPending, nil
			status.Allocation = &p.observed
		} else {
			status.Allocation, status.ExternalID = nil, ""
		}
	} else if !p.missing {
		status.Allocation, status.ExternalID = &p.observed, p.observed.Identity.AllocationID
	}
	status.State = p.state(previous)
	if status.State == api.ExecutionWorkspaceStateDeleted {
		status.Disposition = p.observed.Disposition
		if p.missing {
			status.Disposition = p.Absent(p.workspace.Spec.Lifecycle.DeletionPolicy)
		}
	}
	p.publishConditions()
	if p.disabled || p.err != nil || p.ready() || p.terminal() {
		return Steady
	}
	return Waiting
}

// state projects the instance onto the shared workspace state.
func (p *pass) state(previous api.ExecutionWorkspaceState) api.ExecutionWorkspaceState {
	gone := p.missing || p.observed.State == sdk.AllocationDeleted
	retired := gone || p.observed.State == sdk.AllocationStopped
	switch {
	case p.err != nil && p.intent < quarantine && (p.failure != "" || previous == api.ExecutionWorkspaceStateFailed):
		// Failed is terminal for the preserved fence: a transient error never
		// makes the instance live again.
		return api.ExecutionWorkspaceStateFailed
	case p.err != nil && p.attached():
		return api.ExecutionWorkspaceStateAttached
	case p.err != nil:
		return api.ExecutionWorkspaceStatePending
	case p.intent == remove && gone:
		return api.ExecutionWorkspaceStateDeleted
	case p.intent == remove:
		return api.ExecutionWorkspaceStateDeleting
	case p.intent == quarantine && retired:
		return api.ExecutionWorkspaceStateQuarantined
	case p.failure != "" && p.intent != quarantine:
		return api.ExecutionWorkspaceStateFailed
	case p.expired:
		// Stopped without data: never Suspended, and no longer suspending.
		return api.ExecutionWorkspaceStatePending
	case p.suspended() && p.observed.State == sdk.AllocationStopped && p.observed.RetainedData != nil:
		return api.ExecutionWorkspaceStateSuspended
	case p.suspended():
		return api.ExecutionWorkspaceStateSuspending
	case p.attached():
		return api.ExecutionWorkspaceStateAttached
	case p.ready():
		return api.ExecutionWorkspaceStateReady
	default:
		return api.ExecutionWorkspaceStatePending
	}
}

// terminal reports a state no further pass can advance.
func (p *pass) terminal() bool {
	switch p.workspace.Status.State {
	case api.ExecutionWorkspaceStateDeleted, api.ExecutionWorkspaceStateSuspended, api.ExecutionWorkspaceStateQuarantined:
		return true
	case api.ExecutionWorkspaceStateFailed:
		// Only an authorized cleanup still needs polling.
		return p.observed.State == sdk.AllocationStopped || !p.authorized(api.WorkloadRetirementStop) && !p.authorized(api.WorkloadRetirementSuspend)
	default:
		return false
	}
}

func (p *pass) condition(kind api.ExecutionWorkspaceConditionType, ok bool, reason, success, failure string) {
	condition := metav1.Condition{Type: string(kind), Status: metav1.ConditionFalse, Reason: reason, Message: failure, ObservedGeneration: p.workspace.Generation}
	if ok {
		condition.Status, condition.Reason, condition.Message = metav1.ConditionTrue, string(api.ReasonReady), success
	}
	sdk.SetCondition(&p.workspace.Status.Conditions, condition)
}

func (p *pass) publishConditions() {
	policy := p.workspace.Spec.Lifecycle.DeletionPolicy
	progressing := string(api.ReasonProgressing)

	reason, message := progressing, "allocation is pending or retired"
	if p.expired {
		reason, message = string(api.ReasonSuspendDeadlineExceeded), sdk.SuspendDeadlineExceededMessage
	}
	p.condition(api.ConditionWorkspaceDataPlaneReady, p.ready() && p.intent <= serve, reason,
		"allocated instance is available for core bootstrap and verification", message)

	p.publishProvisioned(policy)

	// Finalized covers provider cleanup; core verifies its own credentials and
	// retains sole ownership of the workspace finalizer.
	deleted := p.workspace.Status.State == api.ExecutionWorkspaceStateDeleted
	finalized := deleted && sdk.ValidateDeletedDisposition(p.workspace.Status.Disposition, policy) == nil
	reason, message = progressing, "provider cleanup is pending or has not been requested"
	if deleted || p.err != nil && p.intent == remove {
		reason, message = string(api.ReasonCleanupFailed), "provider cleanup could not be verified"
	}
	p.condition(api.ConditionWorkspaceFinalized, finalized, reason,
		"provider-owned cleanup is complete; core finalization remains independent", message)
}

// publishProvisioned records the durable allocation milestone, independently
// of startup readiness.
func (p *pass) publishProvisioned(policy api.ExecutionWorkspaceDeletionPolicy) {
	const recorded = "durable provider allocation is recorded; startup readiness is independent"
	switch {
	case p.err != nil:
		p.unverified(p.reason(ReasonOperationFailed, p.err), "provider allocation could not be verified: "+failureCause(p.err))
	case p.observed.State == sdk.AllocationDeleted && sdk.ValidateDeletedDisposition(p.observed.Disposition, policy) != nil:
		p.unverified(string(api.ReasonProgressing), "provider allocation could not be verified; the last instance fence is preserved")
	case p.failure != "" && p.observed.State != sdk.AllocationDeleted:
		cause := errors.New(p.failure)
		p.condition(api.ConditionWorkspaceProvisioned, false, p.reason(ReasonInstanceFailed, cause), recorded, failureCause(cause))
	default:
		live := !p.missing && p.observed.Identity.Valid() && p.observed.State != sdk.AllocationDeleted
		p.condition(api.ConditionWorkspaceProvisioned, live, string(api.ReasonProgressing), recorded, "provider allocation is absent or fully deleted")
	}
}

// unverified never claims physical absence from an unavailable observation.
func (p *pass) unverified(reason, message string) {
	sdk.SetCondition(&p.workspace.Status.Conditions, metav1.Condition{Type: string(api.ConditionWorkspaceProvisioned), Status: metav1.ConditionUnknown, Reason: reason, Message: message, ObservedGeneration: p.workspace.Generation})
}

func (p *pass) reason(fallback string, cause error) string {
	if p.Reason == nil {
		return fallback
	}
	return p.Reason(fallback, cause)
}

const maxFailureCauseRunes = 256

// failureCause renders a provider error as one bounded status line.
func failureCause(err error) string {
	cause := []rune(strings.Join(strings.Fields(err.Error()), " "))
	if len(cause) > maxFailureCauseRunes {
		cause = append(cause[:maxFailureCauseRunes-1], '…')
	}
	return string(cause)
}

// Reconcile runs a pass for a provider that only polls.
func (r *Workspaces) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	progress, err := r.Pass(ctx, req.NamespacedName)
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: progress.Recheck()}, nil
}

// Recheck is how soon a workspace needs another pass without an event.
func (p Progress) Recheck() time.Duration {
	switch p {
	case Waiting:
		return time.Second
	case Steady:
		return HeartbeatPeriod
	default:
		return 0
	}
}
