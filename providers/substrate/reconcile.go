package substrate

import (
	"cmp"
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
)

const (
	// sandboxRuntimeRestoreFailedReason distinguishes a data restore that
	// crashed under a sandbox runtime other than its checkpoint's.
	sandboxRuntimeRestoreFailedReason = "SandboxRuntimeRestoreFailed"
	// legacyNativeStateReason marks Agent Substrate v0.1.0 provider state,
	// which the v1.0.0 provider never adopts.
	legacyNativeStateReason = "LegacySubstrateV0State"
)

// Reconcile runs one pass and schedules the next.
func (r *ExecutionWorkspaceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	key := req.NamespacedName
	// This pass registers again whatever worker pool it still waits on.
	r.wakes.forget(key)
	var current *pass
	defer func() { current.done() }()
	progress, err := (&kit.Workspaces{
		Client: r.Client, Adapter: adapter,
		Absent: func(api.ExecutionWorkspaceDeletionPolicy) *api.ExecutionWorkspaceDisposition {
			return deletedDisposition(false)
		},
		Reason: failureReason,
		Driver: func(workspace *api.ExecutionWorkspace) kit.Driver {
			current.done()
			current = r.pass(workspace)
			return current
		},
	}).Pass(ctx, key)
	switch {
	case err != nil:
		r.polls.reset(key)
		return ctrl.Result{}, err
	case progress != kit.Waiting:
		r.polls.reset(key)
		r.wakes.forget(key)
		return ctrl.Result{RequeueAfter: progress.Recheck()}, nil
	case current.wait.nativeLag:
		return ctrl.Result{RequeueAfter: r.polls.lag(key)}, nil
	default:
		return ctrl.Result{RequeueAfter: r.polls.next(key)}, nil
	}
}

func failureReason(fallback string, cause error) string {
	switch {
	case errors.Is(cause, errLegacyNativeState):
		return legacyNativeStateReason
	case fallback == kit.ReasonInstanceFailed && strings.HasPrefix(cause.Error(), nativeRestoreRuntimeMismatchPrefix):
		return sandboxRuntimeRestoreFailedReason
	default:
		return fallback
	}
}

// pass is the driver of one reconcile pass. It keeps the journal the pass
// read and verified: only this workspace's own reconcile writes its journal,
// and the workqueue never runs two of them at once, so that snapshot stays
// current until this pass writes.
type pass struct {
	*Lifecycle
	workspace *api.ExecutionWorkspace
	cm        *corev1.ConfigMap
	record    *journalRecord
	observed  sdk.AllocationObservation
	served    bool // the snapshot was used once
	steady    bool // EnsureAllocation had nothing to do
}

func (r *ExecutionWorkspaceReconciler) pass(workspace *api.ExecutionWorkspace) *pass {
	d := New(r.Client, r.Control, r.Config)
	d.challengeClient = r.challengeClient
	d.wait = &workerWait{register: func(pool types.NamespacedName) {
		r.wakes.await(types.NamespacedName{Namespace: workspace.Namespace, Name: workspace.Name}, pool)
	}}
	return &pass{Lifecycle: d, workspace: workspace}
}

func (p *pass) done() {
	if p != nil {
		p.release()
	}
}

// Observe checks the journal marker on the workspace this pass already read.
func (p *pass) Observe(ctx context.Context, key sdk.AllocationKey) (sdk.AllocationObservation, error) {
	cm, record, err := p.Read(ctx, key)
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	observed, err := p.observe(ctx, p.workspace, cm, record)
	if err == nil {
		p.cm, p.record, p.observed = cm, record, observed
	}
	return observed, err
}

// Recorded serves the verified journal once, before any operation, and again
// only when that operation wrote nothing.
func (p *pass) Recorded(ctx context.Context, key sdk.AllocationKey) (*kit.Record, error) {
	if p.record != nil && (p.steady || !p.served) {
		p.served = true
		return &p.record.Record, nil
	}
	return p.Lifecycle.Recorded(ctx, key)
}

// EnsureAllocation skips the repeat of this pass's own verification.
func (p *pass) EnsureAllocation(ctx context.Context, request sdk.WorkloadRequest) (sdk.AllocationObservation, error) {
	if p.steady = p.record != nil && p.steadyReady(ctx, p.record, request); p.steady {
		return p.observed, nil
	}
	return p.Lifecycle.EnsureAllocation(ctx, request)
}

// RevokeLive needs no fresh read when nothing was written since the journal
// was verified and the configuration still admits its credentials.
func (p *pass) RevokeLive(ctx context.Context, key sdk.AllocationKey) error {
	if p.steady && p.withdrawnEgress(p.record) == nil {
		return nil
	}
	return p.Lifecycle.RevokeLive(ctx, key)
}

// steadyReady reports whether EnsureAllocation would change nothing after
// this pass's own Ready observation: every fence it checks holds on what this
// pass read and verified, it would issue no native effect, and its journal
// save would rewrite identical content. The warm follow-up turn, whose only
// change is a new attachment epoch, then publishes its observation without
// repeating the whole verification. Any doubt runs EnsureAllocation.
func (p *pass) steadyReady(ctx context.Context, record *journalRecord, request sdk.WorkloadRequest) bool {
	return p.observed.State == sdk.AllocationReady && p.control != nil && p.endpoint() != "" &&
		record.Request.Sequence == request.Sequence && record.Request.Revision == request.Revision && record.Live() &&
		slices.Contains(p.cm.Finalizers, p.Finalizer()) && record.settled() && reflect.DeepEqual(record.Observation, p.observed) &&
		validateRequest(request) == nil && p.config.admitEgressCredentials(request) == nil && p.admitted(ctx, request) == nil &&
		p.verifySourceTemplate(ctx, record) == nil
}

// settled reports a completed boot with no import, runtime stamp, first-ready
// stamp or suspended reservation left to write.
func (r *journalRecord) settled() bool {
	infrastructure := kit.Present(r.Template.UID, r.Actor.UID, r.Anchor.UID, r.RuntimePool.UID) && !r.RuntimePoolDeleting && len(r.RuntimePoolSpec) != 0 && len(r.SourceSelector) != 0
	booted := r.BootRequested && r.Worker != nil && r.ChallengeSHA256 != "" && r.Timing.ReadyAt != nil
	restored := r.Request.RestoreFrom == nil || r.Request.Sequence != 1
	if r.InheritedCheckpoint != nil {
		restored = restored && r.RestoreRuntime != nil
	}
	return infrastructure && booted && restored && !r.SuspendedReservation
}

// verifySourceTemplate verifies the template the Actor was created from. For
// a resume that is the inherited checkpoint's, already verified this pass.
func (p *pass) verifySourceTemplate(ctx context.Context, record *journalRecord) error {
	source := record.InheritedCheckpoint
	if record.CreateTemplate == record.Template || source != nil && record.CreateTemplate == source.Template && source.Atespace == record.Atespace {
		return nil
	}
	return p.verifyTemplate(ctx, record.Atespace, record.CreateTemplate)
}

// A pending workspace is polled: provider status writes do not change its
// generation, so they trigger no event. Most waits (a worker registering, a
// label reaching its Worker, an Actor leaving a transitional state) end well
// under a second, so polling starts short and backs off to one second. Every
// pass re-reads and re-verifies everything it acts on, so the interval only
// sets how soon the next step is attempted.
const (
	pendingPollInitial = 200 * time.Millisecond
	pendingPollMax     = time.Second
)

// pendingPolls holds, per workspace, the next poll interval of an unbroken run
// of pending passes, and how many native-lag polls that run has used.
// Reconciles of different workspaces and watch events share it. A run ends on
// any non-pending result.
type pendingPolls struct {
	mu        sync.Mutex
	intervals map[types.NamespacedName]time.Duration
	lags      map[types.NamespacedName]int
}

func (p *pendingPolls) next(key types.NamespacedName) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.nextLocked(key)
}

func (p *pendingPolls) nextLocked(key types.NamespacedName) time.Duration {
	if p.intervals == nil {
		p.intervals = map[types.NamespacedName]time.Duration{}
	}
	interval := cmp.Or(p.intervals[key], pendingPollInitial)
	p.intervals[key] = min(2*interval, pendingPollMax)
	return interval
}

// lag is the next poll of a pass that waits only on native state Kubernetes
// already shows: nativeLagPoll for at most nativeLagPolls passes of a run,
// then the ordinary backoff.
func (p *pendingPolls) lag(key types.NamespacedName) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lags == nil {
		p.lags = map[types.NamespacedName]int{}
	}
	if p.lags[key] >= nativeLagPolls {
		return p.nextLocked(key)
	}
	p.lags[key]++
	return nativeLagPoll
}

func (p *pendingPolls) reset(key types.NamespacedName) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.intervals, key)
	delete(p.lags, key)
}

// restart returns the backoff of key's run to pendingPollInitial. It keeps
// the run's native-lag count, so events cannot extend the fast polls.
func (p *pendingPolls) restart(key types.NamespacedName) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.intervals, key)
}
