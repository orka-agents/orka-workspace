// Package conformance checks the required lifecycle contract through public
// provider operations. Providers supply an admitted fixture and a factory that
// reconnects to the same durable store. No testing.T is needed by provider CLIs.
package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	workspacev1alpha1 "github.com/orka-agents/orka-workspace/api/v1alpha1"
	workspaceprovider "github.com/orka-agents/orka-workspace/sdk"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// AdmitRequest updates the isolated test fixture's core-owned admitted request.
// Production providers must never grant this admission themselves.
type AdmitRequest func(context.Context, workspaceprovider.WorkloadRequest) error

var deleteAll = workspacev1alpha1.ExecutionWorkspaceDeletionPolicy{
	ProviderResources: workspacev1alpha1.WorkspaceDeletionActionDelete,
	PersistentVolumes: workspacev1alpha1.WorkspaceDeletionActionDelete,
	Checkpoints:       workspacev1alpha1.WorkspaceDeletionActionDelete,
}

// suite drives one fixture. Every operation reconnects through the factory,
// as if the provider had restarted and its last response was lost.
type suite struct {
	context.Context
	factory func() workspaceprovider.Lifecycle
}

type observation = workspaceprovider.AllocationObservation

func withDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, 30*time.Second)
}

// until repeats an operation until it observes state.
func (s suite) until(state workspaceprovider.AllocationState, operation func() (observation, error)) (observation, error) {
	for {
		if err := s.Err(); err != nil {
			return observation{}, err
		}
		observed, err := operation()
		if err != nil || observed.State == state {
			return observed, err
		}
		select {
		case <-s.Done():
			return observed, s.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// ready ensures a request and validates its startup evidence.
func (s suite) ready(request workspaceprovider.WorkloadRequest) (observation, error) {
	observed, err := s.until(workspaceprovider.AllocationReady, func() (observation, error) {
		return s.factory().EnsureAllocation(s, request)
	})
	if err != nil {
		return observed, fmt.Errorf("ensure allocation: %w", err)
	}
	return observed, workspaceprovider.ValidateStartup(request, observed)
}

// stillReady requires the same instance after a restart or rejected operation.
func (s suite) stillReady(request workspaceprovider.WorkloadRequest, identity workspaceprovider.InstanceIdentity) error {
	observed, err := s.factory().Observe(s, request.Key)
	if err != nil {
		return fmt.Errorf("observe after restart or rejected operation: %w", err)
	}
	if observed.Identity != identity {
		return fmt.Errorf("read-only observation changed instance identity")
	}
	return workspaceprovider.ValidateStartup(request, observed)
}

// retired requires an exact fence without startup evidence.
func retired(request workspaceprovider.WorkloadRequest, identity workspaceprovider.InstanceIdentity, state workspaceprovider.AllocationState, observed observation, err error) error {
	switch {
	case err != nil:
		return fmt.Errorf("retirement to %s: %w", state, err)
	case observed.Sequence != request.Sequence || observed.Identity != identity || observed.Key != request.Key || observed.State != state || observed.Startup != nil:
		return fmt.Errorf("retirement to %s changed the exact fence or kept startup evidence", state)
	default:
		return nil
	}
}

func (s suite) stop(request workspaceprovider.WorkloadRequest, identity workspaceprovider.InstanceIdentity) error {
	observed, err := s.until(workspaceprovider.AllocationStopped, func() (observation, error) {
		return s.factory().StopInstance(s, request.Key, identity)
	})
	return retired(request, identity, workspaceprovider.AllocationStopped, observed, err)
}

func (s suite) delete(request workspaceprovider.WorkloadRequest, identity workspaceprovider.InstanceIdentity) error {
	observed, err := s.until(workspaceprovider.AllocationDeleted, func() (observation, error) {
		return s.factory().DeleteAllocation(s, request.Key, identity, deleteAll)
	})
	if err := retired(request, identity, workspaceprovider.AllocationDeleted, observed, err); err != nil {
		return err
	}
	return workspaceprovider.ValidateDeletedDisposition(observed.Disposition, deleteAll)
}

// noResurrection retries a retired request, which must keep its tombstone.
func (s suite) noResurrection(request workspaceprovider.WorkloadRequest, identity workspaceprovider.InstanceIdentity, state workspaceprovider.AllocationState) error {
	if _, err := s.factory().EnsureAllocation(s, request); err != nil && !errors.Is(err, workspaceprovider.ErrRequestConflict) {
		return fmt.Errorf("retry retired request: %w", err)
	}
	observed, err := s.factory().Observe(s, request.Key)
	return retired(request, identity, state, observed, err)
}

// suspendable is the optional capability; it is an error to check it on a
// provider that does not implement it.
func (s suite) suspendable() (workspaceprovider.SuspendableLifecycle, error) {
	driver, ok := s.factory().(workspaceprovider.SuspendableLifecycle)
	if !ok {
		return nil, fmt.Errorf("provider has no suspension capability")
	}
	return driver, nil
}

func (s suite) suspend(request workspaceprovider.WorkloadRequest, identity workspaceprovider.InstanceIdentity, notAfter *metav1.Time) (observation, error) {
	driver, err := s.suspendable()
	if err != nil {
		return observation{}, err
	}
	return driver.SuspendInstance(s, request.Key, identity, notAfter)
}

// Check consumes one fresh admitted fixture through deletion. Each factory call
// represents a provider restart: it must reconnect to the same durable backend.
// Callers must set a deadline appropriate for that backend. The suite does not
// advertise optional capabilities or certify a provider's startup attestation.
func Check(ctx context.Context, factory func() workspaceprovider.Lifecycle, request workspaceprovider.WorkloadRequest) error {
	ctx, cancel := withDeadline(ctx)
	defer cancel()
	s := suite{ctx, factory}
	if err := request.Validate(); err != nil {
		return fmt.Errorf("fixture: %w", err)
	}
	if factory() == nil {
		return fmt.Errorf("factory returned no provider")
	}
	if _, err := factory().Observe(s, request.Key); !errors.Is(err, workspaceprovider.ErrNotFound) {
		return fmt.Errorf("fresh fixture must not exist: %v", err)
	}
	// Discard a successful create response, as if it were lost in transit, and
	// retry with a newly constructed driver. This must recover the same instance.
	created, err := factory().EnsureAllocation(s, request)
	if err != nil {
		return fmt.Errorf("ensure allocation: %w", err)
	}
	identity := created.Identity
	if identity.AllocationID == "" || identity.InstanceID == "" {
		return fmt.Errorf("ensure returned no allocation/instance identity")
	}
	observed, err := s.ready(request)
	if err != nil {
		return err
	}
	if observed.Identity != identity {
		return fmt.Errorf("ensure created a different instance after a lost response")
	}
	for _, rejected := range []func() error{
		func() error { return nil },
		func() error { return s.rejectsChangedRequest(request) },
		func() error { return s.rejectsForeignFences(request, identity) },
	} {
		if err := rejected(); err != nil {
			return err
		}
		if err := s.stillReady(request, identity); err != nil {
			return err
		}
	}
	// Discard a successful stop and delete response too: even an operation that
	// finished on its first call must be repeatable.
	if _, err := factory().StopInstance(s, request.Key, identity); err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	if err := s.stop(request, identity); err != nil {
		return err
	}
	if err := s.noResurrection(request, identity, workspaceprovider.AllocationStopped); err != nil {
		return err
	}
	if _, err := factory().DeleteAllocation(s, request.Key, identity, deleteAll); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	if err := s.delete(request, identity); err != nil {
		return err
	}
	if err := s.noResurrection(request, identity, workspaceprovider.AllocationDeleted); err != nil {
		return err
	}
	if _, err := factory().EnsureAllocation(s, nextRequest(request, identity, nil)); err == nil {
		return fmt.Errorf("deleted allocation accepted another sequence")
	}
	return nil
}

func (s suite) rejectsChangedRequest(request workspaceprovider.WorkloadRequest) (err error) {
	changed := copyRequest(request)
	changed.Args = append(changed.Args, "different-request")
	if changed.Runtime != nil {
		for i := range changed.Runtime.Template.Spec.Containers {
			if container := &changed.Runtime.Template.Spec.Containers[i]; container.Name == changed.Runtime.ContainerName {
				container.Args = changed.Args
			}
		}
	}
	if changed.Revision, err = workspaceprovider.WorkloadRevision(changed); err != nil {
		return err
	}
	if _, err := s.factory().EnsureAllocation(s, changed); !errors.Is(err, workspaceprovider.ErrRequestConflict) {
		return fmt.Errorf("changed immutable request was not rejected: %v", err)
	}
	return nil
}

func (s suite) rejectsForeignFences(request workspaceprovider.WorkloadRequest, identity workspaceprovider.InstanceIdentity) error {
	driver := s.factory()
	workspace, provider := request.Key, request.Key
	workspace.WorkspaceUID += "-replacement"
	provider.ProviderUID += "-replacement"
	if _, err := driver.Observe(s, workspace); err == nil {
		return fmt.Errorf("foreign workspace UID observed an allocation")
	}
	for _, foreign := range []workspaceprovider.AllocationKey{workspace, provider} {
		if _, err := driver.StopInstance(s, foreign, identity); err == nil {
			return fmt.Errorf("foreign workspace or provider UID stopped an allocation")
		}
	}
	instance, allocation, revision := identity, identity, identity
	instance.InstanceID, allocation.AllocationID, revision.RequestRevision = "stale", "stale", "stale"
	for _, stale := range []workspaceprovider.InstanceIdentity{instance, allocation, revision} {
		if _, err := driver.StopInstance(s, request.Key, stale); !errors.Is(err, workspaceprovider.ErrStaleIdentity) {
			return fmt.Errorf("stale stop was not rejected: %v", err)
		}
		if _, err := driver.DeleteAllocation(s, request.Key, stale, deleteAll); !errors.Is(err, workspaceprovider.ErrStaleIdentity) {
			return fmt.Errorf("stale deletion was not rejected: %v", err)
		}
	}
	if _, err := driver.DeleteAllocation(s, request.Key, identity, deleteAll); !errors.Is(err, workspaceprovider.ErrInstanceRunning) {
		return fmt.Errorf("deletion before observed stop was not rejected: %v", err)
	}
	return nil
}

func copyRequest(request workspaceprovider.WorkloadRequest) workspaceprovider.WorkloadRequest {
	data, _ := json.Marshal(request)
	var copied workspaceprovider.WorkloadRequest
	_ = json.Unmarshal(data, &copied)
	return copied
}

func nextRequest(request workspaceprovider.WorkloadRequest, previous workspaceprovider.InstanceIdentity, retained *workspaceprovider.RetainedDataReference) workspaceprovider.WorkloadRequest {
	next := copyRequest(request)
	next.Sequence++
	next.PreviousInstance = &previous
	next.RetainedData = retained
	next.Revision, _ = workspaceprovider.WorkloadRevision(next)
	return next
}

// CheckReplacement consumes a fresh fixture through two sequences. Supply
// admit when the fixture stores each requested workload on an admitted object.
func CheckReplacement(ctx context.Context, factory func() workspaceprovider.Lifecycle, request workspaceprovider.WorkloadRequest, admit AdmitRequest) error {
	return checkContinuation(ctx, factory, request, admit, false)
}

// CheckSuspension separately tests the optional data-suspension interface.
// It must not be used to certify persistence for a provider's simulation mode.
func CheckSuspension(ctx context.Context, factory func() workspaceprovider.Lifecycle, request workspaceprovider.WorkloadRequest, admit AdmitRequest) error {
	return checkContinuation(ctx, factory, request, admit, true)
}

func checkContinuation(ctx context.Context, factory func() workspaceprovider.Lifecycle, request workspaceprovider.WorkloadRequest, admit AdmitRequest, suspend bool) error {
	ctx, cancel := withDeadline(ctx)
	defer cancel()
	s := suite{ctx, factory}
	if admit == nil {
		admit = func(context.Context, workspaceprovider.WorkloadRequest) error { return nil }
	}
	first, err := s.ready(request)
	if err != nil {
		return err
	}
	if _, err := factory().EnsureAllocation(s, nextRequest(request, first.Identity, nil)); err == nil {
		return fmt.Errorf("running predecessor accepted another sequence")
	}
	var retained *workspaceprovider.RetainedDataReference
	if suspend {
		// Start the suspension inside its window, then keep retrying after the
		// window closed: a suspension started in time must still finish.
		window := metav1.NewTime(time.Now().Add(time.Hour))
		if retained, err = s.retain(request, first.Identity, &window); err != nil {
			return err
		}
	} else if err := s.stop(request, first.Identity); err != nil {
		return err
	}
	next := nextRequest(request, first.Identity, retained)
	if err := admit(s, next); err != nil {
		return err
	}
	second, err := s.ready(next)
	if err != nil {
		return err
	}
	if second.Identity.InstanceID == first.Identity.InstanceID {
		return fmt.Errorf("new sequence reused retired instance identity")
	}
	if _, err := factory().StopInstance(s, request.Key, first.Identity); !errors.Is(err, workspaceprovider.ErrStaleIdentity) {
		return fmt.Errorf("old instance could stop its successor: %v", err)
	}
	old, err := factory().EnsureAllocation(s, request)
	if err := retired(request, first.Identity, workspaceprovider.AllocationStopped, old, err); err != nil {
		return fmt.Errorf("old request lost its retirement tombstone: %w", err)
	}
	if err := s.stillReady(next, second.Identity); err != nil {
		return err
	}
	if !suspend {
		if err := s.stop(next, second.Identity); err != nil {
			return fmt.Errorf("successor termination changed its exact fence: %w", err)
		}
	} else if err := s.rejectsForgedLineage(next, second.Identity, admit); err != nil {
		return err
	}
	return s.delete(next, second.Identity)
}

// retain suspends an instance and returns its verified lineage. With a window,
// every retry and one repeat run after it closed. A call that returns without
// error has started the suspension (see SuspensionController).
func (s suite) retain(request workspaceprovider.WorkloadRequest, identity workspaceprovider.InstanceIdentity, window *metav1.Time) (*workspaceprovider.RetainedDataReference, error) {
	notAfter := window
	observed, err := s.until(workspaceprovider.AllocationStopped, func() (observation, error) {
		observed, err := s.suspend(request, identity, notAfter)
		if window != nil {
			notAfter = expiredWindow()
		}
		return observed, err
	})
	if err := retired(request, identity, workspaceprovider.AllocationStopped, observed, err); err != nil {
		return nil, err
	}
	retained := observed.RetainedData
	if retained == nil || !retained.Valid() || retained.SourceInstance != identity {
		return nil, fmt.Errorf("suspension lacks verified retained lineage")
	}
	if window == nil {
		return retained, nil
	}
	again, err := s.suspend(request, identity, expiredWindow())
	if err != nil || again.State != workspaceprovider.AllocationStopped || again.RetainedData == nil || *again.RetainedData != *retained {
		return nil, fmt.Errorf("a suspension completed in time was not stable after its window closed: %v", err)
	}
	return retained, nil
}

// rejectsForgedLineage runs last. Persisting the admitted adversarial request
// consumes the next immutable sequence, so the resume fixture cannot be
// repaired by admitting a different request at that same sequence.
func (s suite) rejectsForgedLineage(request workspaceprovider.WorkloadRequest, identity workspaceprovider.InstanceIdentity, admit AdmitRequest) error {
	retained, err := s.retain(request, identity, nil)
	if err != nil {
		return err
	}
	forged := *retained
	forged.ID += "-foreign"
	next := nextRequest(request, identity, &forged)
	if err := admit(s, next); err != nil {
		return err
	}
	if _, err := s.factory().EnsureAllocation(s, next); err == nil {
		return fmt.Errorf("forged retained lineage was accepted")
	}
	observed, err := s.factory().Observe(s, request.Key)
	if err := retired(request, identity, workspaceprovider.AllocationStopped, observed, err); err != nil {
		return err
	}
	if observed.RetainedData == nil || *observed.RetainedData != *retained {
		return fmt.Errorf("rejected retained lineage changed its predecessor")
	}
	return nil
}

// expiredWindow is well past any provider's clock skew allowance.
func expiredWindow() *metav1.Time {
	return new(metav1.NewTime(time.Now().Add(-time.Hour)))
}

// CheckSuspendDeadline consumes a fresh fixture whose provider observes core's
// Suspend authorization only after its NotAfter. The provider must refuse to
// start the suspension with ErrSuspendDeadlineExceeded, leave the exact
// instance untouched, and keep refusing after the fallback Stop. The instance
// must end stopped with no retained data, so it is never reported suspended.
func CheckSuspendDeadline(ctx context.Context, factory func() workspaceprovider.Lifecycle, request workspaceprovider.WorkloadRequest) error {
	ctx, cancel := withDeadline(ctx)
	defer cancel()
	s := suite{ctx, factory}
	ready, err := s.ready(request)
	if err != nil {
		return err
	}
	if _, err := s.suspend(request, ready.Identity, expiredWindow()); !errors.Is(err, workspaceprovider.ErrSuspendDeadlineExceeded) {
		return fmt.Errorf("suspension started after its authorization expired: %v", err)
	}
	// Refusal must not have begun any retirement: the instance still serves.
	if err := s.stillReady(request, ready.Identity); err != nil {
		return fmt.Errorf("refused late suspension changed the instance: %w", err)
	}
	authorization := &workspaceprovider.WorkloadRetirement{Sequence: request.Sequence, Identity: ready.Identity, Action: workspacev1alpha1.WorkloadRetirementSuspend, NotAfter: expiredWindow()}
	exceeded := false
	stopped, err := s.until(workspaceprovider.AllocationStopped, func() (observed observation, err error) {
		driver, err := s.suspendable()
		if err != nil {
			return observed, err
		}
		observed, exceeded, err = workspaceprovider.SuspendOrStop(s, driver, request.Key, ready.Identity, authorization)
		return observed, err
	})
	if err := retired(request, ready.Identity, workspaceprovider.AllocationStopped, stopped, err); err != nil {
		return fmt.Errorf("fallback stop after an expired suspend authorization: %w", err)
	}
	if !exceeded || stopped.RetainedData != nil {
		return fmt.Errorf("an expired suspend authorization was not reported as exceeded, or published retained data")
	}
	// A restarted provider still refuses and reports the same stopped instance.
	if _, err := s.suspend(request, ready.Identity, expiredWindow()); !errors.Is(err, workspaceprovider.ErrSuspendDeadlineExceeded) {
		return fmt.Errorf("expired suspend authorization was not refused after the fallback stop: %v", err)
	}
	observed, err := factory().Observe(s, request.Key)
	if err := retired(request, ready.Identity, workspaceprovider.AllocationStopped, observed, err); err != nil {
		return err
	}
	if observed.RetainedData != nil {
		return fmt.Errorf("stopped instance after an expired suspend authorization was reported suspended")
	}
	return s.delete(request, ready.Identity)
}
