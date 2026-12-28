// Copyright (c) 2026. MIT License - see LICENSE file for details.

package workspaceprovider

import (
	"context"
	"errors"
	"fmt"
	"time"

	workspacev1alpha1 "github.com/orka-agents/orka-workspace/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ValidateWorkloadTransition checks core's sequence update against the last
// provider observation. Providers must apply the same check against their durable
// journal, then verify retained backend resources before any cold resume effects.
// A same-request retry is harmless, including after retirement; it never grants
// authority to restart that retired request.
func ValidateWorkloadTransition(previous *WorkloadRequest, next WorkloadRequest, observed *AllocationObservation, requireRetainedData bool) error {
	if err := next.Validate(); err != nil {
		return err
	}
	if previous == nil {
		if next.Sequence != 1 || next.PreviousInstance != nil || next.RetainedData != nil {
			return ErrRequestConflict
		}
		return nil
	}
	if err := previous.Validate(); err != nil {
		return fmt.Errorf("invalid previous request: %w", err)
	}
	if next.Key != previous.Key {
		return ErrStaleIdentity
	}
	if next.Sequence == previous.Sequence && next.Revision == previous.Revision {
		return nil
	}
	if next.Sequence != previous.Sequence+1 || next.PreviousInstance == nil {
		return ErrRequestConflict
	}
	if err := validateStopped(*previous, next, observed, requireRetainedData); err != nil {
		return err
	}
	// A workload incarnation may rotate its pool and bootstrap material. Class
	// identity and provider parameters remain frozen for the workspace lifetime.
	if !sameValue(classBinding(previous), classBinding(&next)) || !sameValue(previous.RestoreFrom, next.RestoreFrom) ||
		!sameValue(previous.ParametersRef, next.ParametersRef) || !sameValue(previous.ParametersBinding, next.ParametersBinding) {
		return ErrRequestConflict
	}
	return nil
}

func classBinding(request *WorkloadRequest) *workspacev1alpha1.ImmutableObjectBinding {
	if request.Runtime == nil {
		return nil
	}
	return &request.Runtime.ClassBinding
}

// sameValue compares optional immutable values.
func sameValue[T comparable](a, b *T) bool {
	return a == b || a != nil && b != nil && *a == *b
}

// ValidateWorkspaceWorkload checks the persisted handoff's immutable object
// bindings. Current-generation core admission remains a separate prerequisite.
func ValidateWorkspaceWorkload(workspace *workspacev1alpha1.ExecutionWorkspace) error {
	if workspace == nil || workspace.Spec.Workload == nil {
		return fmt.Errorf("workspace has no workload request")
	}
	request := workspace.Spec.Workload
	if err := request.Validate(); err != nil {
		return err
	}
	if request.Key.Namespace != workspace.Namespace || request.Key.Name != workspace.Name ||
		request.Key.WorkspaceUID != workspace.UID || request.Key.ProviderUID != workspace.Spec.ProviderBinding.UID {
		return ErrStaleIdentity
	}
	if request.Runtime != nil && request.Runtime.ClassBinding != workspace.Spec.ClassBinding {
		return ErrStaleIdentity
	}
	return nil
}

// ValidateWorkloadRetirement checks core's exact-instance authorization. Provider
// controllers must call this before responding to desiredState with a physical
// retirement operation. An absent authorization means drain is still pending.
func ValidateWorkloadRetirement(request *WorkloadRequest, observed *AllocationObservation, retirement *WorkloadRetirement, action WorkloadRetirementAction) error {
	if request == nil || observed == nil || retirement == nil {
		return fmt.Errorf("exact-instance retirement authorization is pending")
	}
	if err := request.Validate(); err != nil {
		return err
	}
	if action != workspacev1alpha1.WorkloadRetirementStop && action != workspacev1alpha1.WorkloadRetirementSuspend && action != workspacev1alpha1.WorkloadRetirementDelete {
		return fmt.Errorf("unknown retirement action")
	}
	if retirement.Sequence != request.Sequence || observed.Sequence != request.Sequence || observed.Key != request.Key ||
		retirement.Identity != observed.Identity || !retirement.Identity.Valid() || retirement.Identity.RequestRevision != request.Revision {
		return ErrStaleIdentity
	}
	if retirement.Action != action && !(retirement.Action == workspacev1alpha1.WorkloadRetirementDelete && action == workspacev1alpha1.WorkloadRetirementStop) {
		return fmt.Errorf("retirement action is not authorized")
	}
	return nil
}

// SuspendDeadlineClockSkew is how far a provider's clock may trail core's.
// Providers treat a Suspend authorization as expired this long before its
// NotAfter, so a slow clock cannot start a suspension after core's deadline.
const SuspendDeadlineClockSkew = 5 * time.Second

// SuspendDeadlineExceeded reports whether a provider observing now must not
// start a suspension bounded by notAfter. A nil notAfter never expires.
func SuspendDeadlineExceeded(notAfter *metav1.Time, now time.Time) bool {
	return notAfter != nil && !now.Add(SuspendDeadlineClockSkew).Before(notAfter.Time)
}

// SuspendDeadlineExceededMessage accompanies ReasonSuspendDeadlineExceeded on
// the DataPlaneReady condition.
// It does not claim termination; the allocation state reports that.
const SuspendDeadlineExceededMessage = "suspend authorization expired before suspension started; the instance is retired through Stop and its data is not retained"

// SuspendableLifecycle is a provider that can both stop and suspend.
type SuspendableLifecycle interface {
	Lifecycle
	SuspensionController
}

// SuspendOrStop performs core's validated Suspend authorization for the exact
// instance. When the provider reports that the authorization's NotAfter passed
// before any suspension started, it stops the instance instead and returns
// deadlineExceeded, so the caller can report ReasonSuspendDeadlineExceeded:
// the stopped instance carries no retained data. Callers validate the
// authorization with ValidateWorkloadRetirement first.
func SuspendOrStop(ctx context.Context, driver SuspendableLifecycle, key AllocationKey, identity InstanceIdentity, retirement *WorkloadRetirement) (observed AllocationObservation, deadlineExceeded bool, err error) {
	if retirement == nil || retirement.Action != workspacev1alpha1.WorkloadRetirementSuspend {
		return AllocationObservation{}, false, fmt.Errorf("retirement action is not authorized")
	}
	observed, err = driver.SuspendInstance(ctx, key, identity, retirement.NotAfter)
	if !errors.Is(err, ErrSuspendDeadlineExceeded) {
		return observed, false, err
	}
	observed, err = driver.StopInstance(ctx, key, identity)
	if err == nil && observed.RetainedData != nil {
		return observed, true, fmt.Errorf("fallback stop after an expired suspend authorization published retained data")
	}
	return observed, true, err
}

// validateStopped proves next continues the exact instance that stopped.
func validateStopped(previous, next WorkloadRequest, observed *AllocationObservation, requireRetainedData bool) error {
	if observed == nil || observed.Key != previous.Key || observed.Sequence != previous.Sequence ||
		observed.Identity.RequestRevision != previous.Revision || !observed.Identity.Valid() ||
		*next.PreviousInstance != observed.Identity {
		return ErrStaleIdentity
	}
	if observed.State != AllocationStopped || observed.Startup != nil {
		return ErrInstanceRunning
	}
	if requireRetainedData && (next.RetainedData == nil || observed.RetainedData == nil) {
		return fmt.Errorf("cold resume requires verified retained data")
	}
	retained := observed.RetainedData
	if !sameValue(retained, next.RetainedData) || retained != nil && (!retained.Valid() || retained.SourceInstance != observed.Identity) {
		return fmt.Errorf("retained data does not match the exact stopped instance")
	}
	return nil
}
