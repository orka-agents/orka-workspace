// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kit

import (
	"context"
	"fmt"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// HasCoreAdmission reports that core admitted exactly these bindings.
func HasCoreAdmission(workspace *api.ExecutionWorkspace) bool {
	admission := workspace.Spec.CoreAdmission
	return admission != nil && admission.ClassBinding == workspace.Spec.ClassBinding && admission.ProviderBinding == workspace.Spec.ProviderBinding
}

// CurrentlyAdmitted reports that core's admission covers this generation.
func CurrentlyAdmitted(workspace *api.ExecutionWorkspace) bool {
	if !HasCoreAdmission(workspace) || workspace.Spec.CoreAdmission.AdmittedGeneration != workspace.Generation {
		return false
	}
	condition := sdk.FindCondition(workspace.Status.Conditions, string(api.ConditionWorkspaceAdmitted))
	return condition != nil && condition.Status == metav1.ConditionTrue && condition.Reason == string(api.ReasonReady) && condition.ObservedGeneration == workspace.Generation
}

// Deleting reports either form of core's deletion intent.
func Deleting(workspace *api.ExecutionWorkspace) bool {
	return !workspace.DeletionTimestamp.IsZero() || workspace.Spec.DesiredState == api.ExecutionWorkspaceDesiredDeleted
}

// Retiring reports a workspace that will never serve again.
func Retiring(workspace *api.ExecutionWorkspace) bool {
	return Deleting(workspace) || workspace.Spec.DesiredState == api.ExecutionWorkspaceDesiredQuarantined
}

func needsRevocation(workspace *api.ExecutionWorkspace) bool {
	return HasCoreAdmission(workspace) && workspace.Spec.Attachment == nil &&
		(workspace.Status.AttachedEpoch > 0 || sdk.ConditionIsTrue(workspace.Status.Conditions, string(api.ConditionWorkspaceAttached)))
}

// Admitted reads the workspace and provider afresh and requires that core
// currently admits exactly this request on this active provider.
func Admitted(ctx context.Context, c client.Reader, controller string, request sdk.WorkloadRequest) (*api.ExecutionWorkspace, error) {
	workspace, err := Workspace(ctx, c, request.Key)
	if err != nil {
		return nil, err
	}
	if Deleting(workspace) || workspace.Spec.Retirement != nil || workspace.Spec.DesiredState != api.ExecutionWorkspaceDesiredReady || !CurrentlyAdmitted(workspace) {
		return nil, sdk.ErrWorkspaceNotAdmitted
	}
	// Only a request without a runtime may omit the persisted workload: it is
	// a conformance fixture, never launchable.
	if workload := workspace.Spec.Workload; workload != nil {
		if workload.Revision != request.Revision || workload.Sequence != request.Sequence {
			return nil, sdk.ErrWorkspaceNotAdmitted
		}
		if err := sdk.ValidateWorkspaceWorkload(workspace); err != nil {
			return nil, err
		}
	} else if request.Runtime != nil {
		return nil, sdk.ErrWorkspaceNotAdmitted
	}
	provider := &api.ExecutionWorkspaceProvider{}
	if err := c.Get(ctx, types.NamespacedName{Name: workspace.Spec.ProviderBinding.Name}, provider); err != nil {
		return nil, err
	}
	if provider.UID != request.Key.ProviderUID || provider.Spec.ControllerName != controller {
		return nil, sdk.ErrStaleIdentity
	}
	if provider.Spec.LifecycleState == api.ExecutionWorkspaceProviderDisabled || !provider.DeletionTimestamp.IsZero() {
		return nil, sdk.ErrWorkspaceNotAdmitted
	}
	return workspace, nil
}

// Parameters reads the exact provider profile core froze for a request. It
// hashes the stored object, as core does, rather than a typed round trip:
// re-encoding normalizes values and would change the digest.
func Parameters(ctx context.Context, c client.Reader, request sdk.WorkloadRequest, kind schema.GroupVersionKind, profile client.Object) error {
	ref, binding := request.ParametersRef, request.ParametersBinding
	if ref == nil || binding == nil || ref.Group != kind.Group || ref.Kind != kind.Kind {
		return fmt.Errorf("runtime requires immutable %s parameters", kind.Kind)
	}
	raw := &unstructured.Unstructured{}
	raw.SetGroupVersionKind(kind)
	if err := c.Get(ctx, types.NamespacedName{Namespace: request.Key.Namespace, Name: ref.Name}, raw); err != nil {
		return err
	}
	if raw.GetUID() != binding.UID || raw.GetGeneration() != binding.Generation || raw.GetDeletionTimestamp() != nil {
		return sdk.ErrStaleIdentity
	}
	hash, err := sdk.ParametersProfileHash(raw)
	if err != nil {
		return err
	}
	if hash != binding.ProfileHash {
		return fmt.Errorf("%s hash changed: %w", kind.Kind, sdk.ErrStaleIdentity)
	}
	return runtime.DefaultUnstructuredConverter.FromUnstructured(raw.Object, profile)
}
