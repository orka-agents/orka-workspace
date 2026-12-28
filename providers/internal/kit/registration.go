// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kit

import (
	"context"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Registration advertises one provider while its pinned configuration exists.
type Registration struct {
	client.Client
	Adapter
	Native   api.ExecutionWorkspaceBackendStatus
	Features []api.ExecutionWorkspaceFeature
	// Config is the provider's cluster-scoped configuration kind.
	Config schema.GroupVersionKind
	// Served, when set, can withhold a valid configuration. An error keeps the
	// previous advertisement until its heartbeat expires.
	Served func(context.Context) (bool, error)
	Now    func() time.Time
}

// Reconcile publishes or withdraws the advertisement.
func (r *Registration) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	provider := &api.ExecutionWorkspaceProvider{}
	if found, err := Find(ctx, r, req.NamespacedName, provider); !found {
		return ctrl.Result{}, err
	}
	if provider.Spec.ControllerName != r.Controller || !provider.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	uid, err := r.configured(ctx, provider)
	if err != nil {
		return ctrl.Result{}, err
	}
	before := provider.DeepCopy()
	provider.Status = api.ExecutionWorkspaceProviderStatus{Conditions: provider.Status.Conditions, PinnedParametersUID: provider.Status.PinnedParametersUID}
	if uid != "" {
		now := time.Now
		if r.Now != nil {
			now = r.Now
		}
		provider.Status.PinnedParametersUID = uid
		provider.Status.ObservedGeneration = provider.Generation
		provider.Status.Adapter = &api.ExecutionWorkspaceAdapterStatus{Version: r.Version}
		provider.Status.Backend = &r.Native
		provider.Status.SupportedContracts = []string{api.ContractVersionV1, sdk.LifecycleContractV1}
		provider.Status.SupportedFeatures = r.Features
		provider.Status.LastHeartbeat = new(metav1.NewTime(now().UTC()))
	}
	return ctrl.Result{RequeueAfter: HeartbeatPeriod}, PatchStatus(ctx, r, before, provider)
}

// configured returns the UID of the exact live configuration object, empty
// when the provider must not advertise. The first accepted UID stays pinned.
func (r *Registration) configured(ctx context.Context, provider *api.ExecutionWorkspaceProvider) (string, error) {
	ref := provider.Spec.ParametersRef
	if ref.Group != r.Config.Group || ref.Kind != r.Config.Kind || ref.Name == "" {
		return "", nil
	}
	config := &unstructured.Unstructured{}
	config.SetGroupVersionKind(r.Config)
	if found, err := Find(ctx, r, types.NamespacedName{Name: ref.Name}, config); !found {
		return "", err
	}
	uid, pinned := string(config.GetUID()), provider.Status.PinnedParametersUID
	if config.GetDeletionTimestamp() != nil || pinned != "" && pinned != uid {
		return "", nil
	}
	if r.Served != nil {
		if served, err := r.Served(ctx); err != nil || !served {
			return "", err
		}
	}
	return uid, nil
}

// SetupRegistration watches one provider's registrations. Every reconcile
// writes a fresh heartbeat; the generation filter keeps that write from
// feeding back as an event.
func SetupRegistration(mgr ctrl.Manager, name, controller string, r reconcile.Reconciler) error {
	return ctrl.NewControllerManagedBy(mgr).For(&api.ExecutionWorkspaceProvider{}).
		WithEventFilter(predicate.And(sdk.ControllerNamePredicate(controller), predicate.GenerationChangedPredicate{})).
		Named(name + "-execution-workspace-provider").Complete(r)
}
