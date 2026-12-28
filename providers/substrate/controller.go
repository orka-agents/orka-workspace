package substrate

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	profile "github.com/orka-agents/orka-workspace/providers/substrate/api/v1alpha1"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

var adapter = kit.Adapter{Controller: ControllerName, Version: AdapterVersion, Backend: BackendAPIVersion}

// ProviderReconciler advertises Agent Substrate registrations.
type ProviderReconciler struct {
	client.Client
	Config Config
}

// Reconcile publishes the provider heartbeat, or withdraws it while native
// control is not configured.
func (r *ProviderReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	advertised := slices.DeleteFunc(slices.Clone(features), func(feature api.ExecutionWorkspaceFeature) bool {
		return feature == api.WorkspaceFeatureEgressCredentialInjection && !r.Config.EgressCredentialInjectionEnabled()
	})
	return (&kit.Registration{
		Client: r.Client, Adapter: adapter, Features: advertised,
		Native: api.ExecutionWorkspaceBackendStatus{Version: UpstreamCommit, APIVersions: []string{BackendAPIVersion}},
		Config: profile.GroupVersion.WithKind("SubstrateProviderConfig"),
		Served: func(context.Context) (bool, error) { return r.Config.Validate() == nil, nil },
	}).Reconcile(ctx, req)
}

// SetupWithManager watches Agent Substrate registrations.
func (r *ProviderReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return kit.SetupRegistration(mgr, "substrate", ControllerName, r)
}

// Workspace reconcile concurrency. The workqueue never runs two reconciles
// of one workspace at once; reconciles of different workspaces share only
// thread-safe clients and resourceVersion-preconditioned writes (spare
// claims, shared ledgers, the suspended-occupancy ledger), so they may run
// in parallel. Each pass makes several blocking native calls, so a single
// worker serializes concurrent cold starts behind each other.
const (
	DefaultMaxConcurrentReconciles = 8
	MaxMaxConcurrentReconciles     = 32
)

// ValidateMaxConcurrentReconciles bounds the workspace reconcile concurrency.
func ValidateMaxConcurrentReconciles(n int) error {
	if n < 1 || n > MaxMaxConcurrentReconciles {
		return fmt.Errorf("--max-concurrent-reconciles must be from 1 to %d", MaxMaxConcurrentReconciles)
	}
	return nil
}

// ExecutionWorkspaceReconciler drives workspaces bound to Agent Substrate.
type ExecutionWorkspaceReconciler struct {
	client.Client
	Control pb.ControlClient
	Config  Config
	// MaxConcurrentReconciles bounds parallel reconciles of different
	// workspaces; zero selects DefaultMaxConcurrentReconciles.
	MaxConcurrentReconciles int

	polls pendingPolls
	// wakes maps worker pool events to the workspaces waiting on them.
	wakes workerWakes
	// challengeClient replaces the router challenge reader in tests.
	challengeClient challengeGetter
}

func (r *ExecutionWorkspaceReconciler) maxConcurrentReconciles() int {
	return cmp.Or(r.MaxConcurrentReconciles, DefaultMaxConcurrentReconciles)
}

// SetupWithManager watches workspaces, their journals and worker readiness.
func (r *ExecutionWorkspaceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := format.SetupProtection(mgr, journals(r.Client)); err != nil {
		return err
	}
	if err := ValidateMaxConcurrentReconciles(r.maxConcurrentReconciles()); err != nil {
		return err
	}
	// Workspace events wake only on spec generation changes; the provider's
	// own status writes do not. Worker Pod and WorkerPool events wake only
	// the workspaces whose pass waits on that pool (worker_wakes.go).
	wake := handler.EnqueueRequestsFromMapFunc(r.wakeWorkerWaiters)
	return ctrl.NewControllerManagedBy(mgr).
		For(&api.ExecutionWorkspace{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&corev1.Pod{}, wake).
		Watches(poolObject(), wake).
		WithOptions(controller.Options{MaxConcurrentReconciles: r.maxConcurrentReconciles()}).
		Named("substrate-execution-workspace").
		Complete(r)
}
