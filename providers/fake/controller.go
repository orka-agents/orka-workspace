package fake

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	fakeapi "github.com/orka-agents/orka-workspace/providers/fake/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

const (
	FakeWorkspaceControllerName = "fake.workspace.orka.ai"
	fakeProviderConfigKind      = "FakeProviderConfig"
	fakePoolParametersKind      = "FakePoolParameters"
)

var adapter = kit.Adapter{Controller: FakeWorkspaceControllerName, Version: "0.1.0-dev", Backend: "fake.workspace.orka.ai/v1"}

// podFeatures are what Pod mode materializes. Runtime bootstrap and
// authenticated admission remain core-owned; data suspension is fixture-only.
var podFeatures = []api.ExecutionWorkspaceFeature{api.WorkspaceFeaturePools, api.WorkspaceFeatureACPRuntime}

// FakeExecutionWorkspaceProviderReconciler advertises the development Pod
// provider. It owns only registrations with the fake controller name.
type FakeExecutionWorkspaceProviderReconciler struct {
	client.Client
	Now func() time.Time
}

// Reconcile publishes the provider heartbeat.
func (r *FakeExecutionWorkspaceProviderReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return (&kit.Registration{
		Client: r.Client, Adapter: adapter, Now: r.Now, Features: podFeatures,
		Native: api.ExecutionWorkspaceBackendStatus{Version: "kubernetes-pod-v1", APIVersions: []string{adapter.Backend}},
		Config: fakeapi.GroupVersion.WithKind(fakeProviderConfigKind),
	}).Reconcile(ctx, req)
}

// SetupWithManager watches fake registrations.
func (r *FakeExecutionWorkspaceProviderReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return kit.SetupRegistration(mgr, "fake", FakeWorkspaceControllerName, r)
}

// FakeExecutionWorkspacePoolReconciler derives deterministic pool counts from
// concrete workspaces. It does not create provider-native resources.
type FakeExecutionWorkspacePoolReconciler struct {
	client.Client
}

// Reconcile derives every published value from the object being patched, so a
// conflict retry never stamps stale capacity with a newer generation.
func (r *FakeExecutionWorkspacePoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	owned := false
	err := kit.Retry(func() error {
		pool := &api.ExecutionWorkspacePool{}
		if found, err := kit.Find(ctx, r, req.NamespacedName, pool); !found {
			return err
		}
		provider := &api.ExecutionWorkspaceProvider{}
		if found, err := kit.Find(ctx, r, types.NamespacedName{Name: pool.Spec.ProviderRef.Name}, provider); !found || provider.Spec.ControllerName != FakeWorkspaceControllerName {
			return err
		}
		owned = true
		configured, err := r.poolParametersAvailable(ctx, pool)
		if err != nil {
			return err
		}
		workspaces, err := poolAllocations(ctx, r, pool)
		if err != nil {
			return err
		}
		before := pool.DeepCopy()
		publishCapacity(pool, workspaces, configured)
		return kit.PatchStatus(ctx, r, before, pool)
	})
	if err != nil || !owned {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: kit.HeartbeatPeriod}, nil
}

func publishCapacity(pool *api.ExecutionWorkspacePool, workspaces []api.ExecutionWorkspace, configured bool) {
	status, used := &pool.Status, int32(len(workspaces))
	status.ObservedGeneration = pool.Generation
	status.Suspended = 0
	for _, workspace := range workspaces {
		if workspace.Status.State == api.ExecutionWorkspaceStateSuspended {
			status.Suspended++
		}
	}
	status.Allocated = used - status.Suspended
	status.Total = used
	if configured {
		// A downsize never evicts active or suspended workspaces; total may
		// temporarily exceed maxSize.
		status.Total = max(min(pool.Spec.Capacity.MinReady+used, pool.Spec.Capacity.MaxSize), used)
	}
	status.Available = status.Total - used
	condition := func(kind api.ExecutionWorkspaceConditionType, ok bool, failure api.ExecutionWorkspaceConditionReason, yes, no string) {
		value := metav1.Condition{Type: string(kind), Status: metav1.ConditionFalse, Reason: string(failure), Message: no, ObservedGeneration: pool.Generation}
		if ok {
			value.Status, value.Reason, value.Message = metav1.ConditionTrue, string(api.ReasonReady), yes
		}
		sdk.SetCondition(&status.Conditions, value)
	}
	condition(api.ConditionPoolReady, configured, api.ReasonProgressing, "fake pool capacity is reconciled", "fake pool parameters are missing, deleting, or not FakePoolParameters")
	condition(api.ConditionPoolAdmitted, configured && used < pool.Spec.Capacity.MaxSize, api.ReasonCapacityUnavailable, "pool has allocation capacity", "pool capacity is exhausted or unconfigured")
}

// The immutable parametersRef names the pool's namespaced adapter-owned
// configuration identity. Missing, deleting, or foreign objects are not ready.
func (r *FakeExecutionWorkspacePoolReconciler) poolParametersAvailable(ctx context.Context, pool *api.ExecutionWorkspacePool) (bool, error) {
	ref := pool.Spec.ParametersRef
	if ref.Group != fakeapi.GroupVersion.Group || ref.Kind != fakePoolParametersKind || ref.Name == "" {
		return false, nil
	}
	parameters := &fakeapi.FakePoolParameters{}
	found, err := kit.Find(ctx, r, types.NamespacedName{Namespace: pool.Namespace, Name: ref.Name}, parameters)
	if err != nil {
		return false, fmt.Errorf("get fake pool parameters %q: %w", ref.Name, err)
	}
	return found && parameters.DeletionTimestamp == nil && parameters.UID != "", nil
}

// SetupWithManager watches pool capacity requests.
func (r *FakeExecutionWorkspacePoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&api.ExecutionWorkspacePool{}).
		WithEventFilter(predicate.GenerationChangedPredicate{}).Named("fake-execution-workspace-pool").Complete(r)
}

// poolAllocations lists the workspaces core admitted to a pool whose compute
// has not been released.
func poolAllocations(ctx context.Context, c client.Reader, pool *api.ExecutionWorkspacePool) ([]api.ExecutionWorkspace, error) {
	list := &api.ExecutionWorkspaceList{}
	if err := c.List(ctx, list, client.InNamespace(pool.Namespace)); err != nil {
		return nil, fmt.Errorf("list fake workspace pool allocations: %w", err)
	}
	return slices.DeleteFunc(list.Items, func(workspace api.ExecutionWorkspace) bool {
		return !kit.HasCoreAdmission(&workspace) || workspace.Spec.CoreAdmission.PoolBinding == nil ||
			workspace.Spec.CoreAdmission.PoolBinding.UID != pool.UID || computeReleased(&workspace)
	}), nil
}

func computeReleased(workspace *api.ExecutionWorkspace) bool {
	status := workspace.Status
	return kit.Deleting(workspace) && status.ObservedGeneration == workspace.Generation && status.State == api.ExecutionWorkspaceStateDeleted &&
		status.Disposition != nil && (status.Disposition.Compute == api.DispositionDeleted || status.Disposition.Compute == api.DispositionNotApplicable)
}

// FakeExecutionWorkspaceReconciler projects the durable fixture lifecycle into
// shared status and materializes admitted Pods. Core admits ACP runtimes.
type FakeExecutionWorkspaceReconciler struct {
	client.Client
}

// Reconcile runs one pass.
func (r *FakeExecutionWorkspaceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	workspaces := &kit.Workspaces{
		Client: r.Client, Adapter: adapter, Absent: fakeDeletedDisposition, HasCapacity: r.hasCapacity,
		Driver: func(*api.ExecutionWorkspace) kit.Driver { return New(r.Client) },
	}
	return workspaces.Reconcile(ctx, req)
}

// hasCapacity ranks a workspace among its pool's allocations. Provisioned
// workspaces keep their slots even after a downsize; the rest are served
// oldest first.
func (r *FakeExecutionWorkspaceReconciler) hasCapacity(ctx context.Context, workspace *api.ExecutionWorkspace) (bool, error) {
	pool, err := r.capacityPool(ctx, workspace)
	if err != nil || pool == nil {
		return err == nil, err
	}
	allocations, err := poolAllocations(ctx, r, pool)
	if err != nil {
		return false, err
	}
	provisioned := func(candidate *api.ExecutionWorkspace) bool {
		return candidate.Status.State != "" || candidate.Spec.CoreAdmission.PoolBinding.Generation < pool.Generation
	}
	found, ahead := false, int32(0)
	for i := range allocations {
		candidate := &allocations[i]
		switch {
		case candidate.UID == workspace.UID && provisioned(candidate):
			return true, nil
		case candidate.UID == workspace.UID:
			found = true
		case provisioned(candidate) || !kit.Retiring(candidate) && createdBefore(candidate, workspace):
			ahead++
		}
	}
	return found && ahead < pool.Spec.Capacity.MaxSize, nil
}

func createdBefore(a, b *api.ExecutionWorkspace) bool {
	return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), strings.Compare(a.Name, b.Name)) < 0
}

// capacityPool returns the pool whose capacity still constrains a workspace.
// Core already reserved an immutable pool identity; deletion or replacement
// of that pool must not strand the workspace.
func (r *FakeExecutionWorkspaceReconciler) capacityPool(ctx context.Context, workspace *api.ExecutionWorkspace) (*api.ExecutionWorkspacePool, error) {
	pool := &api.ExecutionWorkspacePool{}
	if binding := workspace.Spec.CoreAdmission.PoolBinding; binding != nil {
		found, err := kit.Find(ctx, r, types.NamespacedName{Namespace: workspace.Namespace, Name: binding.Name}, pool)
		if err != nil || !found || pool.UID != binding.UID {
			return nil, err
		}
		return pool, nil
	}
	class := &api.ExecutionWorkspaceClass{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: workspace.Namespace, Name: workspace.Spec.ClassBinding.Name}, class); err != nil {
		return nil, fmt.Errorf("get fake workspace class for capacity: %w", err)
	}
	if class.Spec.PoolRef == nil {
		return nil, nil
	}
	return pool, r.Get(ctx, types.NamespacedName{Namespace: workspace.Namespace, Name: class.Spec.PoolRef.Name}, pool)
}

// SetupWithManager watches workspaces and their journals.
func (r *FakeExecutionWorkspaceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := format.SetupProtection(mgr, journals(r.Client)); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).For(&api.ExecutionWorkspace{}).Named("fake-execution-workspace").Complete(r)
}
