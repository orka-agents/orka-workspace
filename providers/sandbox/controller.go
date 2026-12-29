package sandbox

import (
	"context"
	"slices"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	profilev1alpha1 "github.com/orka-agents/orka-workspace/providers/sandbox/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

var adapter = kit.Adapter{Controller: ControllerName, Version: AdapterVersion, Backend: "agents.x-k8s.io/v1beta1"}

var features = []api.ExecutionWorkspaceFeature{api.WorkspaceFeatureACPRuntime, api.WorkspaceFeatureSuspend}

// backendResources are the pinned agent-sandbox APIs every allocation uses.
var backendResources = map[string][]string{
	"agents.x-k8s.io/v1beta1":            {"sandboxes"},
	"extensions.agents.x-k8s.io/v1beta1": {"sandboxclaims", "sandboxtemplates", "sandboxwarmpools"},
}

// ProviderReconciler advertises Agent Sandbox registrations.
type ProviderReconciler struct {
	client.Client
	// Discovery proves the pinned backend APIs are served before capabilities
	// are advertised. Nil skips the check.
	Discovery discovery.ServerResourcesInterface
}

// backendServed reports false only when discovery definitively says a pinned
// backend API is not served; that answer wins over a transient error for
// another group. Transient errors alone keep the previous advertisement until
// its heartbeat expires, so a discovery blip cannot close admission.
func (r *ProviderReconciler) backendServed() (bool, error) {
	if r.Discovery == nil {
		return true, nil
	}
	var transient error
	for groupVersion, resources := range backendResources {
		list, err := r.Discovery.ServerResourcesForGroupVersion(groupVersion)
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			transient = err
			continue
		}
		for _, name := range resources {
			if !slices.ContainsFunc(list.APIResources, func(resource metav1.APIResource) bool { return resource.Name == name }) {
				return false, nil
			}
		}
	}
	return transient == nil, transient
}

// Reconcile publishes the provider heartbeat.
func (r *ProviderReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return (&kit.Registration{
		Client: r.Client, Adapter: adapter, Features: features,
		Native: api.ExecutionWorkspaceBackendStatus{Version: "1.0.3", APIVersions: []string{"agents.x-k8s.io/v1beta1", "extensions.agents.x-k8s.io/v1beta1"}},
		Config: profilev1alpha1.GroupVersion.WithKind("SandboxProviderConfig"),
		Served: func(ctx context.Context) (bool, error) {
			served, err := r.backendServed()
			if !served && err == nil {
				ctrl.LoggerFrom(ctx).Info("withholding provider advertisement: pinned agent-sandbox APIs are not served")
			}
			return served, err
		},
	}).Reconcile(ctx, req)
}

// SetupWithManager watches Agent Sandbox registrations.
func (r *ProviderReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return kit.SetupRegistration(mgr, "sandbox", ControllerName, r)
}

// ExecutionWorkspaceReconciler drives workspaces bound to Agent Sandbox.
type ExecutionWorkspaceReconciler struct{ client.Client }

// Reconcile runs one pass.
func (r *ExecutionWorkspaceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return (&kit.Workspaces{
		Client: r.Client, Adapter: adapter,
		Driver: func(*api.ExecutionWorkspace) kit.Driver { return New(r.Client) },
		Absent: func(api.ExecutionWorkspaceDeletionPolicy) *api.ExecutionWorkspaceDisposition {
			return deletedDisposition(false)
		},
	}).Reconcile(ctx, req)
}

// SetupWithManager watches workspaces and their journals.
func (r *ExecutionWorkspaceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := format.SetupProtection(mgr, journals(r.Client)); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).For(&api.ExecutionWorkspace{}).WithEventFilter(predicate.GenerationChangedPredicate{}).Named("sandbox-execution-workspace").Complete(r)
}
