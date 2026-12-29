package main

import (
	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit/binary"
	provider "github.com/orka-agents/orka-workspace/providers/sandbox"
	sandboxapi "github.com/orka-agents/orka-workspace/providers/sandbox/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/client-go/discovery"
	nativev1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	extv1beta1 "sigs.k8s.io/agent-sandbox/extensions/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func main() {
	leader := binary.ParseFlags()
	scheme, err := binary.NewScheme(corev1.AddToScheme, networkingv1.AddToScheme, storagev1.AddToScheme, api.AddToScheme, sandboxapi.AddToScheme, nativev1beta1.AddToScheme, extv1beta1.AddToScheme)
	binary.Exit(1, err)
	binary.Exit(1, binary.Start("sandbox", leader, scheme, cache.Options{}, func(mgr ctrl.Manager, c client.Client) ([]binary.Setup, error) {
		backend, err := discovery.NewDiscoveryClientForConfig(mgr.GetConfig())
		return []binary.Setup{
			(&provider.ProviderReconciler{Client: c, Discovery: backend}).SetupWithManager,
			(&provider.ExecutionWorkspaceReconciler{Client: c}).SetupWithManager,
		}, err
	}))
}
