package main

import (
	"context"
	"flag"
	"fmt"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/conformance"
	provider "github.com/orka-agents/orka-workspace/providers/fake"
	fakeapi "github.com/orka-agents/orka-workspace/providers/fake/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit/binary"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func main() {
	fixture := flag.Bool("conformance", false, "run fixture lifecycle conformance with an isolated Kubernetes fake client and exit")
	leader := binary.ParseFlags()
	scheme, err := newProviderScheme()
	binary.Exit(1, err)
	if *fixture {
		binary.Exit(1, runConformance(scheme))
		return
	}
	binary.Exit(1, binary.Start("fake", leader, scheme, cache.Options{}, func(_ ctrl.Manager, c client.Client) ([]binary.Setup, error) {
		return []binary.Setup{
			(&provider.FakeExecutionWorkspaceProviderReconciler{Client: c}).SetupWithManager,
			(&provider.FakeExecutionWorkspacePoolReconciler{Client: c}).SetupWithManager,
			(&provider.FakeExecutionWorkspaceReconciler{Client: c}).SetupWithManager,
		}, nil
	}))
}

func newProviderScheme() (*runtime.Scheme, error) {
	return binary.NewScheme(corev1.AddToScheme, networkingv1.AddToScheme, api.AddToScheme, fakeapi.AddToScheme)
}

func runConformance(scheme *runtime.Scheme) error {
	type factory = func() sdk.Lifecycle
	ctx := context.Background()
	for _, check := range []func(factory, sdk.WorkloadRequest) error{
		func(f factory, r sdk.WorkloadRequest) error { return conformance.Check(ctx, f, r) },
		func(f factory, r sdk.WorkloadRequest) error { return conformance.CheckReplacement(ctx, f, r, nil) },
		func(f factory, r sdk.WorkloadRequest) error { return conformance.CheckSuspension(ctx, f, r, nil) },
		func(f factory, r sdk.WorkloadRequest) error { return conformance.CheckSuspendDeadline(ctx, f, r) },
	} {
		c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.ExecutionWorkspace{}).Build()
		request, err := provider.ConformanceFixture(ctx, c)
		if err != nil {
			return err
		}
		if err := check(func() sdk.Lifecycle { return provider.New(c) }, request); err != nil {
			return err
		}
	}
	fmt.Println("fake fixture lifecycle conformance passed")
	return nil
}
