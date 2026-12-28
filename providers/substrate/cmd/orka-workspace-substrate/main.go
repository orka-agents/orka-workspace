package main

import (
	"flag"
	"fmt"
	"strings"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit/binary"
	provider "github.com/orka-agents/orka-workspace/providers/substrate"
	profile "github.com/orka-agents/orka-workspace/providers/substrate/api/v1alpha1"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func main() {
	var config provider.Config
	flag.StringVar(&config.APIEndpoint, "native-api-endpoint", "api.ate-system.svc:443", "pinned Substrate control TLS endpoint")
	flag.StringVar(&config.CAFile, "native-ca-file", "", "trusted control CA file")
	flag.StringVar(&config.CertFile, "native-cert-file", "", "rotating control client certificate file")
	flag.StringVar(&config.KeyFile, "native-key-file", "", "rotating control client key file")
	flag.StringVar(&config.BearerTokenFile, "native-token-file", "", "rotating control bearer token file")
	flag.StringVar(&config.RouterEndpoint, "native-router-endpoint", "https://atenet-router.ate-system.svc:443", "native ingress router HTTPS origin; Actors are selected by the ate-target-actor header")
	flag.StringVar(&config.RouterCAFile, "native-router-ca-file", "", "trusted native router serving CA file")
	flag.StringVar(&config.RouterCertFile, "native-router-cert-file", "", "rotating router client certificate file; its SPIFFE ID must be in the router ingress allowlist")
	flag.StringVar(&config.RouterKeyFile, "native-router-key-file", "", "rotating router client key file; may equal --native-router-cert-file for a credential bundle")
	flag.StringVar(&config.RouterServerName, "native-router-server-name", "", "router TLS server name; defaults to the endpoint host")
	flag.DurationVar(&config.BootTimeout, "native-boot-timeout", 6*time.Minute, "fail a native allocation that has no process evidence after this long")
	flag.StringVar(&config.EgressCredentialProvider, "egress-credential-provider", "", "credential provider class the Substrate egress gateway was installed with (only k8s.io); empty disables egress credential injection")
	concurrency := flag.Int("max-concurrent-reconciles", provider.DefaultMaxConcurrentReconciles, fmt.Sprintf("ExecutionWorkspaces reconciled in parallel, from 1 to %d; one workspace is never reconciled twice at once", provider.MaxMaxConcurrentReconciles))
	flag.Func("egress-credential-namespace", "namespace, besides each workload's own, whose Secrets egress credential rules may name; repeatable (Orka core needs its runtime namespace)", func(value string) error {
		config.EgressCredentialNamespaces = append(config.EgressCredentialNamespaces, strings.TrimSpace(value))
		return nil
	})
	leader := binary.ParseFlags()
	binary.Exit(2, config.ValidateEgressCredentials())
	binary.Exit(2, provider.ValidateMaxConcurrentReconciles(*concurrency))
	binary.Exit(1, run(leader, config, *concurrency))
}

func run(leader *binary.Leader, config provider.Config, concurrency int) error {
	// Without acknowledged native control, run only the provider reconciler so
	// it withdraws any stale advertisement instead of crash-looping.
	var native pb.ControlClient
	if err := config.Validate(); err != nil {
		ctrl.Log.Info("native control is not configured; publishing unconfigured provider status only", "reason", err.Error())
	} else {
		conn, err := provider.Dial(config)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		native = pb.NewControlClient(conn)
	}
	scheme, err := binary.NewScheme(corev1.AddToScheme, api.AddToScheme, profile.AddToScheme)
	if err != nil {
		return err
	}
	cacheOptions, err := provider.ManagerCacheOptions()
	if err != nil {
		return err
	}
	return binary.Start("substrate", leader, scheme, cacheOptions, func(_ ctrl.Manager, c client.Client) ([]binary.Setup, error) {
		return controllerSetups(c, config, native, concurrency), nil
	})
}

// controllerSetups registers lifecycle controllers only with native control.
func controllerSetups(c client.Client, config provider.Config, native pb.ControlClient, concurrency int) []binary.Setup {
	setups := []binary.Setup{(&provider.ProviderReconciler{Client: c, Config: config}).SetupWithManager}
	if native == nil {
		return setups
	}
	return append(setups,
		(&provider.ExecutionWorkspaceReconciler{Client: c, Control: native, Config: config, MaxConcurrentReconciles: concurrency}).SetupWithManager,
		(&provider.CheckpointReconciler{Client: c, Control: native, Config: config}).SetupWithManager,
		(&provider.SpareWorkerReplenisher{Client: c, Control: native, Config: config}).SetupWithManager,
	)
}
