// Copyright (c) 2026. MIT License - see LICENSE file for details.

// Package binary starts a provider process. It is separate from kit so that
// importing a provider as a library does not pull in its logger and flags.
package binary

import (
	"flag"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// Leader is the election every provider deployment configures.
type Leader struct {
	Elect     bool
	Namespace string
}

// ParseFlags adds the shared flags, parses the command line, and installs the
// logger. Register provider flags first.
func ParseFlags() *Leader {
	leader := &Leader{}
	flag.BoolVar(&leader.Elect, "leader-elect", true, "elect one active controller")
	flag.StringVar(&leader.Namespace, "leader-election-namespace", "orka-workspace-system", "namespace for the provider leader Lease")
	options := zap.Options{}
	options.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&options)))
	return leader
}

// Exit ends the process with code when err is set.
func Exit(code int, err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(code)
	}
}

// NewScheme registers a provider's types.
func NewScheme(register ...func(*runtime.Scheme) error) (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	builder := runtime.NewSchemeBuilder(register...)
	return scheme, builder.AddToScheme(scheme)
}

// Setup registers one controller.
type Setup func(ctrl.Manager) error

// Start runs a provider's controllers until the process is signalled. The
// client passed to controllers bypasses the manager cache: journal reads must
// be fresh, including after a lost update response.
func Start(name string, leader *Leader, scheme *runtime.Scheme, cacheOptions cache.Options, controllers func(ctrl.Manager, client.Client) ([]Setup, error)) error {
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme, Cache: cacheOptions,
		LeaderElection: leader.Elect, LeaderElectionID: "orka-workspace-" + name + ".workspace.orka.ai", LeaderElectionNamespace: leader.Namespace,
		HealthProbeBindAddress: ":8081", Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		return err
	}
	c, err := client.New(mgr.GetConfig(), client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	setups, err := controllers(mgr, c)
	if err != nil {
		return err
	}
	for _, setup := range setups {
		if err := setup(mgr); err != nil {
			return err
		}
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return err
	}
	return mgr.Start(ctrl.SetupSignalHandler())
}
