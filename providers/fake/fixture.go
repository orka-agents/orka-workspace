package fake

import (
	"context"
	"fmt"
	"strings"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ConformanceFixture creates only the core-owned fixture objects needed for
// Lifecycle conformance. It is used with an isolated fake client, never to grant
// admission to live workspaces.
func ConformanceFixture(ctx context.Context, c client.Client) (sdk.WorkloadRequest, error) {
	provider := &api.ExecutionWorkspaceProvider{ObjectMeta: metav1.ObjectMeta{Name: "fake", UID: "conformance-provider"}, Spec: api.ExecutionWorkspaceProviderSpec{ControllerName: FakeWorkspaceControllerName, LifecycleState: api.ExecutionWorkspaceProviderActive}}
	class := api.ImmutableObjectBinding{Name: "fixture", UID: "conformance-class", Generation: 1, ProfileHash: "sha256:" + strings.Repeat("a", 64)}
	binding := api.ImmutableObjectBinding{Name: provider.Name, UID: provider.UID, Generation: 1}
	workspace := &api.ExecutionWorkspace{
		ObjectMeta: metav1.ObjectMeta{Namespace: "conformance", Name: "fixture", UID: "conformance-workspace", Generation: 1},
		Spec: api.ExecutionWorkspaceSpec{
			ClassBinding: class, ProviderBinding: binding, DesiredState: api.ExecutionWorkspaceDesiredReady,
			CoreAdmission: &api.ExecutionWorkspaceCoreAdmission{ClassBinding: class, ProviderBinding: binding, AdmittedGeneration: 1},
		},
		Status: api.ExecutionWorkspaceStatus{Conditions: []metav1.Condition{{Type: string(api.ConditionWorkspaceAdmitted), Status: metav1.ConditionTrue, Reason: string(api.ReasonReady), ObservedGeneration: 1, LastTransitionTime: metav1.Now()}}},
	}
	for _, object := range []client.Object{provider, workspace} {
		if err := c.Create(ctx, object); err != nil {
			return sdk.WorkloadRequest{}, fmt.Errorf("create conformance fixture: %w", err)
		}
	}
	// Fixed public simulation input, never a launchable runtime request. Real
	// controllers consume spec.workload.
	request := sdk.WorkloadRequest{
		Sequence: 1, Key: kit.KeyOf(workspace), Image: "fixture.invalid/status-only@sha256:" + strings.Repeat("0", 64),
		Args: []string{string(class.UID), class.ProfileHash},
	}
	var err error
	request.Revision, err = sdk.WorkloadRevision(request)
	return request, err
}
