package workspaceprovider

import (
	"fmt"
	"slices"

	workspacev1alpha1 "github.com/orka-agents/orka-workspace/api/v1alpha1"
)

// ValidateDeletedDisposition verifies that every cleanup category reached a
// terminal state and that policy-controlled resources match the workspace's
// deletion policy.
func ValidateDeletedDisposition(
	disposition *workspacev1alpha1.ExecutionWorkspaceDisposition,
	policy workspacev1alpha1.ExecutionWorkspaceDeletionPolicy,
) error {
	if disposition == nil {
		return fmt.Errorf("cleanup disposition is missing")
	}
	const (
		deleted  = workspacev1alpha1.DispositionDeleted
		retained = workspacev1alpha1.DispositionRetained
		revoked  = workspacev1alpha1.DispositionRevoked
	)
	type states = []workspacev1alpha1.ExecutionWorkspaceDispositionState
	outcomes := map[workspacev1alpha1.WorkspaceDeletionAction]states{
		workspacev1alpha1.WorkspaceDeletionActionDelete: {deleted},
		workspacev1alpha1.WorkspaceDeletionActionRetain: {retained},
	}
	for _, category := range []struct {
		name    string
		state   workspacev1alpha1.ExecutionWorkspaceDispositionState
		allowed states
	}{
		{"compute", disposition.Compute, states{deleted}},
		{"accessCredentials", disposition.AccessCredentials, states{revoked, deleted}},
		{"ephemeralSecrets", disposition.EphemeralSecrets, states{deleted}},
		{"workspaceData", disposition.WorkspaceData, states{deleted, retained}},
		{"persistentVolumes", disposition.PersistentVolumes, outcomes[policy.PersistentVolumes]},
		{"checkpoints", disposition.Checkpoints, outcomes[policy.Checkpoints]},
		{"providerResources", disposition.ProviderResources, outcomes[policy.ProviderResources]},
	} {
		if category.state != workspacev1alpha1.DispositionNotApplicable && !slices.Contains(category.allowed, category.state) {
			return fmt.Errorf("%s disposition %q is not terminal or does not satisfy its deletion policy", category.name, category.state)
		}
	}
	return nil
}

// ValidateInteractiveDeletedDisposition applies the generic terminal cleanup
// contract and additionally requires affirmative cleanup of interactive access
// credentials. Interactive workspaces cannot report those credentials as not
// applicable because every attachment carries a bearer credential.
func ValidateInteractiveDeletedDisposition(
	disposition *workspacev1alpha1.ExecutionWorkspaceDisposition,
	policy workspacev1alpha1.ExecutionWorkspaceDeletionPolicy,
) error {
	if err := ValidateDeletedDisposition(disposition, policy); err != nil {
		return err
	}
	if disposition.AccessCredentials == workspacev1alpha1.DispositionNotApplicable {
		return fmt.Errorf("accessCredentials disposition does not confirm interactive credential cleanup")
	}
	return nil
}
