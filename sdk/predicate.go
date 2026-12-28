package workspaceprovider

import (
	workspacev1alpha1 "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

// ControllerNamePredicate filters provider events to the immutable controllerName
// owned by one adapter. Out-of-tree controllers should combine this with generation
// predicates appropriate for their reconciliation model.
func ControllerNamePredicate(controllerName string) predicate.Predicate {
	return predicate.NewPredicateFuncs(func(object client.Object) bool {
		provider, ok := object.(*workspacev1alpha1.ExecutionWorkspaceProvider)
		return ok && ProviderOwnedBy(provider, controllerName)
	})
}

// ProviderOwnedBy reports whether a provider belongs to controllerName.
func ProviderOwnedBy(provider *workspacev1alpha1.ExecutionWorkspaceProvider, controllerName string) bool {
	return provider != nil && provider.Spec.ControllerName == controllerName
}
