// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kit

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"slices"

	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// VerifyRuntimeServiceAccount refuses an account carrying image-pull
// credentials. Token automount does not control those.
func VerifyRuntimeServiceAccount(ctx context.Context, c client.Reader, request sdk.WorkloadRequest) error {
	spec := &request.Runtime.Template.Spec
	account := &corev1.ServiceAccount{}
	key := client.ObjectKey{Namespace: RuntimeNamespace(request), Name: cmp.Or(spec.ServiceAccountName, spec.DeprecatedServiceAccount, "default")}
	if err := c.Get(ctx, key, account); err != nil {
		return fmt.Errorf("read runtime ServiceAccount: %w", err)
	}
	if len(account.ImagePullSecrets) != 0 {
		return fmt.Errorf("runtime ServiceAccount contains image-pull credentials")
	}
	return nil
}

// grant is one rule of either direction. Peers and ports are independent OR
// lists, combined with AND.
type grant struct {
	peers []networkingv1.NetworkPolicyPeer
	ports []networkingv1.NetworkPolicyPort
}

func grants(spec networkingv1.NetworkPolicySpec, direction networkingv1.PolicyType) []grant {
	var out []grant
	if direction == networkingv1.PolicyTypeIngress {
		for _, rule := range spec.Ingress {
			out = append(out, grant{rule.From, rule.Ports})
		}
		return out
	}
	for _, rule := range spec.Egress {
		out = append(out, grant{rule.To, rule.Ports})
	}
	return out
}

// selecting returns the policy with explicit defaults when it selects the Pod.
func selecting(policy networkingv1.NetworkPolicySpec, podLabels map[string]string) (*networkingv1.NetworkPolicySpec, error) {
	selector, err := metav1.LabelSelectorAsSelector(&policy.PodSelector)
	if err != nil {
		return nil, fmt.Errorf("selector is invalid: %w", err)
	}
	if !selector.Matches(labels.Set(podLabels)) {
		return nil, nil
	}
	normalized := sdk.NormalizedNetworkPolicySpec(policy)
	for _, direction := range normalized.PolicyTypes {
		if direction != networkingv1.PolicyTypeIngress && direction != networkingv1.PolicyTypeEgress {
			return nil, fmt.Errorf("direction %q is unsupported", direction)
		}
	}
	return &normalized, nil
}

// VerifyNetworkPolicies checks the combined permissions of every policy
// selecting a Pod against the admitted envelope. Core owns the policies; run
// this before allocation and again against the realized Pod, whose labels may
// select additional policies.
func VerifyNetworkPolicies(ctx context.Context, c client.Reader, runtime *sdk.RuntimeWorkload, namespace string, podLabels map[string]string) error {
	if runtime == nil || runtime.NetworkPolicy == nil {
		return nil
	}
	if runtime.Template.Spec.HostNetwork {
		return fmt.Errorf("provider cannot enforce admitted NetworkPolicy on a host-networked runtime")
	}
	admitted, err := selecting(*runtime.NetworkPolicy, podLabels)
	if err != nil {
		return fmt.Errorf("admitted network policy %w", err)
	}
	if admitted == nil {
		return fmt.Errorf("admitted network selector does not select the runtime")
	}
	policies := &networkingv1.NetworkPolicyList{}
	if err := c.List(ctx, policies, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("read runtime NetworkPolicies: %w", err)
	}
	// A direction not isolated by the admitted policy is unrestricted, rather
	// than denied by its empty rule list. Extra policies in that direction can
	// only preserve or narrow the admitted permissions.
	missing := slices.Clone(admitted.PolicyTypes)
	for _, policy := range policies.Items {
		actual, err := selecting(policy.Spec, podLabels)
		if err != nil {
			return fmt.Errorf("NetworkPolicy %q %w", policy.Name, err)
		}
		if actual == nil {
			continue
		}
		if policy.DeletionTimestamp != nil {
			return fmt.Errorf("runtime NetworkPolicy %q is being deleted", policy.Name)
		}
		for _, direction := range actual.PolicyTypes {
			if !slices.Contains(admitted.PolicyTypes, direction) {
				continue
			}
			missing = slices.DeleteFunc(missing, func(want networkingv1.PolicyType) bool { return want == direction })
			envelope := grants(*admitted, direction)
			for _, rule := range grants(*actual, direction) {
				// Keep both lists within one admitted rule, so combining peers
				// and ports cannot cross-grant a permission no rule allowed.
				if !slices.ContainsFunc(envelope, rule.within) {
					return fmt.Errorf("runtime labels select unadmitted %s permissions in NetworkPolicy %q", direction, policy.Name)
				}
			}
		}
	}
	if len(missing) != 0 {
		return fmt.Errorf("runtime is missing admitted network isolation")
	}
	return nil
}

func (g grant) within(allowed grant) bool {
	// Selector implication and IP-block exclusions stay conservative: only
	// exact peer identity proves membership of the admitted union.
	samePeer := func(a, b networkingv1.NetworkPolicyPeer) bool { return reflect.DeepEqual(a, b) }
	return subset(g.peers, allowed.peers, samePeer) && subset(g.ports, allowed.ports, portWithin)
}

// subset reports that every actual member is allowed. An empty allowed list
// permits everything; an empty actual list is everything.
func subset[T any](actual, allowed []T, within func(T, T) bool) bool {
	return len(allowed) == 0 || len(actual) != 0 && !slices.ContainsFunc(actual, func(item T) bool {
		return !slices.ContainsFunc(allowed, func(candidate T) bool { return within(item, candidate) })
	})
}

func portWithin(actual, allowed networkingv1.NetworkPolicyPort) bool {
	switch {
	case !reflect.DeepEqual(actual.Protocol, allowed.Protocol):
		return false
	case allowed.Port == nil:
		return allowed.EndPort == nil // Every port for this protocol.
	case actual.Port == nil:
		return false
	case actual.Port.Type != intstr.Int || allowed.Port.Type != intstr.Int:
		return reflect.DeepEqual(actual, allowed) // Named-port resolution is not known.
	}
	start, end := portRange(actual)
	allowedStart, allowedEnd := portRange(allowed)
	return 0 < allowedStart && allowedStart <= start && start <= end && end <= allowedEnd && allowedEnd <= 65535
}

func portRange(port networkingv1.NetworkPolicyPort) (start, end int32) {
	return port.Port.IntVal, *cmp.Or(port.EndPort, &port.Port.IntVal)
}
