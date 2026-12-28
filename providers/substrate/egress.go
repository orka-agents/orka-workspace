package substrate

import (
	"context"
	"errors"
	"fmt"
	"slices"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// egressPolicyName is the singleton name of an Actor's nested egress policy.
const egressPolicyName = "default"

var errInjectionUnconfigured = errors.New("native egress credential injection is not configured for this provider")

// validateNativeEgress rejects the Kubernetes NetworkPolicy shape, which the
// v1 backend cannot enforce: Actor egress always leaves through the native
// egress gateway, so only a host-name allowlist describes it.
func validateNativeEgress(runtime *sdk.RuntimeWorkload) error {
	if runtime.NetworkPolicy != nil {
		return fmt.Errorf("native runtime cannot enforce Kubernetes NetworkPolicy egress; Agent Substrate v1 requires an admitted host-name egress allowlist")
	}
	if runtime.Egress == nil {
		return fmt.Errorf("native runtime requires an admitted host-name egress allowlist")
	}
	return runtime.Egress.Validate()
}

// compileEgressPolicy translates the admitted allowlist into one native rule
// per host pattern. Everything else stays denied, including DNS resolution.
// Credential header replacements compile into gateway header effects that
// name Kubernetes Secret keys; the credential value never passes through this
// provider. Without a configured credential provider any replacement fails
// compilation, so the Actor is never resumed with a rule the gateway would
// forward without its credential.
func compileEgressPolicy(atespace, workloadNamespace string, egress *api.RuntimeEgressPolicy, config Config) (*pb.EgressPolicy, error) {
	if egress == nil {
		return nil, fmt.Errorf("native runtime has no admitted egress allowlist")
	}
	if err := egress.Validate(); err != nil {
		return nil, err
	}
	policy := &pb.EgressPolicy{Metadata: &pb.ResourceMetadata{Atespace: atespace, Name: egressPolicyName}}
	for _, rule := range egress.Rules {
		ports, hosts := &pb.Ports{Numbers: slices.Sorted(slices.Values(rule.Ports))}, []string{rule.Host}
		effects, err := compileCredentialHeaders(workloadNamespace, rule.ReplaceHeaders, config)
		if err != nil {
			return nil, err
		}
		compiled := &pb.EgressRule{}
		switch rule.Protocol {
		case api.RuntimeEgressHTTP:
			compiled.Http = &pb.HttpRule{Hostnames: hosts, Ports: ports, Effects: effects}
		case api.RuntimeEgressHTTPS:
			compiled.Https = &pb.HttpsRule{Hostnames: hosts, Ports: ports, Effects: effects}
		case api.RuntimeEgressTLSPassthrough:
			// Validate already refused header replacement the gateway cannot read.
			compiled.TlsPassthrough = &pb.TlsPassthroughRule{Hostnames: hosts, Ports: ports}
		default:
			return nil, fmt.Errorf("native egress protocol %q is unsupported", rule.Protocol)
		}
		policy.Rules = append(policy.Rules, compiled)
	}
	return policy, nil
}

// compileCredentialHeaders maps header replacements to the upstream
// ate-secret://k8s.io/default/<namespace>/<secret>/<key> references served by
// the Kubernetes Secrets credential provider.
func compileCredentialHeaders(workloadNamespace string, headers []api.RuntimeEgressCredentialHeader, config Config) (*pb.HttpRuleEffects, error) {
	if len(headers) == 0 {
		return nil, nil
	}
	if !config.EgressCredentialInjectionEnabled() {
		return nil, errInjectionUnconfigured
	}
	effects := &pb.HttpRuleEffects{}
	for _, header := range headers {
		namespace, err := config.credentialNamespace(workloadNamespace, header.SecretKeyRef)
		if err != nil {
			return nil, err
		}
		uri := fmt.Sprintf("ate-secret://%s/default/%s/%s/%s", config.EgressCredentialProvider, namespace, header.SecretKeyRef.Name, header.SecretKeyRef.Key)
		effects.ReplaceHeaders = append(effects.ReplaceHeaders, &pb.CredentialHeader{Header: header.Header, Prefix: header.Prefix, CredentialUri: uri})
	}
	return effects, nil
}

// credentialNamespace resolves a Secret reference's namespace: the workload's
// own, or one the operator explicitly listed for this provider.
func (c Config) credentialNamespace(workloadNamespace string, ref api.RuntimeEgressSecretKeyReference) (string, error) {
	namespace := ref.Namespace
	if namespace == "" || namespace == workloadNamespace {
		if len(validation.IsDNS1123Label(workloadNamespace)) != 0 {
			return "", fmt.Errorf("native egress credential requires a workload namespace")
		}
		return workloadNamespace, nil
	}
	if !slices.Contains(c.EgressCredentialNamespaces, namespace) {
		return "", fmt.Errorf("native egress credential namespace %q is not permitted for this provider", namespace)
	}
	return namespace, nil
}

// admitEgressCredentials refuses a workload whose credential replacements this
// installation cannot enforce, before any native object is created.
func (c Config) admitEgressCredentials(request sdk.WorkloadRequest) error {
	runtime := request.Runtime
	if runtime == nil {
		return nil
	}
	required := slices.Contains(runtime.RequiredFeatures, api.WorkspaceFeatureEgressCredentialInjection)
	// A required feature is a contract even when no rule uses it yet: this
	// provider does not advertise injection without a credential provider.
	if required && !c.EgressCredentialInjectionEnabled() {
		return errInjectionUnconfigured
	}
	if !runtime.Egress.HasCredentialInjection() {
		return nil
	}
	if !required {
		return fmt.Errorf("native egress credential replacement requires the %s feature", api.WorkspaceFeatureEgressCredentialInjection)
	}
	for _, rule := range runtime.Egress.Rules {
		if _, err := compileCredentialHeaders(request.Key.Namespace, rule.ReplaceHeaders, c); err != nil {
			return err
		}
	}
	return nil
}

// withdrawnEgress explains why a journaled credential-bearing allowlist is no
// longer admitted or compiled by the current configuration. It is nil while
// nothing needs revocation.
func (d *Lifecycle) withdrawnEgress(record *journalRecord) error {
	runtime := record.Request.Runtime
	if runtime == nil || !runtime.Egress.HasCredentialInjection() || record.EgressPolicy.UID == "" || record.EgressDenyAll {
		return nil
	}
	if err := d.config.admitEgressCredentials(record.Request); err != nil {
		return err
	}
	_, err := d.compiledEgress(record)
	return err
}

func (d *Lifecycle) compiledEgress(record *journalRecord) (*pb.EgressPolicy, error) {
	return compileEgressPolicy(record.Atespace, record.Request.Key.Namespace, record.Request.Runtime.Egress, d.config)
}

func egressRulesDigest(policy *pb.EgressPolicy) (string, error) {
	return protoDigest(&pb.EgressPolicy{Rules: policy.GetRules()})
}

// ensureEgressPolicy installs the compiled allowlist on the suspended Actor
// before every Resume. A compilation failure installs deny-all and refuses to
// boot.
func (d *Lifecycle) ensureEgressPolicy(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	desired, err := d.compiledEgress(record)
	return d.applyEgressPolicy(ctx, cm, record, desired, err)
}

// applyEgressPolicy converges the Actor's one policy, writing with the
// observed policy's metadata as preconditions. A denial installs the empty
// policy unconditionally: a journal that fails admission for any reason must
// not keep or change credential-bearing effects.
func (d *Lifecycle) applyEgressPolicy(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, desired *pb.EgressPolicy, denial error) error {
	if denial != nil {
		desired = &pb.EgressPolicy{Metadata: &pb.ResourceMetadata{Atespace: record.Atespace, Name: egressPolicyName}}
	}
	hash, err := egressRulesDigest(desired)
	if err != nil {
		return err
	}
	policy, err := d.convergeEgressPolicy(ctx, cm, record, desired, hash)
	if err != nil {
		return err
	}
	applied, err := egressRulesDigest(policy)
	if err != nil {
		return err
	}
	meta := policy.GetMetadata()
	if meta.GetUid() == "" || meta.GetAtespace() != record.Atespace || meta.GetName() != egressPolicyName || applied != hash {
		return fmt.Errorf("native Actor egress policy differs from the admitted allowlist: %w", sdk.ErrStaleIdentity)
	}
	ref := record.EgressPolicy
	ref.UID, ref.Digest = meta.GetUid(), hash
	if record.EgressPolicy != ref || record.EgressDenyAll != (denial != nil) {
		record.EgressPolicy, record.EgressDenyAll = ref, denial != nil
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	if denial != nil {
		return fmt.Errorf("%w: %w", errEgressDeniedAll, denial)
	}
	return nil
}

func (d *Lifecycle) convergeEgressPolicy(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, desired *pb.EgressPolicy, hash string) (*pb.EgressPolicy, error) {
	actor := actorRef(record)
	existing, err := optional(d.control.GetActorEgressPolicy(ctx, &pb.GetActorEgressPolicyRequest{Actor: actor, Name: egressPolicyName}))
	if err != nil {
		return nil, err
	}
	if existing == nil {
		if record.EgressPolicy.UID != "" {
			return nil, fmt.Errorf("native Actor egress policy disappeared: %w", sdk.ErrStaleIdentity)
		}
		if err := d.markIssued(ctx, cm, record, &record.EgressPolicy); err != nil {
			return nil, err
		}
		// A lost creation race fails here and is resolved by observation.
		return d.control.CreateActorEgressPolicy(ctx, &pb.CreateActorEgressPolicyRequest{Actor: actor, EgressPolicy: desired})
	}
	if !record.EgressPolicy.admits(existing.GetMetadata().GetUid()) {
		return nil, fmt.Errorf("native Actor egress policy lifetime changed: %w", sdk.ErrStaleIdentity)
	}
	if current, err := egressRulesDigest(existing); err != nil || current == hash {
		return existing, err
	}
	update := &pb.EgressPolicy{Metadata: proto.CloneOf(existing.GetMetadata()), Rules: desired.GetRules()}
	return d.control.UpdateActorEgressPolicy(ctx, &pb.UpdateActorEgressPolicyRequest{Actor: actor, EgressPolicy: update})
}

// errEgressDeniedAll reports that the Actor's policy is now deny-all because
// its allowlist no longer admits or compiles. The deny-all policy is applied.
var errEgressDeniedAll = errors.New("native egress allowlist did not compile; the Actor denies all egress and is not resumed")

// RevokeWithdrawn implements kit.Driver. A failed observation, admission or
// workload validation can stop reconciliation before EnsureAllocation, so a
// journaled allowlist the configuration withdrew would otherwise keep
// credential-bearing gateway effects applied. The journal is read without
// re-validating its request, which may be what became invalid. An unreadable
// journal is already the reported error.
func (d *Lifecycle) RevokeWithdrawn(ctx context.Context, key sdk.AllocationKey) error {
	cm, record, err := d.readForEgressRevocation(ctx, key)
	if err != nil {
		return nil //nolint:nilerr // The caller already reports the unreadable journal.
	}
	cause := d.withdrawnEgress(record)
	if cause == nil {
		return nil
	}
	return d.applyEgressPolicy(ctx, cm, record, nil, cause)
}

// RevokeLive implements kit.Driver. It covers every live Actor no other path
// revokes in this pass: one whose observation verifies no egress (failed,
// retiring, or still booting), one under a Disabled provider, and one whose
// cleanup request failed. It runs after any cleanup, so revocation never
// delays that request, and for a retiring Actor, which has no allocation to
// report as failed, an applied deny-all is not an error.
func (d *Lifecycle) RevokeLive(ctx context.Context, key sdk.AllocationKey) error {
	cm, record, err := d.readForEgressRevocation(ctx, key)
	if err != nil {
		return nil //nolint:nilerr // The caller already reports the unreadable journal.
	}
	cause := d.withdrawnEgress(record)
	if cause == nil {
		return nil
	}
	actor, err := d.actor(ctx, record)
	if err != nil || actor == nil || actor.GetStatus().GetState() == pb.ActorState_ACTOR_STATE_SUSPENDED {
		return err
	}
	err = d.applyEgressPolicy(ctx, cm, record, nil, cause)
	if record.Operation != kit.OperationEnsure && errors.Is(err, errEgressDeniedAll) {
		return nil
	}
	return err
}

// verifyEgressPolicy read-only checks the exact applied allowlist.
func (d *Lifecycle) verifyEgressPolicy(ctx context.Context, record *journalRecord) error {
	ref := record.EgressPolicy
	if ref.UID == "" || ref.Digest == "" || record.EgressDenyAll {
		return fmt.Errorf("native Actor has no applied admitted egress allowlist")
	}
	desired, err := d.compiledEgress(record)
	if err != nil {
		return err
	}
	hash, err := egressRulesDigest(desired)
	if err != nil {
		return err
	}
	existing, err := optional(d.control.GetActorEgressPolicy(ctx, &pb.GetActorEgressPolicyRequest{Actor: actorRef(record), Name: egressPolicyName}))
	if err != nil {
		return err
	}
	applied, err := egressRulesDigest(existing)
	if err != nil {
		return err
	}
	if existing.GetMetadata().GetUid() != ref.UID || applied != ref.Digest || hash != ref.Digest {
		return fmt.Errorf("native Actor egress policy changed from the admitted allowlist: %w", sdk.ErrStaleIdentity)
	}
	return nil
}
