package sandbox

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	sandboxcontrollers "sigs.k8s.io/agent-sandbox/controllers"
	extv1beta1 "sigs.k8s.io/agent-sandbox/extensions/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func validateRequest(request sdk.WorkloadRequest) error {
	if err := request.Validate(); err != nil {
		return err
	}
	if request.RestoreFrom != nil {
		return fmt.Errorf("Sandbox does not support checkpoint import")
	}
	if request.Runtime == nil || request.Runtime.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		return fmt.Errorf("Sandbox requires an admitted runtime with restartPolicy Never")
	}
	if len(request.Runtime.Template.Spec.Containers) != 1 || len(request.Runtime.Template.Spec.InitContainers) != 0 {
		return fmt.Errorf("Sandbox requires one supervisor container and no init containers")
	}
	for _, key := range []string{extv1beta1.SandboxIDLabel, sandboxv1beta1.SandboxTemplateRefHashLabel, sandboxcontrollers.SandboxNameHashLabel} {
		if _, found := request.Runtime.Template.Labels[key]; found {
			return fmt.Errorf("runtime template carries provider-owned label %q", key)
		}
	}
	return validateRuntime(request)
}

// validateRuntime rejects intent the native objects would silently lose. It
// also guards journals written before a check existed.
func validateRuntime(request sdk.WorkloadRequest) error {
	if request.RestoreFrom != nil {
		return fmt.Errorf("Sandbox does not support checkpoint import")
	}
	if request.Runtime == nil {
		return fmt.Errorf("Sandbox requires an admitted runtime")
	}
	// Sandbox Pods enforce egress only through a Kubernetes NetworkPolicy;
	// running a host-name allowlist request would drop the requested isolation.
	if request.Runtime.Egress != nil {
		return fmt.Errorf("Sandbox does not support required feature %q", api.WorkspaceFeatureEgressAllowlist)
	}
	for _, feature := range request.Runtime.RequiredFeatures {
		if !slices.Contains(features, feature) {
			return fmt.Errorf("Sandbox does not support required feature %q", feature)
		}
	}
	if err := kit.ValidateTemplateMetadata(request.Runtime.Template.ObjectMeta); err != nil {
		return err
	}
	return validateRuntimeVolumes(request.Runtime)
}

// Only Pod-local scratch and metadata projections retire with the exact Pod.
// Durable storage is injected separately by the provider and has pinned PVC/PV
// cleanup evidence; arbitrary storage references cannot satisfy that contract.
func validateRuntimeVolumes(runtime *sdk.RuntimeWorkload) error {
	if runtime == nil {
		return fmt.Errorf("Sandbox storage lifecycle requires an admitted runtime")
	}
	for _, volume := range runtime.Template.Spec.Volumes {
		if volume.Name == durableVolumeName {
			return fmt.Errorf("durable workspace PVC is injected by the SandboxClaim")
		}
		if !ephemeral(volume.VolumeSource) {
			return fmt.Errorf("Sandbox cannot own storage lifecycle for volume %q: only EmptyDir and DownwardAPI metadata volumes are supported", volume.Name)
		}
	}
	return nil
}

func ephemeral(source corev1.VolumeSource) bool {
	switch {
	case source.EmptyDir != nil:
		return reflect.DeepEqual(source, corev1.VolumeSource{EmptyDir: source.EmptyDir})
	case source.DownwardAPI != nil:
		return reflect.DeepEqual(source, corev1.VolumeSource{DownwardAPI: source.DownwardAPI})
	case source.Projected != nil:
		return reflect.DeepEqual(source, corev1.VolumeSource{Projected: source.Projected}) && len(source.Projected.Sources) > 0 &&
			!slices.ContainsFunc(source.Projected.Sources, func(projection corev1.VolumeProjection) bool {
				return projection.DownwardAPI == nil || !reflect.DeepEqual(projection, corev1.VolumeProjection{DownwardAPI: projection.DownwardAPI})
			})
	default:
		return false
	}
}

// native is one object this provider creates, with its journaled lifetime.
type native struct {
	ref     *objectReference
	desired client.Object
}

// natives lists every created object in creation order. The immutable anchor
// owns the rest and names the exact journal lifetime.
func natives(cm *corev1.ConfigMap, record *journalRecord) []native {
	return []native{
		{&record.Anchor, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: record.Namespace, Name: record.Anchor.Name, Labels: labels(record)}, Immutable: new(true),
			Data: map[string]string{"journalNamespace": cm.Namespace, "journalName": cm.Name, "journalUID": string(cm.UID)},
		}},
		{&record.Template, desiredTemplate(record)},
		{&record.WarmPool, &extv1beta1.SandboxWarmPool{
			ObjectMeta: nativeMetadata(record, record.WarmPool.Name),
			Spec:       extv1beta1.SandboxWarmPoolSpec{Replicas: new(int32), TemplateRef: extv1beta1.SandboxTemplateRef{Name: record.Template.Name}},
		}},
		{&record.Claim, desiredClaim(record)},
	}
}

func nativeMetadata(record *journalRecord, name string) metav1.ObjectMeta {
	owner := metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: record.Anchor.Name, UID: record.Anchor.UID, Controller: new(true)}
	return metav1.ObjectMeta{Namespace: record.Namespace, Name: name, Labels: labels(record), OwnerReferences: []metav1.OwnerReference{owner}}
}

func desiredTemplate(record *journalRecord) *extv1beta1.SandboxTemplate {
	template := record.Request.Runtime.Template.DeepCopy()
	policy := extv1beta1.VolumeClaimTemplatesPolicyDisallowed
	if record.Volume != nil {
		policy = extv1beta1.VolumeClaimTemplatesPolicyAllowed
	}
	return &extv1beta1.SandboxTemplate{ObjectMeta: nativeMetadata(record, record.Template.Name), Spec: extv1beta1.SandboxTemplateSpec{
		SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{PodTemplate: sandboxv1beta1.PodTemplate{
			ObjectMeta: sandboxv1beta1.PodMetadata{Labels: template.Labels, Annotations: template.Annotations}, Spec: template.Spec,
		}},
		NetworkPolicyManagement:    extv1beta1.NetworkPolicyManagementUnmanaged,
		EnvVarsInjectionPolicy:     extv1beta1.EnvVarsInjectionPolicyDisallowed,
		VolumeClaimTemplatesPolicy: policy,
	}}
}

func desiredClaim(record *journalRecord) *extv1beta1.SandboxClaim {
	claim := &extv1beta1.SandboxClaim{ObjectMeta: nativeMetadata(record, record.Claim.Name), Spec: extv1beta1.SandboxClaimSpec{WarmPoolRef: extv1beta1.SandboxWarmPoolRef{Name: record.WarmPool.Name}}}
	if record.Volume != nil {
		claim.Spec.VolumeClaimTemplates = []sandboxv1beta1.PersistentVolumeClaimTemplate{volumeTemplate(record.Volume)}
	}
	return claim
}

// declared is the part of a native object this provider fully specifies.
func declared(object client.Object) any {
	switch object := object.(type) {
	case *corev1.ConfigMap:
		return []any{object.Data, object.Immutable}
	case *extv1beta1.SandboxTemplate:
		return object.Spec
	case *extv1beta1.SandboxWarmPool:
		return object.Spec
	case *extv1beta1.SandboxClaim:
		return object.Spec
	default:
		return nil
	}
}

// owned reports an object with exactly the desired identity and ownership. An
// anchor has no owner, so its immutable journal binding is its ownership.
func owned(actual, desired client.Object, ref objectReference) bool {
	actualLabels := maps.Clone(actual.GetLabels())
	if _, template := desired.(*extv1beta1.SandboxTemplate); template && actualLabels[sandboxv1beta1.SandboxTemplateRefHashLabel] == sandboxcontrollers.NameHash(desired.GetName()) {
		// Upstream v1.0.3 publishes this deterministic reference hash on its
		// own template once reconciled. It adds no ownership authority.
		delete(actualLabels, sandboxv1beta1.SandboxTemplateRefHashLabel)
	}
	if _, anchor := desired.(*corev1.ConfigMap); anchor && (actual.GetDeletionTimestamp() != nil || !apiequality.Semantic.DeepEqual(declared(actual), declared(desired))) {
		return false
	}
	return client.ObjectKeyFromObject(actual) == client.ObjectKeyFromObject(desired) && actual.GetUID() != "" && (ref.UID == "" || actual.GetUID() == ref.UID) &&
		maps.Equal(actualLabels, desired.GetLabels()) && apiequality.Semantic.DeepEqual(actual.GetOwnerReferences(), desired.GetOwnerReferences())
}

func (d *Lifecycle) ensureNative(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	for i := range natives(cm, record) {
		// The anchor's UID, recorded first, becomes every later object's owner.
		object := natives(cm, record)[i]
		if object.ref == &record.Claim && record.Volume != nil && record.Storage == nil {
			// Creating the claim provisions its volume from this exact class.
			if err := d.verifyStorageClass(ctx, record); err != nil {
				return err
			}
		}
		if err := d.ensureObject(ctx, cm, record, object); err != nil {
			return err
		}
	}
	return nil
}

// ensureObject creates an object at most once. An unresolved create followed
// by absence is ambiguous and cannot authorize recreation.
func (d *Lifecycle) ensureObject(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, object native) error {
	ref, want := object.ref, declared(object.desired)
	actual := kit.Empty(object.desired)
	found, err := kit.Find(ctx, d.Client, client.ObjectKeyFromObject(object.desired), actual)
	if err != nil {
		return err
	}
	if !found {
		if ref.UID != "" || ref.CreateIssued {
			return fmt.Errorf("native %T creation or deletion is unresolved: %w", actual, sdk.ErrStaleIdentity)
		}
		actual, _ = object.desired.DeepCopyObject().(client.Object)
		if err := d.Issue(ctx, cm, record, &ref.CreateIssued, actual); err != nil {
			return err
		}
	}
	if !owned(actual, object.desired, *ref) || actual.GetDeletionTimestamp() != nil {
		return sdk.ErrStaleIdentity
	}
	if ref.UID == "" {
		ref.UID = actual.GetUID()
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	if !apiequality.Semantic.DeepEqual(declared(actual), want) {
		return fmt.Errorf("native %T drifted from the journal: %w", actual, sdk.ErrStaleIdentity)
	}
	return nil
}

// sandbox reads the exact Sandbox and verifies everything that produced it.
func (d *Lifecycle) sandbox(ctx context.Context, record *journalRecord) (*sandboxv1beta1.Sandbox, error) {
	if err := validateRuntime(record.Request); err != nil {
		return nil, err
	}
	template, desired := &extv1beta1.SandboxTemplate{}, desiredTemplate(record)
	if err := d.Client.Get(ctx, record.key(record.Template.Name), template); err != nil {
		return nil, err
	}
	if !owned(template, desired, record.Template) || template.DeletionTimestamp != nil {
		return nil, sdk.ErrStaleIdentity
	}
	// A cold resume rotates the Pod template; its behavior policies never change.
	template.Spec.SandboxBlueprint = desired.Spec.SandboxBlueprint
	if !apiequality.Semantic.DeepEqual(template.Spec, desired.Spec) {
		return nil, fmt.Errorf("SandboxTemplate behavior policies differ from the admitted template")
	}
	return d.readSandbox(ctx, record, true)
}

// readSandbox reads the exact Sandbox lifetime. Stop needs only identity:
// drifted specifications must not block it.
func (d *Lifecycle) readSandbox(ctx context.Context, record *journalRecord, validateSpec bool) (*sandboxv1beta1.Sandbox, error) {
	claim, desired := &extv1beta1.SandboxClaim{}, desiredClaim(record)
	if err := d.Client.Get(ctx, record.key(record.Claim.Name), claim); err != nil {
		return nil, err
	}
	if !owned(claim, desired, record.Claim) || validateSpec && !apiequality.Semantic.DeepEqual(claim.Spec, desired.Spec) {
		return nil, sdk.ErrStaleIdentity
	}
	if selected := claim.Status.SandboxStatus.Name; selected != "" && selected != record.Claim.Name {
		return nil, fmt.Errorf("claim selected an unexpected Sandbox")
	}
	sb := &sandboxv1beta1.Sandbox{}
	if err := d.Client.Get(ctx, record.key(record.Claim.Name), sb); err != nil {
		return nil, err
	}
	if sb.UID == "" || record.Sandbox.UID != "" && sb.UID != record.Sandbox.UID || !metav1.IsControlledBy(sb, claim) ||
		sb.Labels[extv1beta1.SandboxIDLabel] != string(claim.UID) || sb.Annotations[sandboxv1beta1.SandboxTemplateRefAnnotation] != record.Template.Name {
		return nil, sdk.ErrStaleIdentity
	}
	if validateSpec && !apiequality.Semantic.DeepEqual(sb.Spec.VolumeClaimTemplates, claim.Spec.VolumeClaimTemplates) {
		return nil, fmt.Errorf("Sandbox durable volume template differs from claim")
	}
	return sb, nil
}

func attestBlueprint(record *journalRecord, sb *sandboxv1beta1.Sandbox) error {
	want, got := desiredTemplate(record).Spec.PodTemplate, sb.Spec.PodTemplate.DeepCopy()
	if !apiequality.Semantic.DeepEqual(want.Spec, got.Spec) {
		return fmt.Errorf("Sandbox PodSpec differs from the admitted template")
	}
	metadata := got.ObjectMeta.Labels
	if metadata[extv1beta1.SandboxIDLabel] != string(record.Claim.UID) || metadata[sandboxv1beta1.SandboxTemplateRefHashLabel] != sandboxcontrollers.NameHash(record.Template.Name) {
		return sdk.ErrStaleIdentity
	}
	delete(metadata, extv1beta1.SandboxIDLabel)
	delete(metadata, sandboxv1beta1.SandboxTemplateRefHashLabel)
	if !maps.Equal(want.ObjectMeta.Labels, metadata) || !maps.Equal(want.ObjectMeta.Annotations, got.ObjectMeta.Annotations) {
		return fmt.Errorf("Sandbox Pod metadata differs from the admitted template")
	}
	return nil
}

// pod returns the Sandbox's only Pod, which must be the recorded one.
func (d *Lifecycle) pod(ctx context.Context, record *journalRecord, sb *sandboxv1beta1.Sandbox) (*corev1.Pod, error) {
	pods := &corev1.PodList{}
	if err := d.Client.List(ctx, pods, client.InNamespace(record.Namespace)); err != nil {
		return nil, err
	}
	var found *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		controlled := metav1.IsControlledBy(pod, sb)
		switch {
		case !controlled && pod.Name == sb.Name:
			return nil, sdk.ErrStaleIdentity
		case controlled && found != nil:
			return nil, fmt.Errorf("Sandbox has multiple Pods")
		case controlled:
			found = pod
		}
	}
	switch {
	case found == nil:
		return nil, apierrors.NewNotFound(corev1.Resource("pods"), sb.Name)
	case record.Pod != nil && (found.Name != record.Pod.Name || found.UID != record.Pod.UID):
		return nil, sdk.ErrStaleIdentity
	case record.PreviousPod != nil && found.UID == record.PreviousPod.UID:
		return nil, fmt.Errorf("cold resume reused the retired Pod")
	}
	return found, nil
}

// attestPod compares the realized Pod against the attested Sandbox before any
// credentials cross the network, and returns its verified storage. Upstream
// may adopt an existing Pod without reconciling its spec, so owner references
// and identity labels are not sufficient proof.
func (d *Lifecycle) attestPod(ctx context.Context, record *journalRecord, sb *sandboxv1beta1.Sandbox, pod *corev1.Pod) (*storageIdentity, error) {
	if err := attestBlueprint(record, sb); err != nil {
		return nil, err
	}
	template := sb.Spec.PodTemplate
	want := maps.Clone(template.ObjectMeta.Labels)
	want[sandboxcontrollers.SandboxNameHashLabel] = sandboxcontrollers.NameHash(sb.Name)
	// Only agent-sandbox's own bookkeeping annotations are allowlisted:
	// annotations can select network and runtime integrations, so any other
	// realized mutation must recycle the workspace before bootstrap.
	annotations := maps.Clone(pod.Annotations)
	delete(annotations, sandboxv1beta1.SandboxPropagatedLabelsAnnotation)
	delete(annotations, sandboxv1beta1.SandboxPropagatedAnnotationsAnnotation)
	if pod.UID == "" || pod.Name != sb.Name || !maps.Equal(want, pod.Labels) || !maps.Equal(template.ObjectMeta.Annotations, annotations) {
		return nil, fmt.Errorf("Pod metadata differs from the exact Sandbox")
	}
	actual := pod.Spec
	if record.Volume != nil {
		// Upstream injects the durable claim volume, whose per-Sandbox name the
		// template cannot render. A read-only source is retained, so it fails.
		actual.Volumes = slices.DeleteFunc(slices.Clone(actual.Volumes), func(volume corev1.Volume) bool {
			source := volume.PersistentVolumeClaim
			return volume.Name == durableVolumeName && source != nil && !source.ReadOnly && source.ClaimName == record.claimName()
		})
	}
	if !kit.PodSpecsMatch(template.Spec, actual) {
		return nil, fmt.Errorf("Pod specification differs from the admitted Sandbox")
	}
	if kit.RestartedContainer(pod) {
		return nil, fmt.Errorf("runtime process restarted within the same Pod: %w", sdk.ErrStaleIdentity)
	}
	return d.verifyStorage(ctx, record, sb)
}
