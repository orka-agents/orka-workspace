package sandbox

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	profilev1alpha1 "github.com/orka-agents/orka-workspace/providers/sandbox/api/v1alpha1"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

const durableVolumeName = "orka-workspace"
const durableMountPath = "/durable/orka-workspace"

func validateDeletionPolicy(policy api.ExecutionWorkspaceDeletionPolicy) error {
	if !kit.AllDelete(policy) {
		return fmt.Errorf("Sandbox supports only all-Delete dispositions")
	}
	return nil
}

// verifySuspendable resolves the frozen retention limit, then requires the
// workspace to still permit data-only suspension.
func (d *Lifecycle) verifySuspendable(ctx context.Context, record *journalRecord) error {
	// Older journals omitted retention. Re-resolve only their pinned immutable
	// profile; already reserved journals remain frozen.
	if !record.RetentionResolved {
		profile, err := d.profile(ctx, record)
		if err != nil {
			return err
		}
		freezeRetention(record, profile)
	}
	return d.validateWorkspaceLifecycle(ctx, record, true)
}

func (d *Lifecycle) validateWorkspaceLifecycle(ctx context.Context, record *journalRecord, suspend bool) error {
	workspace, err := kit.Workspace(ctx, d.Client, record.Request.Key)
	if err != nil {
		return err
	}
	if workspace.Spec.ClassBinding != record.Request.Runtime.ClassBinding {
		return sdk.ErrStaleIdentity
	}
	lifecycle, session := workspace.Spec.Lifecycle, workspace.Spec.SessionRef
	if err := validateDeletionPolicy(lifecycle.DeletionPolicy); err != nil || !suspend {
		return err
	}
	idle, life := lifecycle.IdleTimeout, lifecycle.MaxLifetime
	switch {
	case workspace.Spec.Mode != api.ExecutionWorkspaceModeInteractive || session == nil || session.Name == "" || session.UID == "" || !slices.Contains(lifecycle.AllowedOnDetach, api.WorkspaceOnDetachSuspend):
		return fmt.Errorf("Sandbox suspension requires interactive session reuse and allowed Suspend")
	case idle == nil && life == nil || idle != nil && idle.Duration <= 0 || life != nil && life.Duration <= 0:
		return fmt.Errorf("Sandbox suspension requires a positive retention expiry")
	case idle != nil && life != nil && life.Duration < idle.Duration:
		return fmt.Errorf("Sandbox maxLifetime must be at least idleTimeout")
	case record.MaxSuspended != nil && life == nil:
		return fmt.Errorf("suspended count cap requires a positive maxLifetime")
	default:
		return nil
	}
}

// profile reads the exact frozen profile, nil when the class names none.
func (d *Lifecycle) profile(ctx context.Context, record *journalRecord) (*profilev1alpha1.SandboxWorkspaceProfile, error) {
	if record.Request.ParametersRef == nil {
		return nil, nil
	}
	profile := &profilev1alpha1.SandboxWorkspaceProfile{}
	if err := kit.Parameters(ctx, d.Client, record.Request, profilev1alpha1.GroupVersion.WithKind("SandboxWorkspaceProfile"), profile); err != nil {
		return nil, err
	}
	return profile, profile.Validate()
}

func freezeRetention(record *journalRecord, profile *profilev1alpha1.SandboxWorkspaceProfile) {
	record.RetentionResolved, record.MaxSuspended = true, nil
	if profile != nil && profile.Spec.Retention != nil && profile.Spec.Retention.MaxSuspendedWorkspaces != nil {
		record.MaxSuspended = new(*profile.Spec.Retention.MaxSuspendedWorkspaces)
	}
}

func (d *Lifecycle) resolveProfile(ctx context.Context, record *journalRecord) error {
	profile, err := d.profile(ctx, record)
	if err != nil {
		return err
	}
	freezeRetention(record, profile)
	if profile == nil || profile.Spec.Suspend == nil {
		return nil
	}
	if err := d.validateWorkspaceLifecycle(ctx, record, true); err != nil {
		return err
	}
	volume, err := profile.Spec.Suspend.ResolveVolume()
	if err != nil {
		return err
	}
	if err := validateDurableRuntime(record); err != nil {
		return err
	}
	class, err := d.storageClass(ctx, volume.StorageClassName)
	if err != nil {
		return err
	}
	if class.UID == "" || class.Provisioner == "" || class.Provisioner == "kubernetes.io/no-provisioner" || !reclaims(class) {
		return fmt.Errorf("durable StorageClass must dynamically provision with Delete reclaim policy")
	}
	volume.StorageClassName = class.Name
	record.Volume, record.StorageClassUID = &volume, class.UID
	return nil
}

// storageClass reads a named class, or the only default one.
func (d *Lifecycle) storageClass(ctx context.Context, name string) (*storagev1.StorageClass, error) {
	class := &storagev1.StorageClass{}
	if name != "" {
		return class, d.Client.Get(ctx, types.NamespacedName{Name: name}, class)
	}
	classes := &storagev1.StorageClassList{}
	if err := d.Client.List(ctx, classes); err != nil {
		return nil, err
	}
	defaults := slices.DeleteFunc(classes.Items, func(class storagev1.StorageClass) bool {
		return class.Annotations["storageclass.kubernetes.io/is-default-class"] != "true" && class.Annotations["storageclass.beta.kubernetes.io/is-default-class"] != "true"
	})
	if len(defaults) != 1 {
		return nil, fmt.Errorf("durable storage requires exactly one default StorageClass; found %d", len(defaults))
	}
	return &defaults[0], nil
}

func reclaims(class *storagev1.StorageClass) bool {
	return class.DeletionTimestamp == nil && *cmp.Or(class.ReclaimPolicy, new(corev1.PersistentVolumeReclaimDelete)) == corev1.PersistentVolumeReclaimDelete
}

func (d *Lifecycle) verifyStorageClass(ctx context.Context, record *journalRecord) error {
	class, err := d.storageClass(ctx, record.Volume.StorageClassName)
	if err != nil {
		return err
	}
	if class.UID != record.StorageClassUID || !reclaims(class) {
		return fmt.Errorf("pinned StorageClass changed: %w", sdk.ErrStaleIdentity)
	}
	return nil
}

// volumeTemplate renders a volume that ResolveVolume already normalized, so
// its capacity always parses.
func volumeTemplate(volume *profilev1alpha1.SandboxDurableVolume) sandboxv1beta1.PersistentVolumeClaimTemplate {
	modes := make([]corev1.PersistentVolumeAccessMode, len(volume.AccessModes))
	for i, mode := range volume.AccessModes {
		modes[i] = corev1.PersistentVolumeAccessMode(mode)
	}
	result := sandboxv1beta1.PersistentVolumeClaimTemplate{Spec: corev1.PersistentVolumeClaimSpec{
		StorageClassName: &volume.StorageClassName, AccessModes: modes,
		Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(volume.Capacity)}},
	}}
	result.Name = durableVolumeName
	return result
}

// verifyStorage proves the Sandbox's durable claim and volume, nil without one.
func (d *Lifecycle) verifyStorage(ctx context.Context, record *journalRecord, sb *sandboxv1beta1.Sandbox) (*storageIdentity, error) {
	if record.Volume == nil {
		return nil, nil
	}
	claim := &corev1.PersistentVolumeClaim{}
	if err := d.Client.Get(ctx, record.key(record.claimName()), claim); err != nil {
		return nil, err
	}
	if claim.UID == "" || !metav1.IsControlledBy(claim, sb) || claim.DeletionTimestamp != nil {
		return nil, fmt.Errorf("durable PVC ownership or lifetime changed: %w", sdk.ErrStaleIdentity)
	}
	expected, actual := volumeTemplate(record.Volume).Spec, *claim.Spec.DeepCopy()
	actual.VolumeName = ""
	if actual.VolumeMode != nil && *actual.VolumeMode == corev1.PersistentVolumeFilesystem {
		actual.VolumeMode = nil
	}
	slices.Sort(actual.AccessModes)
	slices.Sort(expected.AccessModes)
	if !apiequality.Semantic.DeepEqual(actual, expected) {
		return nil, fmt.Errorf("durable PVC spec differs from its frozen volume template")
	}
	if claim.Spec.VolumeName == "" {
		return nil, fmt.Errorf("durable PVC is not bound")
	}
	volume := &corev1.PersistentVolume{}
	if err := d.Client.Get(ctx, types.NamespacedName{Name: claim.Spec.VolumeName}, volume); err != nil {
		return nil, err
	}
	ref := volume.Spec.ClaimRef
	if volume.UID == "" || volume.DeletionTimestamp != nil || ref == nil || ref.UID != claim.UID || ref.Name != claim.Name || ref.Namespace != claim.Namespace ||
		volume.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete || volume.Annotations["pv.kubernetes.io/provisioned-by"] == "" || volume.Spec.StorageClassName != record.Volume.StorageClassName {
		return nil, fmt.Errorf("durable PV does not prove dynamically provisioned all-Delete ownership")
	}
	identity := &storageIdentity{ClaimName: claim.Name, ClaimUID: claim.UID, VolumeName: volume.Name, VolumeUID: volume.UID}
	if record.Storage == nil {
		return identity, d.verifyStorageClass(ctx, record)
	}
	if *record.Storage != *identity {
		return nil, fmt.Errorf("retained PVC or PV identity changed: %w", sdk.ErrStaleIdentity)
	}
	return identity, nil
}

func validateDurableRuntime(record *journalRecord) error {
	container := record.Request.Runtime.Template.Spec.Containers[0]
	mounted, configured := false, false
	for _, mount := range container.VolumeMounts {
		if mount.Name != durableVolumeName {
			continue
		}
		if mount.MountPath != durableMountPath || mount.ReadOnly || mount.SubPath != "" || mount.SubPathExpr != "" {
			return fmt.Errorf("durable workspace mount differs from the supported layout")
		}
		mounted = true
	}
	for _, env := range container.Env {
		if env.Name != "ORKA_ACP_DURABLE_WORKSPACE_DIR" {
			continue
		}
		if env.Value != durableMountPath || env.ValueFrom != nil {
			return fmt.Errorf("durable workspace environment differs from the supported layout")
		}
		configured = true
	}
	if !mounted || !configured {
		return fmt.Errorf("suspend-capable runtime is missing the admitted durable mount or environment")
	}
	return validateRuntimeVolumes(record.Request.Runtime)
}
