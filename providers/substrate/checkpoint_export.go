package substrate

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const exportProtectionFinalizer = ControllerName + "/checkpoint-export"
const exportReleasedAnnotation = ControllerName + "/checkpoint-export-released"

// errAdvance ends a pass at a durable export fence. The next pass continues
// at once from what was committed.
var errAdvance = errors.New("checkpoint export advanced")

func checkpointOwner(checkpoint api.ObjectIdentityReference) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: api.GroupVersion.String(), Kind: "ExecutionWorkspaceCheckpoint", Name: checkpoint.Name, UID: checkpoint.UID}}
}

func exportRecord(cm *corev1.ConfigMap) (*checkpointExport, error) {
	index := &checkpointExport{}
	if err := decodeRecord(cm, exportDataKey, index); err != nil {
		return nil, err
	}
	if index.Version == legacyCatalogVersion {
		return nil, errLegacyNativeState
	}
	expected := map[string]string{exportLabel: string(index.Checkpoint.UID), providerLabel: string(index.ProviderUID)}
	if index.Version != catalogVersion || !kit.Present(cm.UID, index.Checkpoint.UID, index.SourceWorkspace.UID, index.ProviderUID) ||
		!kit.Present(cm.Namespace, index.Checkpoint.Name, index.SourceWorkspace.Name) || !index.Artifact.complete() ||
		client.ObjectKeyFromObject(cm) != exportKey(cm.Namespace, index.Checkpoint.UID) || !labeled(cm, expected) || !reflect.DeepEqual(cm.OwnerReferences, checkpointOwner(index.Checkpoint)) {
		return nil, sdk.ErrStaleIdentity
	}
	if released := cm.Annotations[exportReleasedAnnotation]; released != "" && (released != exportReleaseProof(cm) || slices.Contains(cm.Finalizers, exportProtectionFinalizer)) {
		return nil, fmt.Errorf("checkpoint export release acknowledgement is invalid")
	}
	seen := map[api.AllocationKey]bool{}
	for _, transfer := range index.Transfers {
		key := transfer.Key
		if !index.Retiring || seen[key] || key.Validate() != nil || key.Namespace != cm.Namespace || key.ProviderUID != index.ProviderUID || transfer.Sequence != 1 || transfer.Revision == "" {
			return nil, fmt.Errorf("checkpoint export transfer fence is invalid")
		}
		seen[key] = true
	}
	return index, nil
}

func exportReleaseProof(cm *corev1.ConfigMap) string {
	return kit.Digest([]byte(string(cm.UID) + "\n" + cm.Data[exportDataKey]))
}

func exportReleased(cm *corev1.ConfigMap) bool { return cm.Annotations[exportReleasedAnnotation] != "" }

func requireExportProtection(cm *corev1.ConfigMap) error {
	if exportReleased(cm) || !slices.Contains(cm.Finalizers, exportProtectionFinalizer) {
		return fmt.Errorf("checkpoint export index is not protected for retained-reference acquisition")
	}
	return nil
}

// protectExport precedes publishing the digest or acquiring a catalog
// reference. An already-deleting legacy index cannot safely gain a finalizer.
func (d *Lifecycle) protectExport(ctx context.Context, cm *corev1.ConfigMap) error {
	if exportReleased(cm) || slices.Contains(cm.Finalizers, exportProtectionFinalizer) {
		return nil
	}
	if !cm.DeletionTimestamp.IsZero() {
		return fmt.Errorf("unprotected checkpoint export index is already deleting; cleanup is closed")
	}
	cm.Finalizers = append(cm.Finalizers, exportProtectionFinalizer)
	return d.Client.Update(ctx, cm)
}

// releaseExport acknowledges the release on the exact index, then deletes it.
func (d *Lifecycle) releaseExport(ctx context.Context, cm *corev1.ConfigMap) error {
	if !exportReleased(cm) {
		metav1.SetMetaDataAnnotation(&cm.ObjectMeta, exportReleasedAnnotation, exportReleaseProof(cm))
		cm.Finalizers = slices.DeleteFunc(cm.Finalizers, func(value string) bool { return value == exportProtectionFinalizer })
		if err := d.Client.Update(ctx, cm); err != nil {
			return err
		}
	}
	if !cm.DeletionTimestamp.IsZero() {
		return nil
	}
	return client.IgnoreNotFound(d.Client.Delete(ctx, cm, client.Preconditions{UID: &cm.UID}))
}

func (d *Lifecycle) saveExport(ctx context.Context, cm *corev1.ConfigMap, index *checkpointExport) error {
	if err := encodeRecord(cm, exportDataKey, index); err != nil {
		return err
	}
	return d.Client.Update(ctx, cm)
}

// releaseReference gives up an export's retained reference once every
// admitted import acquired its own. It returns whether no acquisition was
// ever issued, in which case only the index itself is retired.
func (d *Lifecycle) releaseReference(ctx context.Context, cm *corev1.ConfigMap, index *checkpointExport) (neverAcquired bool, err error) {
	if neverAcquired, err = d.exportNeverAcquired(ctx, cm, index); err != nil {
		return false, err
	}
	if !index.Retiring {
		if !neverAcquired {
			if err := d.freezeExportTransfers(ctx, cm, index); err != nil {
				return false, err
			}
		}
		index.Retiring = true
		return false, cmp.Or(d.saveExport(ctx, cm, index), errAdvance)
	}
	if neverAcquired {
		return true, nil
	}
	if err := d.awaitTransfers(ctx, cm.Namespace, index); err != nil {
		return false, err
	}
	if err := d.releaseCatalog(ctx, cm.Namespace, &index.Artifact, index.publicOwner(cm.Namespace)); err != nil {
		return false, err
	}
	return false, d.collectCatalog(ctx, client.ObjectKey{Namespace: cm.Namespace, Name: index.Artifact.Name})
}

// freezeExportTransfers fixes the set of admitted imports that may still
// acquire the artifact. An old cleanup may already have released its public
// owner; it must never adopt new candidates on retry. Independently acquired
// owners remain valid.
func (d *Lifecycle) freezeExportTransfers(ctx context.Context, cm *corev1.ConfigMap, index *checkpointExport) error {
	_, artifact, err := d.readCatalogReference(ctx, cm.Namespace, &index.Artifact)
	if err != nil {
		return err
	}
	if err := validateExportArtifact(cm.Namespace, index, artifact); err != nil {
		return err
	}
	if !artifact.Owners[index.publicOwner(cm.Namespace)] {
		return nil
	}
	workspaces := &api.ExecutionWorkspaceList{}
	if err := d.Client.List(ctx, workspaces, client.InNamespace(cm.Namespace)); err != nil {
		return err
	}
	for i := range workspaces.Items {
		workspace := &workspaces.Items[i]
		if !importing(workspace) || !index.selectedBy(workspace) || workspace.Spec.ProviderBinding.UID != artifact.ProviderBinding.UID {
			continue
		}
		request := workspace.Spec.Workload
		// awaitTransfers compares the full provider binding: refusing it here
		// would keep every other import out of the fence.
		if request.Runtime == nil || request.Runtime.ClassBinding != artifact.ClassBinding || request.Key.WorkspaceUID != workspace.UID || request.Key.ProviderUID != artifact.ProviderBinding.UID || request.Sequence != 1 || request.Validate() != nil {
			return sdk.ErrStaleIdentity
		}
		index.Transfers = append(index.Transfers, transferOf(*request))
	}
	slices.SortFunc(index.Transfers, func(a, b checkpointTransfer) int {
		return strings.Compare(workspaceArtifactOwner(a.Key), workspaceArtifactOwner(b.Key))
	})
	return nil
}

func transferOf(request sdk.WorkloadRequest) checkpointTransfer {
	return checkpointTransfer{Key: request.Key, Sequence: request.Sequence, Revision: request.Revision}
}

// imports reports a workspace whose request restores exactly this export
// under the artifact's class and provider.
func (index *checkpointExport) imports(workspace *api.ExecutionWorkspace, artifact *checkpointArtifact) bool {
	request := workspace.Spec.Workload
	return index.selectedBy(workspace) && request.Runtime != nil && request.Runtime.ClassBinding == artifact.ClassBinding && workspace.Spec.ProviderBinding == artifact.ProviderBinding
}

func (index *checkpointExport) selectedBy(workspace *api.ExecutionWorkspace) bool {
	request := workspace.Spec.Workload
	return request != nil && request.RestoreFrom != nil && *request.RestoreFrom == index.restoreReference()
}

func (index *checkpointExport) restoreReference() api.WorkloadCheckpointReference {
	return api.WorkloadCheckpointReference{Name: index.Checkpoint.Name, UID: index.Checkpoint.UID, Digest: index.Artifact.Digest}
}

// importing reports an admitted workspace that may still acquire a checkpoint.
func importing(workspace *api.ExecutionWorkspace) bool {
	return kit.HasCoreAdmission(workspace) && !kit.Retiring(workspace)
}

// awaitTransfers waits until every frozen import acquired its own reference or
// can never do so.
func (d *Lifecycle) awaitTransfers(ctx context.Context, namespace string, index *checkpointExport) error {
	_, artifact, err := d.readCatalogReference(ctx, namespace, &index.Artifact)
	if err != nil {
		return err
	}
	if err := validateExportArtifact(namespace, index, artifact); err != nil {
		return err
	}
	for _, transfer := range index.Transfers {
		workspace := &api.ExecutionWorkspace{}
		found, err := kit.Find(ctx, d.Client, kit.WorkspaceKey(transfer.Key), workspace)
		if err != nil {
			return err
		}
		if !found || workspace.UID != transfer.Key.WorkspaceUID || !importing(workspace) || artifact.Owners[workspaceArtifactOwner(transfer.Key)] {
			continue
		}
		if !index.imports(workspace, artifact) || transferOf(*workspace.Spec.Workload) != transfer {
			return sdk.ErrStaleIdentity
		}
		return kit.ErrPending
	}
	return nil
}

func (d *Lifecycle) exportNeverAcquired(ctx context.Context, cm *corev1.ConfigMap, index *checkpointExport) (bool, error) {
	if index.AcquisitionIssued == nil || *index.AcquisitionIssued {
		return false, nil // Legacy or issued acquisition may have committed.
	}
	if len(index.Transfers) != 0 {
		return false, fmt.Errorf("never-acquired export has an invalid transfer fence")
	}
	_, artifact, err := d.readCatalogReference(ctx, cm.Namespace, &index.Artifact)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err == nil && artifact.Owners[index.publicOwner(cm.Namespace)] {
		err = fmt.Errorf("never-acquired export unexpectedly owns retained data")
	}
	return false, err
}

func (index *checkpointExport) allowsRetiringTransfer(request sdk.WorkloadRequest) bool {
	return index.Retiring && slices.Contains(index.Transfers, transferOf(request))
}

// Catalog tombstones must outlive an unreleased export index even after its
// checkpoint vanishes, so either controller ordering preserves release evidence.
func (d *Lifecycle) catalogExportReleasePending(ctx context.Context, cm *corev1.ConfigMap, artifact *checkpointArtifact) (bool, error) {
	indexes := &corev1.ConfigMapList{}
	if err := d.Client.List(ctx, indexes, client.InNamespace(cm.Namespace), client.MatchingLabels{providerLabel: string(artifact.ProviderBinding.UID)}, client.HasLabels{exportLabel}); err != nil {
		return false, err
	}
	for i := range indexes.Items {
		index, err := exportRecord(&indexes.Items[i])
		if err != nil {
			return false, err
		}
		if index.Artifact.Name != cm.Name {
			continue
		}
		if index.Artifact != *artifactReference(cm, artifact) || validateExportArtifact(cm.Namespace, index, artifact) != nil {
			return false, sdk.ErrStaleIdentity
		}
		if !exportReleased(&indexes.Items[i]) {
			return true, nil
		}
	}
	return false, nil
}

func validateExportArtifact(namespace string, index *checkpointExport, artifact *checkpointArtifact) error {
	if _, recorded := artifact.Owners[index.sourceOwner(namespace)]; !recorded || artifact.ProviderBinding.UID != index.ProviderUID {
		return sdk.ErrStaleIdentity
	}
	return nil
}
