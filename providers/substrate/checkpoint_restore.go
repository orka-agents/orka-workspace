package substrate

import (
	"context"
	"fmt"
	"maps"
	"reflect"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func (d *Lifecycle) verifyInheritedCheckpoint(ctx context.Context, record *journalRecord) error {
	if record.InheritedCheckpoint == nil && record.InheritedCatalog == nil {
		return nil
	}
	if record.InheritedCheckpoint == nil || record.InheritedCatalog == nil {
		return fmt.Errorf("native restore lost its exact catalog ownership")
	}
	_, artifact, err := d.readCatalogReference(ctx, record.Request.Key.Namespace, record.InheritedCatalog)
	if err != nil {
		return err
	}
	if !artifact.Owners[workspaceArtifactOwner(record.Request.Key)] || artifact.Deleting || artifact.ClassBinding != record.Request.Runtime.ClassBinding || artifact.ProviderBinding.UID != record.Request.Key.ProviderUID || !reflect.DeepEqual(artifact.Checkpoint, *record.InheritedCheckpoint) {
		return sdk.ErrStaleIdentity
	}
	return d.verifyCheckpoint(ctx, record.InheritedCheckpoint)
}

// importCheckpoint acquires the exact retained artifact a first sequence
// restores from, before any native object exists.
func (d *Lifecycle) importCheckpoint(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	key, ref := record.Request.Key, record.Request.RestoreFrom
	if ref == nil || record.Request.Sequence != 1 {
		return nil
	}
	if !record.SuspendEnabled {
		return fmt.Errorf("checkpoint restore requires a DataOnly profile")
	}
	reference, artifact, err := d.restoreSource(ctx, record)
	if err != nil {
		return err
	}
	workspace, err := kit.Workspace(ctx, d.Client, key)
	if err != nil {
		return err
	}
	if artifact.SourceWorkspace.UID == workspace.UID || artifact.Digest != ref.Digest || artifact.ClassBinding != record.Request.Runtime.ClassBinding || artifact.ProviderBinding != workspace.Spec.ProviderBinding || artifact.Checkpoint.Atespace != record.Atespace || artifact.Placement != record.Placement || !compatibleRestore(artifact.TemplateSpec, record.TemplateSpec) {
		return fmt.Errorf("checkpoint restore changed source identity, namespace, class, provider, infrastructure or durable layout")
	}
	transition, err := verifyRestoreInfrastructure(artifact, record)
	if err != nil {
		return err
	}
	if err := d.acquireCatalog(ctx, key.Namespace, reference, artifactOwner(checkpointOwnerKind, key.Namespace, ref.Name, ref.UID), workspaceArtifactOwner(key)); err != nil {
		return err
	}
	checkpoint := &artifact.Checkpoint
	if err := d.verifyCheckpoint(ctx, checkpoint); err != nil {
		return err
	}
	if inherited := record.InheritedCheckpoint; record.InheritedCatalog != nil {
		if inherited == nil || inherited.Tag != checkpoint.Tag || record.CreateTemplate != checkpoint.Template {
			return sdk.ErrStaleIdentity
		}
		return nil
	}
	if record.Template.CreateIssued || record.Actor.CreateIssued {
		return fmt.Errorf("native restore lost import intent after materialization")
	}
	record.InheritedCheckpoint, record.InheritedCatalog, record.CreateTemplate = checkpoint, reference, checkpoint.Template
	if record.WorkerImageProvenance, err = inheritWorkerImageProvenance(nil, transition); err != nil {
		return err
	}
	return d.Save(ctx, cm, record)
}

// verifyRestoreInfrastructure applies the same data-only rule as a resume:
// only the operator pool's current, digest-pinned worker image may differ from
// the checkpoint's.
func verifyRestoreInfrastructure(artifact *checkpointArtifact, record *journalRecord) (*workerImageTransition, error) {
	transition, err := dataResumeRuntimePool(artifact.RuntimePoolSpec, record.RuntimePoolSpec, metav1.Now())
	recorded := artifact.RuntimePoolOperatorLabels
	switch {
	case err != nil:
		return nil, fmt.Errorf("checkpoint restore changed worker infrastructure: %w", err)
	case recorded == nil && transition != nil:
		// A catalog published before labels were recorded cannot prove its
		// labels survived an image transition. Without one, it keeps the
		// rule it was published under: an identical pool specification.
		return nil, fmt.Errorf("checkpoint restore onto a new worker image requires recorded operator worker pool labels")
	case recorded != nil && !maps.Equal(recorded, operatorPoolLabels(record)):
		return nil, fmt.Errorf("checkpoint restore changed the operator worker pool labels")
	default:
		return transition, nil
	}
}

// restoreSource finds the artifact to import: the recorded one, one whose
// ownership committed before the import journal write was lost, or the public
// checkpoint's.
func (d *Lifecycle) restoreSource(ctx context.Context, record *journalRecord) (*catalogReference, *checkpointArtifact, error) {
	if record.InheritedCatalog != nil {
		_, artifact, err := d.readCatalogReference(ctx, record.Request.Key.Namespace, record.InheritedCatalog)
		return record.InheritedCatalog, artifact, err
	}
	reference, artifact, err := d.acquiredSource(ctx, record)
	if err != nil || artifact != nil {
		return reference, artifact, err
	}
	return d.publishedSource(ctx, record)
}

func (d *Lifecycle) acquiredSource(ctx context.Context, record *journalRecord) (reference *catalogReference, artifact *checkpointArtifact, err error) {
	key, ref := record.Request.Key, record.Request.RestoreFrom
	items, err := d.listCatalogs(ctx, key.Namespace)
	if err != nil {
		return nil, nil, err
	}
	for i := range items {
		candidate, err := decodeCatalog(&items[i])
		if err != nil {
			return nil, nil, err
		}
		if _, exported := candidate.Owners[artifactOwner(checkpointOwnerKind, key.Namespace, ref.Name, ref.UID)]; !exported || candidate.Digest != ref.Digest || !candidate.Owners[workspaceArtifactOwner(key)] {
			continue
		}
		if artifact != nil {
			return nil, nil, fmt.Errorf("checkpoint import has ambiguous ownership")
		}
		reference, artifact = artifactReference(&items[i], candidate), candidate
	}
	return reference, artifact, nil
}

func (d *Lifecycle) publishedSource(ctx context.Context, record *journalRecord) (*catalogReference, *checkpointArtifact, error) {
	key, ref := record.Request.Key, record.Request.RestoreFrom
	checkpoint := &api.ExecutionWorkspaceCheckpoint{}
	if err := d.Client.Get(ctx, types.NamespacedName{Namespace: key.Namespace, Name: ref.Name}, checkpoint); err != nil {
		return nil, nil, err
	}
	cm, index, err := d.readExport(ctx, checkpoint)
	if err != nil {
		return nil, nil, err
	}
	if err := requireExportProtection(cm); err != nil {
		return nil, nil, err
	}
	if index.AcquisitionIssued != nil && !*index.AcquisitionIssued {
		return nil, nil, fmt.Errorf("checkpoint export never issued its retained-reference acquisition")
	}
	status, condition := checkpoint.Status, meta.FindStatusCondition(checkpoint.Status.Conditions, conditionReady)
	importable := checkpoint.DeletionTimestamp == nil && !index.Retiring && status.Phase == phaseReady && condition != nil && condition.Status == metav1.ConditionTrue && condition.ObservedGeneration == checkpoint.Generation
	transferring := checkpoint.DeletionTimestamp != nil && controllerutil.ContainsFinalizer(checkpoint, checkpointFinalizer) && status.Phase == phaseDeleting && index.allowsRetiringTransfer(record.Request)
	if checkpoint.UID != ref.UID || status.Digest != ref.Digest || !importable && !transferring || checkpoint.Spec.WorkspaceRef.UID == key.WorkspaceUID || status.ClassBinding == nil || *status.ClassBinding != record.Request.Runtime.ClassBinding {
		return nil, nil, fmt.Errorf("restoreFrom does not identify a Ready checkpoint at the exact UID, digest and class revision")
	}
	_, artifact, err := d.readCatalogReference(ctx, key.Namespace, &index.Artifact)
	return &index.Artifact, artifact, err
}
