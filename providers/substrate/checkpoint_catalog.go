package substrate

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	catalogLabel     = "substrate.workspace.orka.ai/checkpoint-catalog"
	catalogFinalizer = ControllerName + "/checkpoint-data"
	catalogDataKey   = "checkpoint.json"
	catalogVersion   = "substrate.workspace.checkpoint.v2"
	// legacyCatalogVersion catalogs and export indexes hold Agent Substrate
	// v0.1.0 Tags. They are never adopted; see errLegacyNativeState.
	legacyCatalogVersion = "substrate.workspace.checkpoint.v1"
	exportLabel          = "substrate.workspace.orka.ai/checkpoint-uid"
	exportDataKey        = "export.json"

	maxCheckpointRecordBytes = 512 << 10
	maxCatalogOwners         = 2048
)

// Owners are exact Kubernetes object lifetimes. A false entry is a release
// tombstone; it keeps cleanup evidence until that object's finalization ends.
type checkpointArtifact struct {
	Version         string            `json:"version"`
	Digest          string            `json:"digest"`
	Checkpoint      checkpointRecord  `json:"checkpoint"`
	TemplateSpec    *pb.ActorTemplate `json:"templateSpec"`
	RuntimePoolSpec json.RawMessage   `json:"runtimePoolSpec"`
	// RuntimePoolOperatorLabels are the operator WorkerPool's own labels the
	// checkpoint was taken under; a restore requires them unchanged. An empty
	// set is recorded explicitly, so nil identifies a catalog published before
	// labels were recorded.
	RuntimePoolOperatorLabels map[string]string           `json:"runtimePoolOperatorLabels"`
	Placement                 api.PodReference            `json:"placement"`
	SourceWorkspace           api.ObjectIdentityReference `json:"sourceWorkspace"`
	ClassBinding              api.ImmutableObjectBinding  `json:"classBinding"`
	ProviderBinding           api.ImmutableObjectBinding  `json:"providerBinding"`
	Owners                    map[string]bool             `json:"owners"`
	Deleting                  bool                        `json:"deleting,omitempty"`
	Collected                 bool                        `json:"collected,omitempty"`
}

// This index is named from the public object's UID, never from its name or
// status digest. Native identities remain in the private artifact catalog.
type checkpointExport struct {
	Version           string                      `json:"version"`
	Checkpoint        api.ObjectIdentityReference `json:"checkpoint"`
	SourceWorkspace   api.ObjectIdentityReference `json:"sourceWorkspace"`
	ProviderUID       types.UID                   `json:"providerUID"`
	Artifact          catalogReference            `json:"artifact"`
	AcquisitionIssued *bool                       `json:"acquisitionIssued,omitempty"`
	Retiring          bool                        `json:"retiring,omitempty"`
	Transfers         []checkpointTransfer        `json:"transfers,omitempty"`
}

type checkpointTransfer struct {
	Key      api.AllocationKey `json:"key"`
	Sequence int64             `json:"sequence"`
	Revision string            `json:"revision"`
}

// decodeRecord reads one bounded JSON record from a provider ConfigMap.
func decodeRecord(cm *corev1.ConfigMap, key string, out any) error {
	raw := []byte(cm.Data[key])
	if len(raw) == 0 || len(raw) > maxCheckpointRecordBytes || json.Unmarshal(raw, out) != nil {
		return fmt.Errorf("checkpoint record %s is missing, oversized or unreadable", key)
	}
	return nil
}

func encodeRecord(cm *corev1.ConfigMap, key string, record any) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if len(data) > maxCheckpointRecordBytes {
		return fmt.Errorf("checkpoint record %s exceeds its limit", key)
	}
	cm.Data = map[string]string{key: string(data)}
	return nil
}

func derivedKey(namespace, prefix, identity string) types.NamespacedName {
	return types.NamespacedName{Namespace: namespace, Name: kit.ObjectName(prefix, identity)}
}

func catalogKey(namespace, tagUID string) types.NamespacedName {
	return derivedKey(namespace, "substrate-data-", tagUID)
}

func exportKey(namespace string, uid types.UID) types.NamespacedName {
	return derivedKey(namespace, "substrate-export-", string(uid))
}

const (
	workspaceOwnerKind  = "workspace"
	checkpointOwnerKind = "checkpoint"
)

func artifactOwner(kind, namespace, name string, uid types.UID) string {
	return kind + ":" + namespace + "/" + name + ":" + string(uid)
}

func workspaceArtifactOwner(key sdk.AllocationKey) string {
	return artifactOwner(workspaceOwnerKind, key.Namespace, key.Name, key.WorkspaceUID)
}

func publicArtifactOwner(checkpoint *api.ExecutionWorkspaceCheckpoint) string {
	return artifactOwner(checkpointOwnerKind, checkpoint.Namespace, checkpoint.Name, checkpoint.UID)
}

// publicOwner and sourceOwner are the two references an export moves between.
func (index *checkpointExport) publicOwner(namespace string) string {
	return artifactOwner(checkpointOwnerKind, namespace, index.Checkpoint.Name, index.Checkpoint.UID)
}

func (index *checkpointExport) sourceOwner(namespace string) string {
	return artifactOwner(workspaceOwnerKind, namespace, index.SourceWorkspace.Name, index.SourceWorkspace.UID)
}

func artifactDigest(checkpoint checkpointRecord) (string, error) {
	data, err := json.Marshal(checkpoint)
	return kit.Digest(data), err
}

func (a *checkpointArtifact) active() bool {
	for _, active := range a.Owners {
		if active {
			return true
		}
	}
	return false
}

// release turns one owner into a tombstone; losing the last one starts
// collection.
func (a *checkpointArtifact) release(owner string) {
	a.Owners[owner] = false
	a.Deleting = a.Deleting || !a.active()
}

func (r *catalogReference) complete() bool { return r != nil && kit.Present(r.Name, r.UID, r.Digest) }

// labeled reports that an object carries every expected label. Operators may
// add their own.
func labeled(object client.Object, expected map[string]string) bool {
	for key, value := range expected {
		if object.GetLabels()[key] != value {
			return false
		}
	}
	return true
}

func catalogLabels(provider types.UID) map[string]string {
	return map[string]string{catalogLabel: catalogVersion, providerLabel: string(provider)}
}

func artifactReference(cm *corev1.ConfigMap, artifact *checkpointArtifact) *catalogReference {
	return &catalogReference{Name: cm.Name, UID: string(cm.UID), Digest: artifact.Digest}
}

func (d *Lifecycle) readCatalog(ctx context.Context, key types.NamespacedName) (*corev1.ConfigMap, *checkpointArtifact, error) {
	cm := &corev1.ConfigMap{}
	if err := d.Client.Get(ctx, key, cm); err != nil {
		return nil, nil, err
	}
	artifact, err := decodeCatalog(cm)
	return cm, artifact, err
}

func decodeCatalog(cm *corev1.ConfigMap) (*checkpointArtifact, error) {
	if cm.Labels[catalogLabel] == legacyCatalogVersion {
		return nil, errLegacyNativeState
	}
	artifact := &checkpointArtifact{}
	if err := decodeRecord(cm, catalogDataKey, artifact); err != nil {
		return nil, err
	}
	if artifact.TemplateSpec == nil || !compatibleRuntimePool(artifact.RuntimePoolSpec, artifact.RuntimePoolSpec) {
		return nil, fmt.Errorf("checkpoint catalog has no valid immutable template or worker specification")
	}
	checkpoint := artifact.Checkpoint
	hash, err := artifactDigest(checkpoint)
	if err != nil {
		return nil, err
	}
	templateHash, err := templateDigest(artifact.TemplateSpec)
	if err != nil {
		return nil, err
	}
	identified := cm.UID != "" && artifact.Version == catalogVersion && client.ObjectKeyFromObject(cm) == catalogKey(cm.Namespace, checkpoint.Tag.UID) &&
		labeled(cm, catalogLabels(artifact.ProviderBinding.UID))
	complete := kit.Present(checkpoint.Atespace, checkpoint.Tag.UID, checkpoint.Template.UID, checkpoint.SnapshotURI, string(artifact.Placement.UID), string(artifact.ProviderBinding.UID)) &&
		!checkpoint.CreatedAt.IsZero() && artifact.Owners != nil && artifact.Digest == hash && checkpoint.Template.Digest == templateHash
	if !identified || !complete || artifact.Collected && (!artifact.Deleting || artifact.active()) {
		return nil, fmt.Errorf("checkpoint catalog identity or immutable provenance is invalid")
	}
	return artifact, nil
}

func (d *Lifecycle) readCatalogReference(ctx context.Context, namespace string, ref *catalogReference) (*corev1.ConfigMap, *checkpointArtifact, error) {
	if !ref.complete() {
		return nil, nil, fmt.Errorf("checkpoint catalog reference is incomplete")
	}
	cm, artifact, err := d.readCatalog(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name})
	if err != nil {
		return nil, nil, err
	}
	if *artifactReference(cm, artifact) != *ref {
		return nil, nil, sdk.ErrStaleIdentity
	}
	return cm, artifact, nil
}

func (d *Lifecycle) saveCatalog(ctx context.Context, cm *corev1.ConfigMap, artifact *checkpointArtifact) error {
	if err := encodeRecord(cm, catalogDataKey, artifact); err != nil {
		return err
	}
	return d.Client.Update(ctx, cm)
}

// updateCatalog changes one exact artifact, unless change reports no need.
func (d *Lifecycle) updateCatalog(ctx context.Context, namespace string, ref *catalogReference, change func(*corev1.ConfigMap, *checkpointArtifact) (bool, error)) error {
	return kit.Retry(func() error {
		cm, artifact, err := d.readCatalogReference(ctx, namespace, ref)
		if err != nil {
			return err
		}
		if changed, err := change(cm, artifact); err != nil || !changed {
			return err
		}
		return d.saveCatalog(ctx, cm, artifact)
	})
}

// registerCheckpoint publishes checkpoint to the catalog. It reports recovered
// when the catalog already held this checkpoint, in which case checkpoint now
// carries the catalog's first completion time.
func (d *Lifecycle) registerCheckpoint(ctx context.Context, record *journalRecord, checkpoint *checkpointRecord) (reference *catalogReference, recovered bool, err error) {
	err = kit.Retry(func() error {
		key := catalogKey(record.Request.Key.Namespace, checkpoint.Tag.UID)
		workspace, err := kit.Workspace(ctx, d.Client, record.Request.Key)
		if err != nil {
			return err
		}
		cm, artifact, err := d.readCatalog(ctx, key)
		if recovered = err == nil; recovered {
			reference = artifactReference(cm, artifact)
			return recoverRegistration(cm, artifact, workspace, record, checkpoint)
		}
		if !apierrors.IsNotFound(err) {
			return err
		}
		hash, err := artifactDigest(*checkpoint)
		if err != nil {
			return err
		}
		binding := workspace.Spec
		artifact = &checkpointArtifact{
			Version: catalogVersion, Digest: hash, Checkpoint: *checkpoint, TemplateSpec: record.TemplateSpec,
			RuntimePoolSpec: record.RuntimePoolSpec, RuntimePoolOperatorLabels: operatorPoolLabels(record), Placement: record.Placement,
			SourceWorkspace: api.ObjectIdentityReference{Name: workspace.Name, UID: workspace.UID}, ClassBinding: binding.ClassBinding, ProviderBinding: binding.ProviderBinding,
			Owners: map[string]bool{workspaceArtifactOwner(record.Request.Key): true},
		}
		cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
			Namespace: key.Namespace, Name: key.Name, Finalizers: []string{catalogFinalizer},
			Labels: catalogLabels(binding.ProviderBinding.UID),
		}}
		if err := encodeRecord(cm, catalogDataKey, artifact); err != nil {
			return err
		}
		if err := kit.CreateOnce(ctx, d.Client, cm); err != nil {
			return err
		}
		reference = artifactReference(cm, artifact)
		return nil
	})
	return reference, recovered, err
}

// recoverRegistration adopts a catalog write whose journal write or API
// response was lost, requiring it to be exactly this capture.
func recoverRegistration(cm *corev1.ConfigMap, artifact *checkpointArtifact, workspace *api.ExecutionWorkspace, record *journalRecord, checkpoint *checkpointRecord) error {
	checkpoint.CreatedAt = artifact.Checkpoint.CreatedAt
	// A catalog written before runtime stamping keeps its published, unstamped
	// record: its Tag digest already pins the snapshot, and an unstamped
	// checkpoint only forgoes cross-runtime classification.
	if artifact.Checkpoint.SandboxRuntime == nil {
		checkpoint.SandboxRuntime = nil
	}
	if artifact.Deleting || cm.DeletionTimestamp != nil || !reflect.DeepEqual(*checkpoint, artifact.Checkpoint) || artifact.ClassBinding != workspace.Spec.ClassBinding || artifact.ProviderBinding != workspace.Spec.ProviderBinding ||
		!artifact.Owners[workspaceArtifactOwner(record.Request.Key)] || !proto.Equal(artifact.TemplateSpec, record.TemplateSpec) || !compatibleRuntimePool(artifact.RuntimePoolSpec, record.RuntimePoolSpec) {
		return sdk.ErrRequestConflict
	}
	return nil
}

// acquireCatalog adds an owner while another one still holds the artifact.
func (d *Lifecycle) acquireCatalog(ctx context.Context, namespace string, ref *catalogReference, from, owner string) error {
	return d.updateCatalog(ctx, namespace, ref, func(cm *corev1.ConfigMap, artifact *checkpointArtifact) (bool, error) {
		switch {
		case artifact.Deleting || cm.DeletionTimestamp != nil:
			return false, fmt.Errorf("checkpoint is being collected")
		case artifact.Owners[owner]:
			return false, nil
		case !artifact.Owners[from]:
			return false, fmt.Errorf("checkpoint source released its reference before acquisition")
		case len(artifact.Owners) >= maxCatalogOwners:
			return false, fmt.Errorf("checkpoint reference limit reached")
		}
		artifact.Owners[owner] = true
		return true, nil
	})
}

func (d *Lifecycle) releaseCatalog(ctx context.Context, namespace string, ref *catalogReference, owner string) error {
	return d.updateCatalog(ctx, namespace, ref, func(_ *corev1.ConfigMap, artifact *checkpointArtifact) (bool, error) {
		held := artifact.Owners[owner]
		if held {
			artifact.release(owner)
		}
		return held, nil
	})
}

// listCatalogs fails closed on any legacy catalog in scope: its Tags and
// references cannot be verified against the v1 backend.
func (d *Lifecycle) listCatalogs(ctx context.Context, namespace string) ([]corev1.ConfigMap, error) {
	list := &corev1.ConfigMapList{}
	if err := d.Client.List(ctx, list, client.HasLabels{catalogLabel}, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	if slices.ContainsFunc(list.Items, func(item corev1.ConfigMap) bool { return item.Labels[catalogLabel] == legacyCatalogVersion }) {
		return nil, errLegacyNativeState
	}
	return slices.DeleteFunc(list.Items, func(item corev1.ConfigMap) bool { return item.Labels[catalogLabel] != catalogVersion }), nil
}

func tagReference(checkpoint checkpointRecord) nativeReference      { return checkpoint.Tag }
func templateReference(checkpoint checkpointRecord) nativeReference { return checkpoint.Template }

// catalogReferenced reports a catalog other than excluding whose artifact
// still needs the native object with this UID.
func (d *Lifecycle) catalogReferenced(ctx context.Context, namespace, atespace, uid string, reference func(checkpointRecord) nativeReference, excluding string) (bool, error) {
	items, err := d.listCatalogs(ctx, namespace)
	if err != nil {
		return false, err
	}
	for i := range items {
		if items[i].Name == excluding {
			continue
		}
		artifact, err := decodeCatalog(&items[i])
		if err != nil {
			return false, err
		}
		if !artifact.Collected && artifact.Checkpoint.Atespace == atespace && uid != "" && reference(artifact.Checkpoint).UID == uid {
			return true, nil
		}
	}
	return false, nil
}

// ownerLifetime reports whether an artifact owner's exact object still exists.
func (d *Lifecycle) ownerLifetime(ctx context.Context, namespace, owner string) (bool, error) {
	kind, rest, _ := strings.Cut(owner, ":")
	path, uid, _ := strings.Cut(rest, ":")
	ownerNamespace, name, _ := strings.Cut(path, "/")
	var object client.Object
	switch kind {
	case workspaceOwnerKind:
		object = &api.ExecutionWorkspace{}
	case checkpointOwnerKind:
		object = &api.ExecutionWorkspaceCheckpoint{}
	}
	if object == nil || name == "" || uid == "" || ownerNamespace != namespace {
		return false, fmt.Errorf("checkpoint owner identity is invalid")
	}
	found, err := kit.Find(ctx, d.Client, types.NamespacedName{Namespace: namespace, Name: name}, object)
	return found && object.GetUID() == types.UID(uid), err
}

// collectCatalog deletes an unowned artifact's native objects, then the
// catalog itself. Deletion is retried by observation. Tombstones outlive
// source finalization, so a missing live catalog cannot be mistaken for
// completed collection. A catalog still held by any owner is complete.
func (d *Lifecycle) collectCatalog(ctx context.Context, key types.NamespacedName) error {
	cm, artifact, err := d.readCatalog(ctx, key)
	if apierrors.IsNotFound(err) || err == nil && artifact.active() {
		return nil
	}
	if err != nil {
		return err
	}
	if !artifact.Deleting {
		artifact.Deleting = true
		if err := d.saveCatalog(ctx, cm, artifact); err != nil {
			return err
		}
	}
	if !artifact.Collected {
		if err := d.collectNative(ctx, cm, &artifact.Checkpoint); err != nil {
			return err
		}
		artifact.Collected = true
		if err := d.saveCatalog(ctx, cm, artifact); err != nil {
			return err
		}
	}
	if held, err := d.catalogExportReleasePending(ctx, cm, artifact); err != nil || held {
		return err
	}
	for owner := range artifact.Owners {
		if exists, err := d.ownerLifetime(ctx, cm.Namespace, owner); err != nil || exists {
			return err
		}
	}
	if controllerutil.RemoveFinalizer(cm, catalogFinalizer) {
		if err := d.Client.Update(ctx, cm); err != nil {
			return err
		}
	}
	return client.IgnoreNotFound(d.Client.Delete(ctx, cm, client.Preconditions{UID: &cm.UID}))
}

// collectNative deletes the Tag, then its template once nothing references it.
func (d *Lifecycle) collectNative(ctx context.Context, cm *corev1.ConfigMap, checkpoint *checkpointRecord) error {
	tag, err := optional(d.control.GetTag(ctx, &pb.GetTagRequest{Tag: &pb.ObjectRef{Atespace: checkpoint.Atespace, Name: checkpoint.Tag.Name}}))
	if err != nil {
		return err
	}
	if tag != nil {
		if err := d.verifyCheckpoint(ctx, checkpoint); err != nil {
			return err
		}
		// Another collector may delete the Tag first: the template still
		// needs its own pass.
		return cmp.Or(d.retireTag(ctx, checkpoint.Atespace, checkpoint.Tag), kit.ErrPending)
	}
	referenced, err := d.catalogReferenced(ctx, cm.Namespace, checkpoint.Atespace, checkpoint.Template.UID, templateReference, cm.Name)
	if err != nil || referenced {
		return err
	}
	template, err := optional(d.template(ctx, checkpoint.Atespace, checkpoint.Template.Name))
	if err != nil || template == nil {
		return err
	}
	if err := d.verifyTemplate(ctx, checkpoint.Atespace, checkpoint.Template); err != nil {
		return err
	}
	return d.retireTemplate(ctx, checkpoint.Atespace, checkpoint.Template)
}

// releaseArtifacts gives up every catalog reference this workspace holds.
// Capture or import ownership can commit before its journal write is lost, so
// the catalogs themselves are searched too.
func (d *Lifecycle) releaseArtifacts(ctx context.Context, record *journalRecord) error {
	namespace, owner := record.Request.Key.Namespace, workspaceArtifactOwner(record.Request.Key)
	refs := map[string]*catalogReference{}
	for _, ref := range []*catalogReference{record.CheckpointCatalog, record.InheritedCatalog} {
		if ref == nil {
			continue
		}
		if _, _, err := d.readCatalogReference(ctx, namespace, ref); err != nil {
			return err
		}
		refs[ref.Name] = ref
	}
	items, err := d.listCatalogs(ctx, namespace)
	if err != nil {
		return err
	}
	for i := range items {
		artifact, err := decodeCatalog(&items[i])
		if err != nil {
			return err
		}
		if _, recorded := artifact.Owners[owner]; recorded {
			refs[items[i].Name] = artifactReference(&items[i], artifact)
		}
	}
	for name, ref := range refs {
		if err := d.releaseCatalog(ctx, namespace, ref, owner); err != nil {
			return err
		}
		if err := d.collectCatalog(ctx, types.NamespacedName{Namespace: namespace, Name: name}); err != nil {
			return err
		}
	}
	return nil
}
