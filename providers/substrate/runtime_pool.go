package substrate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func poolObject() *unstructured.Unstructured {
	pool := &unstructured.Unstructured{}
	pool.SetAPIVersion(workerPoolAPIVersion())
	pool.SetKind("WorkerPool")
	return pool
}

func (d *Lifecycle) workerPools(ctx context.Context, options ...client.ListOption) ([]*unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetAPIVersion(workerPoolAPIVersion())
	list.SetKind("WorkerPoolList")
	if err := d.Client.List(ctx, list, options...); err != nil {
		return nil, err
	}
	out := make([]*unstructured.Unstructured, len(list.Items))
	for i := range list.Items {
		out[i] = &list.Items[i]
	}
	return out, nil
}

// sandboxClass is one entry of a WorkerPool's spec.sandboxClasses.
type sandboxClass struct {
	Name      string            `json:"name"`
	ConfigRef *sandboxConfigRef `json:"configRef,omitempty"`
}

type sandboxConfigRef struct {
	Name string `json:"name"`
}

// sandboxClassStatus is what Agent Substrate resolved for one class.
type sandboxClassStatus struct {
	sandboxClass
	PendingConfigRef *sandboxConfigRef  `json:"pendingConfigRef,omitempty"`
	Conditions       []metav1.Condition `json:"conditions,omitempty"`
}

// poolView is the part of a private pool every restore relies on.
type poolView struct {
	WorkerImage    string         `json:"workerImage"`
	Replicas       int64          `json:"replicas"`
	SandboxClasses []sandboxClass `json:"sandboxClasses"`
	Template       struct {
		Labels    map[string]string           `json:"labels"`
		Resources corev1.ResourceRequirements `json:"resources"`
	} `json:"template"`
}

// view decodes untyped object content into the fields this provider reads.
func view(content, out any) error {
	data, err := json.Marshal(content)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

// editSpec changes a pool specification, leaving every other byte of its
// canonical form unchanged.
func editSpec(spec json.RawMessage, edit func(map[string]any) error) (json.RawMessage, error) {
	var object map[string]any
	decoder := json.NewDecoder(bytes.NewReader(spec))
	decoder.UseNumber()
	if err := decoder.Decode(&object); err != nil {
		return nil, fmt.Errorf("private worker specification is invalid")
	}
	if err := edit(object); err != nil {
		return nil, err
	}
	return json.Marshal(object)
}

// prepareRuntimePool gives each request a separate single-replica gVisor pool
// whose workers are born with unique labels and sized so exactly one
// template-sized Actor fits. v1 workers report a large Actor count, so
// capacity, not count, keeps the worker private. With spares > 0 the request
// first selects an existing spare built by the same logic; the claim itself
// happens later, after the journal records it.
func (d *Lifecycle) prepareRuntimePool(ctx context.Context, record *journalRecord, source *unstructured.Unstructured, spares int, profileUID types.UID) error {
	if source.GetDeletionTimestamp() != nil {
		return sdk.ErrStaleIdentity
	}
	record.SourceSelector = maps.Clone(record.TemplateSpec.GetWorkerSelector().GetMatchLabels())
	if err := checkSourceSelector(record.SourceSelector, source); err != nil {
		return err
	}
	limits := record.TemplateSpec.GetResources().GetLimits()
	spec, err := buildPrivatePoolSpec(source, limits, workerLabels(record))
	if err != nil {
		return err
	}
	record.RuntimePoolSpec = spec
	if err := bindPrivatePool(record, record.Actor.Name+"-workers", source.GetLabels()); err != nil {
		return err
	}
	if spares > 0 {
		return d.selectSpare(ctx, record, string(profileUID))
	}
	return nil
}

// checkSourceSelector refuses an operator selector or pool that already uses
// a reserved confinement label.
func checkSourceSelector(selector map[string]string, source *unstructured.Unstructured) error {
	for _, key := range []string{workerAllocationLabel, workerInstanceLabel, spareProfileLabel} {
		_, selected := selector[key]
		_, labeled := source.GetLabels()[key]
		if selected || labeled {
			return fmt.Errorf("operator native selector or pool uses a reserved confinement label")
		}
	}
	return nil
}

// buildPrivatePoolSpec copies the operator pool's worker image, sandbox class
// with its pinned SandboxConfig, and scheduling into a single-replica pool
// sized for exactly one Actor, whose workers carry birth labels. Per-instance
// pools and spares are both built here, so a spare differs from the pool an
// allocation would create only in its birth label values.
func buildPrivatePoolSpec(source *unstructured.Unstructured, size *pb.Resources, birth map[string]string) (json.RawMessage, error) {
	spec, found, err := unstructured.NestedMap(source.Object, "spec")
	if err != nil || !found {
		return nil, fmt.Errorf("operator WorkerPool has no usable immutable specification")
	}
	if image, _, _ := unstructured.NestedString(spec, "workerImage"); image == "" {
		return nil, fmt.Errorf("operator WorkerPool has no worker image")
	}
	if _, legacy := spec["sandboxClass"]; legacy {
		return nil, fmt.Errorf("operator WorkerPool uses the removed v1alpha1 sandboxClass field")
	}
	classes, _, err := unstructured.NestedSlice(spec, "sandboxClasses")
	if err != nil || len(classes) > 1 {
		return nil, fmt.Errorf("operator WorkerPool must use exactly one sandbox class, gVisor")
	}
	class := map[string]any{"name": gvisorSandboxClass}
	if len(classes) == 1 {
		class, _ = classes[0].(map[string]any)
	}
	if class["name"] != gvisorSandboxClass {
		return nil, fmt.Errorf("operator WorkerPool must use gVisor")
	}
	config, err := pinnedSandboxConfig(source, class)
	if err != nil {
		return nil, err
	}
	if size.GetCpuMillicores() <= 0 || size.GetMemoryBytes() <= 0 {
		return nil, fmt.Errorf("native template has no Actor size for its private worker")
	}
	if _, set, _ := unstructured.NestedFieldNoCopy(spec, "template", "resources"); set {
		return nil, fmt.Errorf("operator WorkerPool template resources are provider-owned; the private worker is sized for exactly one Actor")
	}
	podLabels, _, err := unstructured.NestedStringMap(spec, "template", "labels")
	if err != nil {
		return nil, err
	}
	for key, value := range birth {
		if foreign := podLabels[key]; foreign != "" && foreign != value {
			return nil, fmt.Errorf("operator worker template uses a reserved confinement label")
		}
	}
	// The worker reports its Pod limits, less the gVisor reservation, as
	// capacity. Pin both so the template-sized Actor exactly fills it.
	quantities := map[string]any{
		"cpu":    resource.NewMilliQuantity(size.GetCpuMillicores(), resource.DecimalSI).String(),
		"memory": resource.NewQuantity(size.GetMemoryBytes()+gvisorReservedMemoryBytes, resource.BinarySI).String(),
	}
	spec["replicas"] = int64(1)
	spec["sandboxClasses"] = []any{map[string]any{"name": gvisorSandboxClass, "configRef": map[string]any{"name": config}}}
	if err := unstructured.SetNestedMap(spec, map[string]any{"limits": quantities, "requests": maps.Clone(quantities)}, "template", "resources"); err != nil {
		return nil, err
	}
	if err := setBirthLabels(spec, podLabels, birth); err != nil {
		return nil, err
	}
	return json.Marshal(spec)
}

func setBirthLabels(spec map[string]any, podLabels, birth map[string]string) error {
	merged := map[string]string{}
	maps.Copy(merged, podLabels)
	maps.Copy(merged, birth)
	return unstructured.SetNestedStringMap(spec, merged, "template", "labels")
}

// bindPrivatePool names the record's private pool, its exact metadata labels
// (the operator pool's own, ownership, and worker birth labels), and the
// derived template's worker selector, from record.RuntimePoolSpec.
func bindPrivatePool(record *journalRecord, name string, operatorLabels map[string]string) (err error) {
	record.RuntimePool = nativeReference{Name: name, Digest: kit.Digest(record.RuntimePoolSpec)}
	record.RuntimePoolLabels = map[string]string{}
	for _, set := range []map[string]string{operatorLabels, labels(record), workerLabels(record)} {
		maps.Copy(record.RuntimePoolLabels, set)
	}
	selector := maps.Clone(record.SourceSelector)
	maps.Copy(selector, workerLabels(record))
	record.TemplateSpec.WorkerSelector = &pb.Selector{MatchLabels: selector}
	record.Template.Digest, err = templateDigest(record.TemplateSpec)
	return err
}

// pinnedSandboxConfig names the SandboxConfig the operator pool actually runs.
// An omitted configRef follows the class default, which an upgrade may move,
// so the private pool pins the operator pool's resolved config by name. A
// config that is switching or unresolved fails closed: while the class's
// Resolved condition is not True for the current generation, Agent Substrate
// keeps the last resolved configRef, which may be a removed default or a
// deleting config.
func pinnedSandboxConfig(source *unstructured.Unstructured, class map[string]any) (string, error) {
	data, err := json.Marshal(class)
	if err != nil {
		return "", err
	}
	declared := sandboxClass{}
	if err := decodeStrict(data, &declared); err != nil || declared.ConfigRef != nil && (declared.ConfigRef.Name == "" || declared.ConfigRef.Name != strings.TrimSpace(declared.ConfigRef.Name)) {
		return "", fmt.Errorf("operator WorkerPool sandbox configRef must name exactly one SandboxConfig")
	}
	var status struct {
		SandboxClasses []sandboxClassStatus `json:"sandboxClasses"`
	}
	if err := view(source.Object["status"], &status); err != nil {
		return "", fmt.Errorf("operator WorkerPool sandbox class status is invalid")
	}
	at := slices.IndexFunc(status.SandboxClasses, func(entry sandboxClassStatus) bool { return entry.Name == gvisorSandboxClass })
	if at < 0 {
		return "", fmt.Errorf("operator WorkerPool has not resolved a SandboxConfig for gVisor")
	}
	entry := status.SandboxClasses[at]
	condition := apimeta.FindStatusCondition(entry.Conditions, "Resolved")
	switch {
	case entry.PendingConfigRef != nil:
		return "", fmt.Errorf("operator WorkerPool sandbox config is switching; retry after it resolves")
	case condition == nil || condition.Status != metav1.ConditionTrue || condition.ObservedGeneration != source.GetGeneration() || entry.ConfigRef == nil || entry.ConfigRef.Name == "":
		return "", fmt.Errorf("operator WorkerPool has not resolved a SandboxConfig for gVisor")
	case declared.ConfigRef != nil && *declared.ConfigRef != *entry.ConfigRef:
		return "", fmt.Errorf("operator WorkerPool sandbox config is switching; retry after it resolves")
	default:
		return entry.ConfigRef.Name, nil
	}
}

func poolSpecDigest(pool *unstructured.Unstructured) (string, bool) {
	spec, found := pool.Object["spec"]
	data, err := json.Marshal(spec)
	return kit.Digest(data), found && err == nil
}

func runtimePoolMatches(pool *unstructured.Unstructured, record *journalRecord) bool {
	hash, ok := poolSpecDigest(pool)
	return ok && hash == record.RuntimePool.Digest && maps.Equal(pool.GetLabels(), record.RuntimePoolLabels) &&
		apiequality.Semantic.DeepEqual(pool.GetOwnerReferences(), []metav1.OwnerReference{anchorOwner(record)})
}

// workerImageTransition is journal provenance for a data-only resume or
// restore that followed the operator pool to a new worker image.
type workerImageTransition struct {
	From string `json:"from"`
	To   string `json:"to"`
	// PreviousRuntimePoolDigest identifies the exact private pool
	// specification the retained data was written under.
	PreviousRuntimePoolDigest string      `json:"previousRuntimePoolDigest"`
	ObservedAt                metav1.Time `json:"observedAt"`
}

// maxWorkerImageTransitions bounds inherited provenance on a long lineage.
const maxWorkerImageTransitions = 16

var digestPinnedImage = regexp.MustCompile(`^[^@\s]+@sha256:[0-9a-f]{64}$`)

// compatibleRuntimePool ignores only instance labels, which rotate on every
// cold boot. Missing provenance fails closed.
func compatibleRuntimePool(previous, next json.RawMessage) bool {
	return sameRestoreDigest(previous, next, false)
}

func sameRestoreDigest(previous, next json.RawMessage, ignoreImage bool) bool {
	a, errA := runtimePoolRestoreDigest(previous, ignoreImage)
	b, errB := runtimePoolRestoreDigest(next, ignoreImage)
	return errA == nil && errB == nil && a == b
}

// dataResumeRuntimePool decides whether retained VOLUMES data may cold boot on
// the operator pool's current specification. Agent Substrate upgrades roll
// WorkerPools to a new worker image, and an API server must never be newer
// than its workers, so a data-only resume follows the operator pool's
// current image. Nothing else may change: replicas, sandbox class and pinned
// SandboxConfig, scheduling, resources, and operator labels stay exactly
// equal, and the new image must be pinned by digest. A memory restore is never
// admitted on this backend, so no process state crosses the image change. The
// returned transition is nil when the image is unchanged.
func dataResumeRuntimePool(previous, next json.RawMessage, now metav1.Time) (*workerImageTransition, error) {
	if compatibleRuntimePool(previous, next) {
		return nil, nil
	}
	if !sameRestoreDigest(previous, next, true) {
		return nil, fmt.Errorf("native resume changed immutable worker infrastructure")
	}
	var before, after poolView
	if json.Unmarshal(previous, &before) != nil || json.Unmarshal(next, &after) != nil {
		return nil, fmt.Errorf("private worker infrastructure provenance is invalid")
	}
	if !digestPinnedImage.MatchString(after.WorkerImage) {
		return nil, fmt.Errorf("native resume onto a new worker image requires the operator pool's current image pinned by digest")
	}
	return &workerImageTransition{From: before.WorkerImage, To: after.WorkerImage, PreviousRuntimePoolDigest: kit.Digest(previous), ObservedAt: now}, nil
}

// inheritWorkerImageProvenance carries a lineage's image transitions forward
// and appends a new one, bounded.
func inheritWorkerImageProvenance(previous []workerImageTransition, transition *workerImageTransition) ([]workerImageTransition, error) {
	out := append([]workerImageTransition(nil), previous...)
	if transition != nil {
		out = append(out, *transition)
	}
	if len(out) > maxWorkerImageTransitions {
		return nil, fmt.Errorf("native worker image provenance exceeded its bound")
	}
	return out, nil
}

// operatorPoolLabels returns the operator's own WorkerPool labels, without
// the provider's per-allocation ownership and confinement labels.
func operatorPoolLabels(record *journalRecord) map[string]string {
	owned, birth := labels(record), workerLabels(record)
	out := maps.Clone(record.RuntimePoolLabels)
	maps.DeleteFunc(out, func(key, _ string) bool { return owned[key] != "" || birth[key] != "" })
	return out
}

// runtimePoolRestoreDigest identifies the worker infrastructure retained data
// depends on, without birth labels and optionally without the image.
func runtimePoolRestoreDigest(spec json.RawMessage, ignoreImage bool) (string, error) {
	var pool poolView
	if err := json.Unmarshal(spec, &pool); err != nil {
		return "", fmt.Errorf("private worker infrastructure provenance is invalid: %w", err)
	}
	podLabels, limits := pool.Template.Labels, pool.Template.Resources.Limits
	if pool.WorkerImage == "" || pool.Replicas != 1 || len(pool.SandboxClasses) != 1 || pool.SandboxClasses[0].Name != gvisorSandboxClass ||
		limits.Cpu().IsZero() || limits.Memory().IsZero() || podLabels[workerAllocationLabel] == "" || podLabels[workerInstanceLabel] == "" {
		return "", fmt.Errorf("private worker infrastructure provenance is incomplete")
	}
	canonical, err := editSpec(spec, func(object map[string]any) error {
		if ignoreImage {
			delete(object, "workerImage")
		}
		delete(podLabels, workerAllocationLabel)
		delete(podLabels, workerInstanceLabel)
		return unstructured.SetNestedStringMap(object, podLabels, "template", "labels")
	})
	return kit.Digest(canonical), err
}

func newWorkerPool(namespace, name string, poolLabels map[string]string, spec json.RawMessage) (*unstructured.Unstructured, error) {
	var object map[string]any
	if err := json.Unmarshal(spec, &object); err != nil {
		return nil, err
	}
	pool := poolObject()
	pool.SetNamespace(namespace)
	pool.SetName(name)
	pool.SetLabels(poolLabels)
	pool.Object["spec"] = object
	return pool, nil
}

func poolKey(record *journalRecord) client.ObjectKey {
	return client.ObjectKey{Namespace: record.Placement.Namespace, Name: record.RuntimePool.Name}
}

// runtimePool reads the record's exact private pool, nil when it is absent.
func (d *Lifecycle) runtimePool(ctx context.Context, record *journalRecord) (*unstructured.Unstructured, error) {
	pool := poolObject()
	if found, err := kit.Find(ctx, d.Client, poolKey(record), pool); !found {
		return nil, err
	}
	if !record.RuntimePool.admits(string(pool.GetUID())) || !runtimePoolMatches(pool, record) {
		return nil, sdk.ErrStaleIdentity
	}
	return pool, nil
}

func (d *Lifecycle) ensureRuntimePool(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	spare := record.SpareWorker
	if record.RuntimePool.Name == "" || len(record.RuntimePoolSpec) == 0 || len(record.SourceSelector) == 0 || record.RuntimePoolDeleting || spare != nil && spare.Released {
		return sdk.ErrStaleIdentity
	}
	if spare != nil && record.RuntimePool.UID == "" {
		return d.claimSelectedSpare(ctx, cm, record)
	}
	pool, err := d.runtimePool(ctx, record)
	if err != nil {
		return err
	}
	if pool == nil {
		if record.RuntimePool.UID != "" {
			return sdk.ErrStaleIdentity
		}
		if err := d.markIssued(ctx, cm, record, &record.RuntimePool); err != nil {
			return err
		}
		if pool, err = newWorkerPool(record.Placement.Namespace, record.RuntimePool.Name, record.RuntimePoolLabels, record.RuntimePoolSpec); err != nil {
			return err
		}
		pool.SetOwnerReferences([]metav1.OwnerReference{anchorOwner(record)})
		if err := d.Client.Create(ctx, pool); err != nil {
			return err
		}
	}
	return d.bindRuntimePool(ctx, cm, record, pool)
}

func (d *Lifecycle) bindRuntimePool(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, pool *unstructured.Unstructured) error {
	if pool.GetUID() == "" || pool.GetDeletionTimestamp() != nil || !runtimePoolMatches(pool, record) {
		return sdk.ErrStaleIdentity
	}
	if record.RuntimePool.UID != "" {
		return nil
	}
	record.RuntimePool.UID = string(pool.GetUID())
	stamp(&record.Timing.WorkerPoolCreatedAt)
	return d.Save(ctx, cm, record)
}

// namespaceWorkers lists native Workers once and groups those in a namespace
// by WorkerPool.
func (d *Lifecycle) namespaceWorkers(ctx context.Context, namespace string) (map[string][]*pb.Worker, error) {
	out := map[string][]*pb.Worker{}
	return out, pages(func(options *pb.ListOptions) (string, error) {
		page, err := d.control.ListWorkers(ctx, &pb.ListWorkersRequest{Options: options})
		for _, worker := range page.GetWorkers() {
			if worker.GetWorkerNamespace() == namespace {
				out[worker.GetWorkerPool()] = append(out[worker.GetWorkerPool()], worker)
			}
		}
		return page.GetNextPageToken(), err
	})
}

// privatePoolWorker returns the private pool's only Worker, nil when it has
// none, and an error when it has more than one.
func (d *Lifecycle) privatePoolWorker(ctx context.Context, record *journalRecord) (*pb.Worker, error) {
	workers, err := d.namespaceWorkers(ctx, record.Placement.Namespace)
	selected := workers[record.RuntimePool.Name]
	if err != nil || len(selected) == 0 {
		return nil, err
	}
	if len(selected) != 1 {
		return nil, fmt.Errorf("private native pool has multiple workers")
	}
	return selected[0], nil
}

// prepareWorker pins the exact ready, empty, single-Actor worker and its
// process epoch before the one native Resume. Labels and size exist before
// this worker is eligible to execute.
func (d *Lifecycle) prepareWorker(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	// Registered before any read below, so an event on this pool while they
	// run wakes the workspace again.
	d.awaitWorker(record)
	if err := d.verifyInfrastructure(ctx, cm, record); err != nil {
		return err
	}
	worker, err := d.privatePoolWorker(ctx, record)
	if err != nil {
		return err
	}
	if worker == nil {
		return kit.ErrPending
	}
	state := worker.GetStatus()
	if state.GetState() == pb.WorkerState_WORKER_STATE_UNAVAILABLE || len(state.GetSandboxClasses()) == 0 || state.GetRegisteredEpoch() <= 0 {
		// Registration and readiness are still in progress.
		d.noteNativeLag(ctx, worker)
		return kit.ErrPending
	}
	if !vacant(worker) {
		return fmt.Errorf("private native worker must be active and empty")
	}
	if err := verifySingleActorWorker(record, worker); err != nil {
		return err
	}
	if spareWorkerLabelsPending(record, worker) {
		// The claimed WorkerPool already carries the labels; only their native
		// copy onto the Worker is outstanding.
		d.noteNativeLag(ctx, worker)
		return kit.ErrPending
	}
	for key, value := range record.TemplateSpec.GetWorkerSelector().GetMatchLabels() {
		if worker.GetLabels()[key] != value {
			return sdk.ErrStaleIdentity
		}
	}
	fence := newFence(record, placementOf(worker), worker.GetMetadata().GetUid(), state.GetRegisteredEpoch())
	if err := d.verifyWorkerExclusive(ctx, record, fence.Name, false); err != nil {
		return err
	}
	pod, err := d.workerPod(ctx, fence.placement, workerLabels(record), true)
	if err != nil {
		return err
	}
	if pod == nil || pod.DeletionTimestamp != nil || record.Worker != nil && *record.Worker != *fence {
		return sdk.ErrStaleIdentity
	}
	if record.Worker != nil {
		return nil
	}
	record.Worker = fence
	stamp(&record.Timing.WorkerActiveAt)
	return d.Save(ctx, cm, record)
}

// deleteRuntimePool deletes only the record's own pool and waits for its
// absence.
func (d *Lifecycle) deleteRuntimePool(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	spare, unbound := record.SpareWorker, record.RuntimePool.UID == ""
	switch {
	case unbound && spare == nil && !record.RuntimePool.CreateIssued, unbound && spare != nil && (spare.Released || !spare.ClaimIssued):
		return nil
	case unbound && spare != nil:
		// An unbound claim: only this record's own marker makes the spare its
		// pool. Otherwise nothing of this record's exists to delete.
		if bound, err := d.bindRetiringSpare(ctx, cm, record); err != nil || !bound {
			return err
		}
	}
	pool, err := d.runtimePool(ctx, record)
	if err != nil {
		return err
	}
	if pool == nil {
		if record.RuntimePool.UID == "" {
			return fmt.Errorf("private WorkerPool creation outcome is unresolved")
		}
		return nil
	}
	// A create response or UID save can be lost before cancellation switches
	// the journal out of ensure. Persist the exact lifetime before deletion.
	uid := pool.GetUID()
	if record.RuntimePool.UID == "" || !record.RuntimePoolDeleting {
		record.RuntimePool.UID, record.RuntimePoolDeleting = string(uid), true
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	if pool.GetDeletionTimestamp() == nil {
		if err := client.IgnoreNotFound(d.Client.Delete(ctx, pool, client.Preconditions{UID: &uid}, client.PropagationPolicy(metav1.DeletePropagationForeground))); err != nil {
			return err
		}
	}
	return kit.ErrPending
}
