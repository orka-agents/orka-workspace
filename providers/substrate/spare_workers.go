package substrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	profile "github.com/orka-agents/orka-workspace/providers/substrate/api/v1alpha1"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// Spare workers take private worker birth off the allocation critical path.
// A spare is a private single-replica WorkerPool built by buildPrivatePoolSpec,
// exactly as an allocation would build its own, but born with unique spare
// labels that no template selects. An allocation claims an ACTIVE, empty,
// exactly-sized spare with one optimistic-lock write and then treats it as its
// ordinary private pool; anything doubtful falls back to a fresh pool.
const (
	// spareWorkersAnnotation is the mutable per-profile spare count. It is
	// not part of the profile hash, which covers only apiVersion, kind, spec.
	spareWorkersAnnotation = "substrate.workspace.orka.ai/spare-workers"
	maxSpareWorkers        = 8
	// spareProfileLabel marks an unclaimed spare with its profile UID. The
	// claim removes it, so a claimed pool never re-enters the spare set.
	spareProfileLabel = "substrate.workspace.orka.ai/spare-profile-uid"
	// spareSourceAnnotation and spareShapeAnnotation record the operator pool
	// UID and the spec digest without birth labels the spare was built from.
	spareSourceAnnotation  = "substrate.workspace.orka.ai/spare-source-uid"
	spareShapeAnnotation   = "substrate.workspace.orka.ai/spare-shape"
	spareProfileAnnotation = "substrate.workspace.orka.ai/spare-profile"
	// spareClaimAnnotation names the exact journal lifetime and sequence that
	// claimed the pool: <namespace>/<name>/<uid>/<sequence>.
	spareClaimAnnotation = "substrate.workspace.orka.ai/spare-claim"
	spareNamePrefix      = "ate-spare-"
	// spareResyncPeriod bounds how long a claimed spare takes to be replaced.
	spareResyncPeriod = 10 * time.Second
	// spareOrphanPeriod bounds how often claimed pools are checked against
	// their journals.
	spareOrphanPeriod = time.Minute
)

// spareClaim is the journal's record of a selected spare WorkerPool. The
// journal is authoritative: a pool binds to this record only when it carries
// this record's own claim marker, and RuntimePool.UID is saved only then.
type spareClaim struct {
	Name string `json:"name"`
	UID  string `json:"uid"`
	// ProfileUID and Birth reproduce the spare's unclaimed labels.
	ProfileUID string `json:"profileUID"`
	Birth      string `json:"birth"`
	// ClaimIssued is saved before the claim write, like CreateIssued.
	ClaimIssued bool `json:"claimIssued,omitempty"`
	// Released disclaims a spare whose claim write never proved to have
	// applied, so a late-applied claim is an orphan, never this record's.
	Released bool `json:"released,omitempty"`
}

// valid checks a journaled claim against the pool it names. The pool binds
// only to an issued, unreleased claim.
func (c *spareClaim) valid(pool nativeReference) bool {
	if c == nil {
		return true
	}
	bound := pool.UID == c.UID && c.ClaimIssued && !c.Released
	return c.Name == pool.Name && !pool.CreateIssued && kit.Present(c.UID, c.ProfileUID, c.Birth) && (pool.UID == "" || bound)
}

// spareWorkerCount parses the annotation strictly: absent is 0, and anything
// other than one decimal digit from 0 to 8 is invalid (and treated as 0).
func spareWorkerCount(annotations map[string]string) (int, error) {
	raw, found := annotations[spareWorkersAnnotation]
	if !found {
		return 0, nil
	}
	if len(raw) != 1 || raw[0] < '0' || raw[0] > '0'+maxSpareWorkers {
		return 0, fmt.Errorf("annotation %s must be an integer from 0 to %d", spareWorkersAnnotation, maxSpareWorkers)
	}
	return int(raw[0] - '0'), nil
}

func spareBirth(name string) map[string]string {
	return map[string]string{workerAllocationLabel: name, workerInstanceLabel: name}
}

// spareLabels are an unclaimed spare's exact WorkerPool labels. Agent
// Substrate copies WorkerPool labels onto its Workers, and these share no key
// with any operator selector, so no template can place an Actor on a spare.
func spareLabels(profileUID, birth string) map[string]string {
	out := spareBirth(birth)
	out[spareProfileLabel] = profileUID
	return out
}

func claimMarker(cm *corev1.ConfigMap, record *journalRecord) string {
	return cm.Namespace + "/" + cm.Name + "/" + string(cm.UID) + "/" + strconv.FormatInt(record.Request.Sequence, 10)
}

// withBirthLabels replaces the worker birth label values in a private pool
// specification.
func withBirthLabels(spec json.RawMessage, birth map[string]string) (json.RawMessage, error) {
	return editSpec(spec, func(object map[string]any) error {
		podLabels, found, err := unstructured.NestedStringMap(object, "template", "labels")
		if err != nil || !found {
			return fmt.Errorf("private worker specification has no birth labels")
		}
		return setBirthLabels(object, podLabels, birth)
	})
}

// unclaimedSpare reports whether a pool is exactly an unclaimed spare of this
// profile and namespace: spare labels only, no owner, no claim marker.
func unclaimedSpare(pool *unstructured.Unstructured, profileUID string) bool {
	return pool.GetUID() != "" && pool.GetDeletionTimestamp() == nil && strings.HasPrefix(pool.GetName(), spareNamePrefix) &&
		len(pool.GetOwnerReferences()) == 0 && pool.GetAnnotations()[spareClaimAnnotation] == "" &&
		maps.Equal(pool.GetLabels(), spareLabels(profileUID, pool.GetName()))
}

// spareEligible checks the spare's only worker is ACTIVE, registered, gVisor,
// sized exactly for this record's Actor, labeled only as a spare, hosting no
// Actor, and running in its exact unterminated Pod. prepareWorker repeats the
// startup checks after the claim.
func (d *Lifecycle) spareEligible(ctx context.Context, record *journalRecord, pool *unstructured.Unstructured, workers []*pb.Worker, profileUID string) (bool, error) {
	if len(workers) != 1 || !vacant(workers[0]) || verifySingleActorWorker(record, workers[0]) != nil || !maps.Equal(workers[0].GetLabels(), spareLabels(profileUID, pool.GetName())) {
		return false, nil //nolint:nilerr // an unsuitable worker is an answer, not a failure
	}
	at := placementOf(workers[0])
	assignments, err := d.assignments(ctx, at.Name)
	if err != nil || len(assignments) != 0 {
		return false, err
	}
	pod, err := d.workerPod(ctx, at, spareBirth(pool.GetName()), true)
	if errors.Is(err, sdk.ErrStaleIdentity) {
		return false, nil
	}
	return pod != nil && pod.DeletionTimestamp == nil, err
}

// selectSpare rebinds a record whose fresh private pool was just prepared to
// an eligible spare. Nothing is written: the claim is journaled and issued by
// ensureRuntimePool. Any doubt keeps the fresh pool.
func (d *Lifecycle) selectSpare(ctx context.Context, record *journalRecord, profileUID string) error {
	pool, spec, err := d.findSpare(ctx, record, profileUID)
	if err != nil {
		ctrl.LoggerFrom(ctx).Info("Substrate spare workers unavailable; creating a fresh private worker", "reason", err.Error())
		return nil
	}
	if pool == nil {
		return nil
	}
	operator := operatorPoolLabels(record)
	record.SpareWorker = &spareClaim{Name: pool.GetName(), UID: string(pool.GetUID()), ProfileUID: profileUID, Birth: pool.GetName()}
	record.RuntimePoolSpec = spec
	return bindPrivatePool(record, pool.GetName(), operator)
}

func (d *Lifecycle) findSpare(ctx context.Context, record *journalRecord, profileUID string) (*unstructured.Unstructured, json.RawMessage, error) {
	pools, err := d.workerPools(ctx, client.InNamespace(record.Placement.Namespace), client.MatchingLabels{spareProfileLabel: profileUID})
	if err != nil {
		return nil, nil, err
	}
	shape, err := runtimePoolRestoreDigest(record.RuntimePoolSpec, false)
	if err != nil {
		return nil, nil, err
	}
	pools = slices.DeleteFunc(pools, func(pool *unstructured.Unstructured) bool {
		annotations := pool.GetAnnotations()
		return !unclaimedSpare(pool, profileUID) || annotations[spareSourceAnnotation] != string(record.Placement.UID) || annotations[spareShapeAnnotation] != shape
	})
	if len(pools) == 0 {
		return nil, nil, nil
	}
	// Concurrent allocations start from different spares, so they rarely race
	// for one; a lost race falls back to a fresh pool.
	rand.Shuffle(len(pools), func(i, j int) { pools[i], pools[j] = pools[j], pools[i] })
	workers, err := d.namespaceWorkers(ctx, record.Placement.Namespace)
	if err != nil {
		return nil, nil, err
	}
	for _, pool := range pools {
		expected, err := withBirthLabels(record.RuntimePoolSpec, spareBirth(pool.GetName()))
		if err != nil {
			return nil, nil, err
		}
		if actual, ok := poolSpecDigest(pool); !ok || actual != kit.Digest(expected) {
			continue
		}
		if eligible, err := d.spareEligible(ctx, record, pool, workers[pool.GetName()], profileUID); err != nil || eligible {
			return pool, expected, err
		}
	}
	return nil, nil, nil
}

// claimSelectedSpare claims the selected spare for this record, or falls back
// to a fresh pool. The journal records ClaimIssued before the claim and the
// pool UID only after this record's own marker is observed on the pool.
func (d *Lifecycle) claimSelectedSpare(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	outcome, err := d.claimSpare(ctx, cm, record)
	if err != nil {
		return err
	}
	switch outcome := outcome.(type) {
	case declined:
		return d.abandonSpare(ctx, cm, record, outcome.reason)
	case claimed:
		if outcome.pool.GetDeletionTimestamp() == nil && !runtimePoolMatches(outcome.pool, record) {
			return d.abandonSpare(ctx, cm, record, "the spare changed after the claim")
		}
		return d.bindRuntimePool(ctx, cm, record, outcome.pool)
	}
	return nil
}

// claimOutcome is whether a selected spare became this record's pool.
//
//sumtype:decl
type claimOutcome interface{ claimOutcome() }

type (
	// claimed carries the pool that holds this record's marker.
	claimed struct{ pool *unstructured.Unstructured }
	// declined explains why this record must not have the spare.
	declined struct{ reason string }
)

func (claimed) claimOutcome()  {}
func (declined) claimOutcome() {}

func doubt(reason string, cause error) declined {
	return declined{reason: reason + ": " + cause.Error()}
}

// claimSpare claims the selected spare unless anything about it is doubtful.
// Once a claim was issued, an unreadable pool is an error instead: the claim
// may have applied.
func (d *Lifecycle) claimSpare(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) (claimOutcome, error) {
	spare, marker, pool := record.SpareWorker, claimMarker(cm, record), poolObject()
	found, err := kit.Find(ctx, d.Client, poolKey(record), pool)
	claim := pool.GetAnnotations()[spareClaimAnnotation]
	switch {
	case err != nil && spare.ClaimIssued:
		return nil, err
	case err != nil:
		return doubt("the spare could not be read", err), nil
	case !found:
		return declined{"the spare disappeared"}, nil
	case string(pool.GetUID()) != spare.UID || pool.GetDeletionTimestamp() != nil:
		return declined{"the spare was replaced or is deleting"}, nil
	case claim == marker:
		return claimed{pool}, nil
	case claim != "":
		return declined{"another allocation claimed the spare"}, nil
	}
	if actual, ok := poolSpecDigest(pool); !ok || actual != record.RuntimePool.Digest || !unclaimedSpare(pool, spare.ProfileUID) || pool.GetAnnotations()[spareSourceAnnotation] != string(record.Placement.UID) {
		return declined{"the spare changed"}, nil
	}
	workers, err := d.namespaceWorkers(ctx, record.Placement.Namespace)
	if err != nil {
		return doubt("its worker could not be listed", err), nil
	}
	eligible, err := d.spareEligible(ctx, record, pool, workers[pool.GetName()], spare.ProfileUID)
	if err != nil {
		return doubt("its worker could not be verified", err), nil
	}
	if !eligible {
		return declined{"its worker is not active and empty"}, nil
	}
	if !spare.ClaimIssued {
		spare.ClaimIssued = true
		if err := d.Save(ctx, cm, record); err != nil {
			return nil, err
		}
	}
	return d.issueClaim(ctx, record, pool, marker)
}

// issueClaim writes the claim. The read resourceVersion is the precondition:
// two claims, or a claim and the replenisher's delete, can never both apply.
func (d *Lifecycle) issueClaim(ctx context.Context, record *journalRecord, pool *unstructured.Unstructured, marker string) (claimOutcome, error) {
	pool.SetLabels(maps.Clone(record.RuntimePoolLabels))
	pool.SetOwnerReferences([]metav1.OwnerReference{anchorOwner(record)})
	annotations := maps.Clone(pool.GetAnnotations())
	annotations[spareClaimAnnotation] = marker
	pool.SetAnnotations(annotations)
	if d.Client.Update(ctx, pool) == nil {
		return claimed{pool}, nil
	}
	current := poolObject()
	found, err := kit.Find(ctx, d.Client, poolKey(record), current)
	switch {
	case err != nil:
		return nil, err
	case !found:
		return declined{"the spare disappeared"}, nil
	case string(current.GetUID()) != record.SpareWorker.UID || current.GetAnnotations()[spareClaimAnnotation] != marker:
		return declined{"the claim did not apply"}, nil
	default:
		return claimed{current}, nil
	}
}

// abandonSpare rebinds the record to the fresh pool it would have created
// without spares and continues on that path. It is only possible before the
// pool, template, or Actor exists. A claim write that still applies later
// leaves an orphan the replenisher collects; this record never adopts it.
func (d *Lifecycle) abandonSpare(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, reason string) error {
	if record.RuntimePool.UID != "" || record.RuntimePool.CreateIssued || record.Template.CreateIssued || record.Actor.CreateIssued {
		return fmt.Errorf("a spare claim cannot be abandoned after native creation")
	}
	operator := operatorPoolLabels(record)
	record.SpareWorker = nil
	spec, err := withBirthLabels(record.RuntimePoolSpec, workerLabels(record))
	if err != nil {
		return err
	}
	record.RuntimePoolSpec = spec
	if err := bindPrivatePool(record, record.Actor.Name+"-workers", operator); err != nil {
		return err
	}
	ctrl.LoggerFrom(ctx).Info("Substrate spare worker not claimed; creating a fresh private worker", "workspaceNamespace", record.Request.Key.Namespace, "workspaceName", record.Request.Key.Name, "sequence", record.Request.Sequence, "reason", reason)
	if err := d.Save(ctx, cm, record); err != nil {
		return err
	}
	return d.ensureRuntimePool(ctx, cm, record)
}

// bindRetiringSpare resolves an issued but unbound claim during retirement.
// Only this record's own marker binds the pool for deletion; otherwise the
// record releases the spare and there is nothing of its own to delete.
func (d *Lifecycle) bindRetiringSpare(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) (bool, error) {
	pool := poolObject()
	found, err := kit.Find(ctx, d.Client, poolKey(record), pool)
	if err != nil {
		return false, err
	}
	if !found || string(pool.GetUID()) != record.SpareWorker.UID || pool.GetAnnotations()[spareClaimAnnotation] != claimMarker(cm, record) {
		record.SpareWorker.Released = true
		return false, d.Save(ctx, cm, record)
	}
	if !runtimePoolMatches(pool, record) {
		return false, sdk.ErrStaleIdentity
	}
	record.RuntimePool.UID = string(pool.GetUID())
	return true, d.Save(ctx, cm, record)
}

// spareWorkerLabelsPending reports a claimed spare's Worker that still has
// its unclaimed labels: Agent Substrate copies WorkerPool labels onto the
// Worker asynchronously after the claim.
func spareWorkerLabelsPending(record *journalRecord, worker *pb.Worker) bool {
	spare := record.SpareWorker
	return spare != nil && maps.Equal(worker.GetLabels(), spareLabels(spare.ProfileUID, spare.Birth))
}

// SpareWorkerReplenisher keeps each profile's unclaimed spares at its
// annotation's count, deletes stale spares, and collects orphaned claims.
// Unclaimed spares host nothing, so deleting them is safe; claimed pools are
// deleted only when their journal disowns them and no Actor is assigned.
type SpareWorkerReplenisher struct {
	client.Client
	Control pb.ControlClient
	Config  Config

	mu         sync.Mutex // serializes sweeps
	lastOrphan time.Time
	invalid    map[types.UID]string
}

// SetupWithManager runs the replenisher on the elected leader.
func (r *SpareWorkerReplenisher) SetupWithManager(mgr ctrl.Manager) error {
	return mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		ticker := time.NewTicker(spareResyncPeriod)
		defer ticker.Stop()
		for {
			if err := r.Sweep(ctx); err != nil && ctx.Err() == nil {
				ctrl.LoggerFrom(ctx).Error(err, "Substrate spare worker sweep failed")
			}
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
		}
	}))
}

// spareSweep is one pass's driver. It lists native Workers at most once per
// namespace.
type spareSweep struct {
	*Lifecycle
	workers map[string]map[string][]*pb.Worker
}

// Sweep runs one replenishment and garbage-collection pass.
func (r *SpareWorkerReplenisher) Sweep(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := &spareSweep{Lifecycle: New(r.Client, r.Control, r.Config), workers: map[string]map[string][]*pb.Worker{}}
	profiles := &profile.SubstrateWorkspaceProfileList{}
	if err := r.List(ctx, profiles); err != nil {
		return err
	}
	pools, err := s.workerPools(ctx, client.HasLabels{spareProfileLabel})
	if err != nil {
		return err
	}
	spares := map[string][]*unstructured.Unstructured{}
	for _, pool := range pools {
		if uid := pool.GetLabels()[spareProfileLabel]; unclaimedSpare(pool, uid) {
			spares[uid] = append(spares[uid], pool)
		}
	}
	var errs []error
	for i := range profiles.Items {
		item := &profiles.Items[i]
		errs = append(errs, s.replenish(ctx, item, r.wanted(ctx, item), spares[string(item.UID)]))
		delete(spares, string(item.UID))
	}
	// Spares of a deleted profile.
	for _, orphans := range spares {
		errs = append(errs, s.deleteIdle(ctx, orphans...))
	}
	if time.Since(r.lastOrphan) >= spareOrphanPeriod {
		r.lastOrphan = time.Now()
		errs = append(errs, s.collectOrphanClaims(ctx))
	}
	return errors.Join(errs...)
}

// wanted is the profile's valid annotation count; an invalid value is logged
// once per value and treated as 0.
func (r *SpareWorkerReplenisher) wanted(ctx context.Context, item *profile.SubstrateWorkspaceProfile) int {
	want, err := spareWorkerCount(item.Annotations)
	if err != nil {
		raw := item.Annotations[spareWorkersAnnotation]
		if previous, seen := r.invalid[item.UID]; !seen || previous != raw {
			if r.invalid == nil {
				r.invalid = map[types.UID]string{}
			}
			r.invalid[item.UID] = raw
			ctrl.LoggerFrom(ctx).Error(err, "Substrate spare workers disabled for profile with an invalid annotation", "profileNamespace", item.Namespace, "profileName", item.Name)
		}
		return 0
	}
	delete(r.invalid, item.UID)
	if item.DeletionTimestamp != nil || item.Validate() != nil {
		return 0
	}
	return want
}

// spareShape is the private pool an allocation of one profile would create.
type spareShape struct {
	source *unstructured.Unstructured
	size   *pb.Resources
	digest string
}

// current reports a spare built from exactly this shape. Its live spec is
// compared too, catching drift the creation-time annotation would miss.
func (s *spareShape) current(pool *unstructured.Unstructured) bool {
	annotations := pool.GetAnnotations()
	if s == nil || pool.GetNamespace() != s.source.GetNamespace() || annotations[spareSourceAnnotation] != string(s.source.GetUID()) || annotations[spareShapeAnnotation] != s.digest {
		return false
	}
	expected, err := buildPrivatePoolSpec(s.source, s.size, spareBirth(pool.GetName()))
	actual, ok := poolSpecDigest(pool)
	return err == nil && ok && actual == kit.Digest(expected)
}

func (s *spareSweep) replenish(ctx context.Context, item *profile.SubstrateWorkspaceProfile, want int, spares []*unstructured.Unstructured) error {
	log := ctrl.LoggerFrom(ctx).WithValues("profileNamespace", item.Namespace, "profileName", item.Name)
	var shape *spareShape
	if want > 0 {
		var err error
		if shape, err = s.profileSpareShape(ctx, item); err != nil {
			// The current shape is unknown, for example while the operator
			// pool's SandboxConfig resolves: create nothing and keep the
			// existing spares, which allocations verify themselves.
			log.Info("Substrate spare workers paused for profile", "reason", err.Error())
			return nil
		}
	}
	// Current spares sort first; everything past the wanted count is surplus.
	slices.SortFunc(spares, func(a, b *unstructured.Unstructured) int { return strings.Compare(a.GetName(), b.GetName()) })
	var keep, surplus []*unstructured.Unstructured
	for _, pool := range spares {
		if len(keep) < want && shape.current(pool) {
			keep = append(keep, pool)
		} else {
			surplus = append(surplus, pool)
		}
	}
	err := s.deleteIdle(ctx, surplus...)
	created := 0
	for range want - len(keep) {
		if createErr := s.createSpare(ctx, item, shape); createErr != nil {
			err = errors.Join(err, createErr)
			break
		}
		created++
	}
	if created > 0 {
		log.Info("Substrate spare workers created", "created", created, "wanted", want)
	}
	return err
}

// profileSpareShape derives the shape exactly as allocation does: the operator
// pool selected by the infrastructure template, and an Actor sized by the
// template's limits, since Orka core sends native requests without container
// resources.
func (d *Lifecycle) profileSpareShape(ctx context.Context, item *profile.SubstrateWorkspaceProfile) (*spareShape, error) {
	ref, err := item.Spec.TemplateRef.Resolve(item.Namespace)
	if err != nil {
		return nil, err
	}
	base, err := d.template(ctx, ref.Namespace, ref.Name)
	if err != nil {
		return nil, err
	}
	source, err := d.operatorPool(ctx, base)
	if err != nil {
		return nil, err
	}
	if err := checkSourceSelector(base.GetWorkerSelector().GetMatchLabels(), source); err != nil {
		return nil, err
	}
	resources, err := compileResources(base.GetResources(), corev1.ResourceRequirements{})
	if err != nil {
		return nil, err
	}
	shape := &spareShape{source: source, size: resources.GetLimits()}
	spec, err := buildPrivatePoolSpec(source, shape.size, spareBirth(spareNamePrefix+"shape"))
	if err != nil {
		return nil, err
	}
	shape.digest, err = runtimePoolRestoreDigest(spec, false)
	return shape, err
}

func (d *Lifecycle) createSpare(ctx context.Context, item *profile.SubstrateWorkspaceProfile, shape *spareShape) error {
	name := spareNamePrefix + kit.RandomID()
	spec, err := buildPrivatePoolSpec(shape.source, shape.size, spareBirth(name))
	if err != nil {
		return err
	}
	pool, err := newWorkerPool(shape.source.GetNamespace(), name, spareLabels(string(item.UID), name), spec)
	if err != nil {
		return err
	}
	pool.SetAnnotations(map[string]string{spareSourceAnnotation: string(shape.source.GetUID()), spareShapeAnnotation: shape.digest, spareProfileAnnotation: item.Namespace + "/" + item.Name})
	return d.Client.Create(ctx, pool)
}

// deleteIdle deletes pools after proving no native Actor is assigned to any of
// their workers. The UID and resourceVersion preconditions make a concurrent
// claim win: a claimed spare is never deleted here.
func (s *spareSweep) deleteIdle(ctx context.Context, pools ...*unstructured.Unstructured) error {
	var errs []error
	for _, pool := range pools {
		if err := s.verifyIdle(ctx, pool); err != nil {
			errs = append(errs, err)
			continue
		}
		uid, version := pool.GetUID(), pool.GetResourceVersion()
		err := s.Client.Delete(ctx, pool, client.Preconditions{UID: &uid, ResourceVersion: &version}, client.PropagationPolicy(metav1.DeletePropagationForeground))
		if !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (s *spareSweep) verifyIdle(ctx context.Context, pool *unstructured.Unstructured) error {
	workers, found := s.workers[pool.GetNamespace()]
	if !found {
		var err error
		if workers, err = s.namespaceWorkers(ctx, pool.GetNamespace()); err != nil {
			return err
		}
		s.workers[pool.GetNamespace()] = workers
	}
	for _, worker := range workers[pool.GetName()] {
		assignments, err := s.assignments(ctx, worker.GetMetadata().GetName())
		if err != nil {
			return err
		}
		if len(assignments) != 0 {
			return fmt.Errorf("an unclaimed or orphaned private WorkerPool hosts a native Actor; it is left in place")
		}
	}
	return nil
}

// collectOrphanClaims deletes claimed pools whose journal positively disowns
// them: the exact journal's record for the claim's sequence does not hold the
// claim, or released it. A missing or replaced journal is not proof; such a
// pool stays for its anchor ownerReference to collect.
func (s *spareSweep) collectOrphanClaims(ctx context.Context) error {
	pools, err := s.workerPools(ctx, client.HasLabels{ownershipLabel, workerAllocationLabel})
	if err != nil {
		return err
	}
	var errs []error
	for _, pool := range pools {
		if pool.GetDeletionTimestamp() != nil {
			continue
		}
		disowned, err := s.claimDisowned(ctx, pool)
		if disowned {
			ctrl.LoggerFrom(ctx).Info("Substrate orphaned spare claim collected", "workspaceNamespace", strings.SplitN(pool.GetAnnotations()[spareClaimAnnotation], "/", 2)[0])
			err = s.deleteIdle(ctx, pool)
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (d *Lifecycle) claimDisowned(ctx context.Context, pool *unstructured.Unstructured) (bool, error) {
	parts := strings.Split(pool.GetAnnotations()[spareClaimAnnotation], "/")
	if len(parts) != 4 {
		return false, nil
	}
	sequence, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || sequence < 1 {
		return false, nil //nolint:nilerr // A malformed marker is not proof of anything.
	}
	journal, record, err := d.claimRecord(ctx, types.NamespacedName{Namespace: parts[0], Name: parts[1]})
	if err != nil || record == nil || string(journal.UID) != parts[2] || record.Request.Sequence < sequence {
		return false, err
	}
	if record.Request.Sequence > sequence {
		if _, record, err = d.claimRecord(ctx, types.NamespacedName{Namespace: parts[0], Name: d.HistoryName(parts[1], sequence)}); err != nil || record == nil {
			return false, err
		}
	}
	spare := record.SpareWorker
	held := spare != nil && !spare.Released && spare.Name == pool.GetName() && spare.UID == string(pool.GetUID()) && record.Placement.Namespace == pool.GetNamespace()
	return !held, nil
}

// claimRecord reads only what claim ownership needs, nil when it proves
// nothing. It never validates or adopts the journal.
func (d *Lifecycle) claimRecord(ctx context.Context, key types.NamespacedName) (*corev1.ConfigMap, *journalRecord, error) {
	cm := &corev1.ConfigMap{}
	if found, err := kit.Find(ctx, d.Client, key, cm); !found {
		return nil, nil, err
	}
	record, _, err := d.Decode(cm, func(*journalRecord) error { return nil })
	if err != nil {
		return nil, nil, nil //nolint:nilerr // An unreadable journal is not proof of anything.
	}
	return cm, record, nil
}
