package substrate

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"sync"
	"time"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// gvisorSandboxClass is the only native isolation this provider admits.
const gvisorSandboxClass = "gvisor"

// routerTargetHeader selects an Actor at the native ingress router.
const routerTargetHeader = "ate-target-actor"

// optional turns the backend's NotFound into a nil object.
func optional[T any](object *T, err error) (*T, error) {
	if status.Code(err) == codes.NotFound {
		return nil, nil
	}
	return object, err
}

// pages walks one bounded native listing.
func pages(visit func(*pb.ListOptions) (next string, err error)) error {
	seen := map[string]bool{}
	for token := ""; ; seen[token] = true {
		next, err := visit(&pb.ListOptions{PageSize: 1000, PageToken: token})
		if err != nil || next == "" {
			return err
		}
		if seen[next] || len(seen) >= 100 {
			return fmt.Errorf("native pagination repeated a token or exceeded its bound")
		}
		token = next
	}
}

func actorRef(record *journalRecord) *pb.ObjectRef {
	return &pb.ObjectRef{Atespace: record.Atespace, Name: record.Actor.Name}
}

// actor reads this record's exact Actor lifetime, nil when it is absent.
func (d *Lifecycle) actor(ctx context.Context, record *journalRecord) (*pb.Actor, error) {
	actor, err := optional(d.control.GetActor(ctx, &pb.GetActorRequest{Actor: actorRef(record)}))
	if err != nil || actor == nil {
		return nil, err
	}
	meta, template := actor.GetMetadata(), actor.GetActorTemplate()
	if meta.GetAtespace() != record.Atespace || meta.GetName() != record.Actor.Name || !record.Actor.admits(meta.GetUid()) || template.GetAtespace() != record.Atespace ||
		template.GetName() != record.Template.Name && template.GetName() != record.CreateTemplate.Name || len(actor.GetWorkerSelector().GetMatchLabels()) != 0 {
		return nil, sdk.ErrStaleIdentity
	}
	return actor, nil
}

func running(actor *pb.Actor) bool {
	return actor.GetStatus().GetState() == pb.ActorState_ACTOR_STATE_RUNNING
}

func (d *Lifecycle) template(ctx context.Context, atespace, name string) (*pb.ActorTemplate, error) {
	return d.control.GetActorTemplate(ctx, &pb.GetActorTemplateRequest{ActorTemplate: &pb.ObjectRef{Atespace: atespace, Name: name}})
}

// verifyTemplate re-reads the immutable template by name and pins its UID,
// digest and the data-only, golden-disabled snapshot invariants.
func (d *Lifecycle) verifyTemplate(ctx context.Context, atespace string, ref nativeReference) error {
	template, err := d.template(ctx, atespace, ref.Name)
	if err != nil {
		return err
	}
	hash, err := templateDigest(template)
	if err != nil {
		return err
	}
	if ref.UID == "" || template.GetMetadata().GetUid() != ref.UID || hash != ref.Digest || validateDataOnlyTemplate(template) != nil {
		return fmt.Errorf("native template identity or data-only golden-disabled snapshot policy changed")
	}
	return nil
}

// validateDataOnlyTemplate checks the snapshot invariants that make every
// suspension data-only and every fresh Actor a cold boot.
func validateDataOnlyTemplate(template *pb.ActorTemplate) error {
	config := template.GetSnapshotConfig()
	if config.GetPreferredFidelity() != pb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES || config.GetGoldenSnapshotConfig().GetMode() != pb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED || template.GetGoldenEgressPolicy() != nil {
		return fmt.Errorf("native template must use VOLUMES snapshots with golden snapshots disabled")
	}
	limits := template.GetResources().GetLimits()
	if limits.GetCpuMillicores() <= 0 || limits.GetMemoryBytes() <= 0 {
		return fmt.Errorf("native template must size the Actor with CPU and memory limits")
	}
	return nil
}

// retireTag deletes one exact Tag and waits for its absence.
func (d *Lifecycle) retireTag(ctx context.Context, atespace string, ref nativeReference) error {
	object := &pb.ObjectRef{Atespace: atespace, Name: ref.Name}
	tag, err := optional(d.control.GetTag(ctx, &pb.GetTagRequest{Tag: object}))
	if err != nil || tag == nil {
		return err
	}
	if tag.GetMetadata().GetUid() != ref.UID {
		return sdk.ErrStaleIdentity
	}
	if _, err := optional(d.control.DeleteTag(ctx, &pb.DeleteTagRequest{Tag: object, Options: &pb.DeleteOptions{Uid: ref.UID}})); err != nil {
		return err
	}
	return kit.ErrPending
}

// retireTemplate deletes one exact template and waits for its absence.
func (d *Lifecycle) retireTemplate(ctx context.Context, atespace string, ref nativeReference) error {
	template, err := optional(d.template(ctx, atespace, ref.Name))
	if err != nil || template == nil {
		return err
	}
	if template.GetMetadata().GetUid() != ref.UID {
		return sdk.ErrStaleIdentity
	}
	if _, err := optional(d.control.DeleteActorTemplate(ctx, &pb.DeleteActorTemplateRequest{ActorTemplate: &pb.ObjectRef{Atespace: atespace, Name: ref.Name}, Options: &pb.DeleteOptions{Uid: ref.UID}})); err != nil {
		return err
	}
	return kit.ErrPending
}

// anchorObject owns every Kubernetes object of a record and names the exact
// journal lifetime.
func anchorObject(cm *corev1.ConfigMap, record *journalRecord) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: record.Placement.Namespace, Name: record.Anchor.Name, Labels: labels(record)},
		Data:       map[string]string{"journalName": cm.Name, "journalNamespace": cm.Namespace, "journalUID": string(cm.UID)},
	}
}

func anchorOwner(record *journalRecord) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: record.Anchor.Name, UID: types.UID(record.Anchor.UID)}
}

// anchor reads the record's exact anchor, nil when it is absent. A recorded
// UID already proves its lifetime; an unrecorded one is admitted only when
// everything about it is what this provider wrote.
func (d *Lifecycle) anchor(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) (*corev1.ConfigMap, error) {
	anchor, expected := &corev1.ConfigMap{}, anchorObject(cm, record)
	if found, err := kit.Find(ctx, d.Client, client.ObjectKeyFromObject(expected), anchor); !found {
		return nil, err
	}
	if !record.Anchor.admits(string(anchor.UID)) || !maps.Equal(anchor.Labels, expected.Labels) || anchor.Data["journalUID"] != expected.Data["journalUID"] {
		return nil, sdk.ErrStaleIdentity
	}
	if record.Anchor.UID == "" && (!maps.Equal(anchor.Data, expected.Data) || len(anchor.BinaryData) != 0 || len(anchor.OwnerReferences) != 0) {
		return nil, sdk.ErrStaleIdentity
	}
	return anchor, nil
}

func (d *Lifecycle) ensureInfrastructure(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	if err := d.verifyPlacement(ctx, record); err != nil {
		return err
	}
	anchor, err := d.anchor(ctx, cm, record)
	if err != nil {
		return err
	}
	if anchor == nil {
		if record.Anchor.UID != "" {
			return sdk.ErrStaleIdentity
		}
		if err := d.markIssued(ctx, cm, record, &record.Anchor); err != nil {
			return err
		}
		anchor = anchorObject(cm, record)
		if err := d.Client.Create(ctx, anchor); err != nil {
			return err
		}
	}
	if record.Anchor.UID == "" {
		record.Anchor.UID = string(anchor.UID)
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	return d.ensureRuntimePool(ctx, cm, record)
}

// markIssued journals a creation intent once. Native names are never reused,
// so the create that follows is safe to repeat.
func (d *Lifecycle) markIssued(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord, ref *nativeReference) error {
	if ref.CreateIssued {
		return nil
	}
	ref.CreateIssued = true
	return d.Save(ctx, cm, record)
}

// verifyInfrastructure checks the anchor and private pool without writing.
func (d *Lifecycle) verifyInfrastructure(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	anchor, err := d.anchor(ctx, cm, record)
	if err != nil {
		return err
	}
	// Serving requires the whole journal reference; cleanup of a known UID
	// tolerates a changed name.
	if anchor == nil || record.Anchor.UID == "" || anchor.DeletionTimestamp != nil ||
		anchor.Data["journalName"] != cm.Name || anchor.Data["journalNamespace"] != cm.Namespace {
		return sdk.ErrStaleIdentity
	}
	pool, err := d.runtimePool(ctx, record)
	if err != nil {
		return err
	}
	if pool == nil || record.RuntimePool.UID == "" || pool.GetDeletionTimestamp() != nil || record.RuntimePoolDeleting {
		return sdk.ErrStaleIdentity
	}
	return nil
}

// workerLabels are the birth labels of the record's private workers: its own
// identity, or a claimed spare's labels, which were fixed before the claim.
func workerLabels(record *journalRecord) map[string]string {
	if record.SpareWorker != nil {
		return spareBirth(record.SpareWorker.Birth)
	}
	return map[string]string{workerAllocationLabel: record.Observation.Identity.AllocationID, workerInstanceLabel: record.Observation.Identity.InstanceID}
}

// verifySingleActorWorker checks the native worker is gVisor and sized so the
// template-sized Actor is the only one that fits.
func verifySingleActorWorker(record *journalRecord, worker *pb.Worker) error {
	return verifySingleActorWorkerShape(record, worker, false)
}

// verifySingleActorWorkerShape checks the gVisor class and single-Actor
// sizing. A worker process that is re-registering reports no sandbox classes
// until it lists its runtimes again; teardown may proceed through that window
// (allowRegistering) because the exact identity, capacity and exclusive
// assignment checks still apply, while startup always requires the class.
func verifySingleActorWorkerShape(record *journalRecord, worker *pb.Worker, allowRegistering bool) error {
	classes := worker.GetStatus().GetSandboxClasses()
	registering := allowRegistering && len(classes) == 0
	if !registering && (len(classes) != 1 || classes[0].GetSandboxClass() != gvisorSandboxClass) {
		return fmt.Errorf("native worker must run only the gVisor sandbox class")
	}
	limits, capacity := record.TemplateSpec.GetResources().GetLimits(), worker.GetStatus().GetCapacity()
	if limits.GetCpuMillicores() <= 0 || limits.GetMemoryBytes() <= 0 || capacity.GetCpuMillicores() != limits.GetCpuMillicores() || capacity.GetMemoryBytes() != limits.GetMemoryBytes() || capacity.GetActors() < 1 {
		return fmt.Errorf("native worker capacity must fit exactly one template-sized Actor")
	}
	return nil
}

// vacant reports an active, registered worker that has booked nothing.
func vacant(worker *pb.Worker) bool {
	state, allocated := worker.GetStatus(), worker.GetStatus().GetAllocated()
	return worker.GetMetadata().GetUid() != "" && state.GetState() == pb.WorkerState_WORKER_STATE_ACTIVE && state.GetRegisteredEpoch() > 0 &&
		allocated.GetActors() == 0 && allocated.GetCpuMillicores() == 0 && allocated.GetMemoryBytes() == 0
}

func (d *Lifecycle) assignments(ctx context.Context, worker string) (out []*pb.ActorAssignment, err error) {
	err = pages(func(options *pb.ListOptions) (string, error) {
		page, err := d.control.ListWorkerActorAssignments(ctx, &pb.ListWorkerActorAssignmentsRequest{Worker: &pb.ObjectRef{Name: worker}, Options: options})
		out = append(out, page.GetActorAssignments()...)
		return page.GetNextPageToken(), err
	})
	return out, err
}

// verifyWorkerExclusive fails closed when any Actor other than this record's
// exact lifetime is placed on the worker.
func (d *Lifecycle) verifyWorkerExclusive(ctx context.Context, record *journalRecord, worker string, requireAssigned bool) error {
	assignments, err := d.assignments(ctx, worker)
	if err != nil {
		return err
	}
	for _, assignment := range assignments {
		if record.Actor.UID == "" || assignment.GetActorUid() != record.Actor.UID || !proto.Equal(assignment.GetActor(), actorRef(record)) {
			return fmt.Errorf("native worker hosts another Actor; shared placement is refused")
		}
	}
	if requireAssigned && len(assignments) == 0 {
		return fmt.Errorf("native worker does not report the recorded Actor assignment")
	}
	return nil
}

func placementOf(worker *pb.Worker) placement {
	return placement{Name: worker.GetMetadata().GetName(), Namespace: worker.GetWorkerNamespace(), Pool: worker.GetWorkerPool(), Pod: worker.GetWorkerPod(), PodUID: worker.GetWorkerPodUid()}
}

func assignedPlacement(assignment *pb.WorkerAssignment) placement {
	return placement{Name: assignment.GetWorker().GetName(), Namespace: assignment.GetWorkerNamespace(), Pool: assignment.GetWorkerPool(), Pod: assignment.GetWorkerPod(), PodUID: assignment.GetWorkerPodUid()}
}

func newFence(record *journalRecord, at placement, uid string, epoch int64) *workerFence {
	identity := record.Observation.Identity
	return &workerFence{placement: at, UID: uid, AllocationID: identity.AllocationID, InstanceID: identity.InstanceID, Epoch: epoch}
}

// workerPod reads one worker's exact Pod lifetime, nil when it is absent, and
// checks its pool and birth labels. A worker not yet fenced may lack labels,
// but never carry foreign ones.
func (d *Lifecycle) workerPod(ctx context.Context, at placement, birth map[string]string, fenced bool) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if found, err := kit.Find(ctx, d.Client, at.key(), pod); !found || string(pod.UID) != at.PodUID {
		return nil, err
	}
	if pod.Labels[workerPoolLabel] != at.Pool {
		return nil, sdk.ErrStaleIdentity
	}
	for key, expected := range birth {
		if value := pod.Labels[key]; value != expected && (fenced || value != "") {
			return nil, fmt.Errorf("native worker has a foreign allocation label: %w", sdk.ErrStaleIdentity)
		}
	}
	return pod, nil
}

// bindWorker checks the fenced worker's Pod. It stays observable while it
// terminates gracefully (an upgrade roll, node drain, or Spot reclaim): core
// must keep reaching the instance to drain it and authorize a data-only
// suspension inside the eviction window, and closes admission on its own
// observation of the Pod. A new worker is never bound while terminating.
func (d *Lifecycle) bindWorker(ctx context.Context, record *journalRecord) error {
	if record.Worker == nil {
		return fmt.Errorf("native worker identity is missing before binding")
	}
	pod, err := d.workerPod(ctx, record.Worker.placement, workerLabels(record), true)
	if err == nil && pod == nil {
		return sdk.ErrStaleIdentity
	}
	return err
}

// worker identifies the exact worker an Actor is assigned to, also for
// retirement recovery. A running Actor must run under the worker process
// epoch registered for the fence.
func (d *Lifecycle) worker(ctx context.Context, record *journalRecord, actor *pb.Actor) (*workerFence, error) {
	assignment := actor.GetStatus().GetWorkerAssignment()
	at := assignedPlacement(assignment)
	if at.Name == "" || at.PodUID == "" {
		return nil, fmt.Errorf("native Actor has no exact worker assignment")
	}
	worker, err := d.control.GetWorker(ctx, &pb.GetWorkerRequest{Worker: assignment.GetWorker()})
	if err != nil {
		return nil, err
	}
	if worker.GetMetadata().GetUid() == "" || placementOf(worker) != at || at.Namespace != record.Placement.Namespace || at.Pool != record.RuntimePool.Name {
		return nil, fmt.Errorf("native runtime requires a worker in the admitted private WorkerPool")
	}
	if err := verifySingleActorWorker(record, worker); err != nil {
		return nil, err
	}
	epoch := worker.GetStatus().GetRegisteredEpoch()
	if running(actor) && (epoch <= 0 || assignment.GetWorkerEpoch() != epoch || assignment.GetSandboxRuntime().GetSandboxClass() != gvisorSandboxClass) {
		return nil, fmt.Errorf("native Actor does not run under the worker's registered gVisor process epoch: %w", sdk.ErrStaleIdentity)
	}
	pod, err := d.workerPod(ctx, at, workerLabels(record), record.Worker != nil)
	if err != nil {
		return nil, err
	}
	if pod == nil || pod.DeletionTimestamp != nil && (record.Worker == nil || record.Worker.PodUID != at.PodUID) {
		return nil, sdk.ErrStaleIdentity
	}
	return newFence(record, at, worker.GetMetadata().GetUid(), epoch), nil
}

// endpoint is the native router origin; the target header selects the Actor.
func (d *Lifecycle) endpoint() string {
	base, err := routerBaseURL(d.config.RouterEndpoint)
	if err != nil {
		return ""
	}
	return base.String()
}

func routerTarget(record *journalRecord) string {
	return record.Atespace + "/" + record.Actor.Name
}

// This read-only DTO mirrors the existing public sealed bootstrap challenge.
// Signing, sealing, credentials, and runtime admission stay in core.
type bootstrapChallenge struct {
	Schema    string `json:"schema"`
	Nonce     string `json:"nonce"`
	BootNonce string `json:"bootNonce"`
	PublicKey string `json:"publicKey"`
	Actor     struct {
		Atespace string `json:"atespace"`
		Name     string `json:"name"`
		UID      string `json:"uid"`
	} `json:"actor"`
}

type challengeGetter interface {
	Get(ctx context.Context, endpoint, target string) (bootstrapChallenge, error)
}

// routerChallengeGetter reads the public challenge through the native router
// over mTLS, presenting the provider's allowlisted client identity.
//
// One getter serves one reconcile pass, which reads the challenge twice (the
// startup evidence and the Ready observation) over one keep-alive connection.
// Its TLS configuration is loaded once, so every pass still reloads the router
// CA and client identity from disk. Every request carries its target header
// and every response is checked against the exact Actor, so reuse changes no
// fence.
type routerChallengeGetter struct {
	config Config

	mu     sync.Mutex
	client *http.Client
}

// routerChallengeIdleTimeout closes a pass's connection if its owner never
// releases it.
const routerChallengeIdleTimeout = 30 * time.Second

const maxChallengeBytes = 64 << 10

var errChallengeClosed = errors.New("native bootstrap listener closed")

func (g *routerChallengeGetter) httpClient() (*http.Client, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.client != nil {
		return g.client, nil
	}
	tlsConfig, err := routerTLSConfig(g.config)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{Proxy: nil, TLSClientConfig: tlsConfig, ForceAttemptHTTP2: true, MaxIdleConnsPerHost: 1, IdleConnTimeout: routerChallengeIdleTimeout}
	g.client = &http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return g.client, nil
}

func (g *routerChallengeGetter) closeIdle() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.client != nil {
		g.client.CloseIdleConnections()
	}
}

// Get implements challengeGetter.
func (g *routerChallengeGetter) Get(ctx context.Context, endpoint, target string) (challenge bootstrapChallenge, err error) {
	c, err := g.httpClient()
	if err != nil {
		return challenge, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/v2/credential-bootstrap", nil)
	if err != nil {
		return challenge, err
	}
	request.Header.Set(routerTargetHeader, target)
	response, err := c.Do(request)
	if err != nil {
		return challenge, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode == http.StatusNotFound {
		return challenge, errChallengeClosed
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxChallengeBytes+1))
	if response.StatusCode != http.StatusOK || err != nil || len(data) > maxChallengeBytes {
		return challenge, fmt.Errorf("native public bootstrap challenge is unavailable")
	}
	if err := decodeStrict(data, &challenge); err != nil {
		return bootstrapChallenge{}, fmt.Errorf("native challenge is invalid: %w", err)
	}
	return challenge, nil
}

// decodeStrict rejects unknown fields and trailing data.
func decodeStrict(data []byte, out any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("document has trailing data")
	}
	return nil
}

// valid reports a complete challenge from this record's exact process.
func (c bootstrapChallenge) valid(record *journalRecord, nonce string) bool {
	key, keyErr := base64.RawURLEncoding.DecodeString(c.PublicKey)
	boot, bootErr := base64.RawURLEncoding.DecodeString(c.BootNonce)
	return c.Schema == "orka.harness.v2/sealed-bootstrap/v1" && c.Nonce == nonce && c.Actor.Atespace == record.Atespace && c.Actor.Name == record.Actor.Name && c.Actor.UID == record.Actor.UID &&
		keyErr == nil && len(key) == 32 && bootErr == nil && len(boot) == 32
}

// challenge pins the supervisor process behind the router, then proves the
// Actor and its worker did not change around the read. Once recorded, a
// closed listener is expected: core already consumed the challenge.
func (d *Lifecycle) challenge(ctx context.Context, record *journalRecord, actor *pb.Actor) (string, error) {
	nonce, err := nativeBootstrapNonce(record.Request.Runtime.Template.Spec.Containers[0].Env)
	if err != nil {
		return "", err
	}
	endpoint := d.endpoint()
	if endpoint == "" {
		return "", fmt.Errorf("native router endpoint is not configured")
	}
	var getter challengeGetter = d.router
	if d.challengeClient != nil {
		getter = d.challengeClient
	}
	recorded := record.ChallengeSHA256
	challenge, err := getter.Get(ctx, endpoint, routerTarget(record))
	closed := recorded != "" && errors.Is(err, errChallengeClosed)
	if err != nil && !closed {
		return "", err
	}
	if !closed && !challenge.valid(record, nonce) || recorded != "" && record.ChallengeVersion != actor.GetMetadata().GetVersion() {
		return "", sdk.ErrStaleIdentity
	}
	current, err := d.actor(ctx, record)
	if err != nil {
		return "", err
	}
	if !running(current) || current.GetMetadata().GetVersion() != actor.GetMetadata().GetVersion() || !proto.Equal(current.GetStatus().GetWorkerAssignment(), actor.GetStatus().GetWorkerAssignment()) {
		return "", sdk.ErrStaleIdentity
	}
	worker, err := d.worker(ctx, record, current)
	if err != nil {
		return "", err
	}
	if record.Worker == nil || *worker != *record.Worker {
		return "", sdk.ErrStaleIdentity
	}
	if closed {
		return recorded, nil
	}
	data, err := json.Marshal(challenge)
	if err != nil {
		return "", err
	}
	hash := kit.Digest(data)
	if recorded != "" && recorded != hash {
		return "", fmt.Errorf("native supervisor process changed: %w", sdk.ErrStaleIdentity)
	}
	return hash, nil
}

// verifyAll runs independent read-only checks concurrently and returns the
// first failure in argument order, as the checks would report one by one.
func verifyAll(checks ...func() error) error {
	errs := make([]error, len(checks))
	var wg sync.WaitGroup
	for i, check := range checks {
		wg.Go(func() { errs[i] = check() })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func lost(record *journalRecord, reason string) error {
	return &kit.LostError{Identity: record.Observation.Identity, Reason: reason}
}

func (d *Lifecycle) observeReady(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) (sdk.AllocationObservation, error) {
	if record.Template.UID == "" || record.Worker == nil || record.ChallengeSHA256 == "" {
		return record.Withdrawn(), nil
	}
	// Exact loss is checked first: removed infrastructure can be part of the
	// same loss and must not hide it behind a readiness error.
	actor, err := d.actor(ctx, record)
	switch {
	case err != nil:
		return sdk.AllocationObservation{}, err
	case actor == nil:
		return sdk.AllocationObservation{}, lost(record, nativeActorDisappeared)
	case !running(actor):
		return sdk.AllocationObservation{}, lost(record, nativeActorStopped)
	case actor.GetActorTemplate().GetName() != record.Template.Name:
		return sdk.AllocationObservation{}, sdk.ErrStaleIdentity
	}
	// The remaining checks only read and are independent, so they run at once;
	// every one must pass, and the first failure in this order is reported.
	err = verifyAll(
		func() error { return d.verifyInheritedCheckpoint(ctx, record) },
		func() error { return d.verifyPlacement(ctx, record) },
		func() error { return d.verifyInfrastructure(ctx, cm, record) },
		func() error { return d.verifyTemplate(ctx, record.Atespace, record.Template) },
		func() error { return d.verifyEgressPolicy(ctx, record) },
		func() error {
			worker, err := d.worker(ctx, record, actor)
			if err != nil {
				return err
			}
			if *worker != *record.Worker {
				return sdk.ErrStaleIdentity
			}
			return d.verifyWorkerExclusive(ctx, record, worker.Name, true)
		},
	)
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	hash, err := d.challenge(ctx, record, actor)
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	observed := record.Observation
	observed.State = sdk.AllocationReady
	observed.Startup = &sdk.StartupEvidence{ContractVersion: sdk.LifecycleContractV1, Identity: observed.Identity, Endpoint: d.endpoint(), Process: &api.NativeProcessEvidence{
		Namespace: record.Atespace, Name: record.Actor.Name, UID: record.Actor.UID, Version: actor.GetMetadata().GetVersion(),
		Worker:          api.PodReference{Namespace: record.Worker.Namespace, Name: record.Worker.Pod, UID: types.UID(record.Worker.PodUID)},
		ChallengeSHA256: hash, RouterTarget: routerTarget(record),
	}}
	return observed, nil
}
