package sandbox

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	sandboxcontrollers "sigs.k8s.io/agent-sandbox/controllers"
	extv1beta1 "sigs.k8s.io/agent-sandbox/extensions/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// EnsureAllocation implements sdk.Lifecycle.
func (d *Lifecycle) EnsureAllocation(ctx context.Context, request sdk.WorkloadRequest) (sdk.AllocationObservation, error) {
	if err := validateRequest(request); err != nil {
		return sdk.AllocationObservation{}, err
	}
	return d.Ensure(ctx, request, kit.Allocation[*journalRecord]{
		Admit: func(record *journalRecord) error { return d.admit(ctx, request, record) },
		First: func() (*journalRecord, error) {
			record := newRecord(request)
			if err := d.resolveProfile(ctx, record); err != nil {
				return nil, err
			}
			if slices.Contains(request.Runtime.RequiredFeatures, api.WorkspaceFeatureSuspend) && record.Volume == nil {
				return nil, fmt.Errorf("suspend feature requires a data-only SandboxWorkspaceProfile")
			}
			return record, nil
		},
		Next: func(cm *corev1.ConfigMap, previous *journalRecord) (*journalRecord, error) {
			return d.succeed(ctx, cm, previous, request)
		},
		Converge: func(cm *corev1.ConfigMap, record *journalRecord) error { return d.converge(ctx, cm, record) },
	})
}

func (d *Lifecycle) admit(ctx context.Context, request sdk.WorkloadRequest, record *journalRecord) error {
	workspace, err := kit.Admitted(ctx, d.Client, ControllerName, request)
	if err != nil {
		return err
	}
	if err := validateDeletionPolicy(workspace.Spec.Lifecycle.DeletionPolicy); err != nil {
		return err
	}
	if err := kit.VerifyRuntimeServiceAccount(ctx, d.Client, request); err != nil {
		return err
	}
	if err := kit.VerifyNetworkPolicies(ctx, d.Client, request.Runtime, kit.RuntimeNamespace(request), request.Runtime.Template.Labels); err != nil {
		return err
	}
	if record == nil || record.Volume == nil {
		return nil
	}
	return d.verifySuspendable(ctx, record)
}

// succeed cold-resumes a proven retired predecessor on the same Sandbox, or
// starts over when nothing was ever materialized.
func (d *Lifecycle) succeed(ctx context.Context, cm *corev1.ConfigMap, previous *journalRecord, request sdk.WorkloadRequest) (*journalRecord, error) {
	if previous.Volume != nil && (previous.Operation != kit.OperationSuspend || previous.Storage == nil) {
		return nil, fmt.Errorf("persistent Sandbox replacement requires exact retained data from suspension")
	}
	if request.Runtime.Template.Namespace != previous.Request.Runtime.Template.Namespace {
		return nil, sdk.ErrRequestConflict
	}
	if previous.Sandbox.UID == "" && previous.Volume == nil {
		fresh := newRecord(request)
		fresh.ResumePrepared = true
		return fresh, d.removeUnmaterialized(ctx, previous)
	}
	identity := previous.Observation.Identity.AllocationID
	next := *previous
	next.Record = kit.NewRecord(journalVersion, request, identity, identity+"-"+strconv.FormatInt(request.Sequence, 10))
	next.PreviousPod, next.Pod, next.ResumePrepared = previous.Pod, nil, false
	if next.Volume != nil {
		if err := validateDurableRuntime(&next); err != nil {
			return nil, err
		}
	}
	if err := d.verifySuspendedReservation(ctx, cm, previous); err != nil {
		return nil, err
	}
	sb, err := d.sandbox(ctx, previous)
	if err != nil {
		return nil, err
	}
	if _, err := d.verifyStorage(ctx, previous, sb); err != nil {
		return nil, err
	}
	return &next, d.confirmSuspended(ctx, previous, sb)
}

func (d *Lifecycle) converge(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	if err := d.exactPodLost(ctx, record); err != nil {
		return err
	}
	if record.Request.Sequence > 1 && record.Sandbox.UID != "" {
		if err := d.resume(ctx, cm, record); err != nil {
			return err
		}
	}
	if err := d.ensureNative(ctx, cm, record); err != nil {
		return err
	}
	sb, err := d.sandbox(ctx, record)
	if apierrors.IsNotFound(err) && record.Sandbox.UID == "" {
		return kit.ErrPending
	}
	if err != nil {
		return err
	}
	if err := attestBlueprint(record, sb); err != nil {
		return err
	}
	if record.Sandbox.UID == "" {
		record.Sandbox = objectReference{Name: sb.Name, UID: sb.UID}
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	pod, err := d.pod(ctx, record, sb)
	if apierrors.IsNotFound(err) {
		return kit.ErrPending
	}
	if err != nil {
		return err
	}
	storage, err := d.attestPod(ctx, record, sb, pod)
	if err != nil {
		return err
	}
	if record.Pod == nil {
		record.Pod, record.Storage = podReference(pod), storage
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	if err := d.observeReady(ctx, record); err != nil {
		return err
	}
	if err := d.Save(ctx, cm, record); err != nil || record.Observation.State != sdk.AllocationReady {
		return err
	}
	return d.releaseSuspended(ctx, cm, record)
}

func podReference(pod *corev1.Pod) *sdk.PodReference {
	return &sdk.PodReference{Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID}
}

// observeReady refreshes the record's observation from native state. Loss of
// the exact Pod wins over every readiness check: agent-sandbox replaces a lost
// Pod, and the replacement would otherwise read as a stale identity forever.
func (d *Lifecycle) observeReady(ctx context.Context, record *journalRecord) error {
	if err := d.exactPodLost(ctx, record); err != nil {
		return err
	}
	if err := d.validateWorkspaceLifecycle(ctx, record, record.Volume != nil); err != nil {
		return err
	}
	observed := record.Observation
	record.Observation = record.Withdrawn()
	sb, err := d.sandbox(ctx, record)
	if err != nil || sb.DeletionTimestamp != nil || sb.Spec.OperatingMode == sandboxv1beta1.SandboxOperatingModeSuspended {
		return client.IgnoreNotFound(err)
	}
	pod, err := d.pod(ctx, record, sb)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	if _, err := d.attestPod(ctx, record, sb, pod); err != nil {
		return err
	}
	if err := kit.VerifyNetworkPolicies(ctx, d.Client, record.Request.Runtime, pod.Namespace, pod.Labels); err != nil {
		return err
	}
	if record.Pod == nil || pod.DeletionTimestamp != nil || net.ParseIP(pod.Status.PodIP) == nil || terminated(pod) {
		return nil
	}
	observed.State = sdk.AllocationReady
	observed.Startup = &sdk.StartupEvidence{
		ContractVersion: sdk.LifecycleContractV1, Identity: observed.Identity, Pod: record.Pod,
		Endpoint: "http://" + net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(record.Request.Runtime.BootstrapPort))),
	}
	if storage := record.Storage; storage != nil {
		observed.Startup.PersistentVolumes = []api.PersistentVolumeEvidence{{
			VolumeName: durableVolumeName,
			Claim:      api.PodReference{Namespace: record.Namespace, Name: storage.ClaimName, UID: storage.ClaimUID},
			Volume:     api.ObjectIdentityReference{Name: storage.VolumeName, UID: storage.VolumeUID},
		}}
	}
	record.Observation = observed
	return nil
}

func terminated(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded
}

// Observe implements sdk.Lifecycle.
func (d *Lifecycle) Observe(ctx context.Context, key sdk.AllocationKey) (sdk.AllocationObservation, error) {
	cm, record, err := d.Read(ctx, key)
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	switch {
	case record.Observation.State == sdk.AllocationDeleted:
		err = validateRuntimeVolumes(record.Request.Runtime)
	case record.Live():
		err = d.observeReady(ctx, record)
	case record.Operation == kit.OperationSuspend:
		if err = d.verifySuspendable(ctx, record); err == nil {
			err = d.verifySuspendedReservation(ctx, cm, record)
		}
	}
	if err != nil {
		return sdk.AllocationObservation{}, err
	}
	return record.Observation, nil
}

// exactPodLost checks the journaled runtime Pod by UID. The client is
// uncached, so absence is authoritative, and restartPolicy Never makes a
// terminal phase or a container restart permanent.
func (d *Lifecycle) exactPodLost(ctx context.Context, record *journalRecord) error {
	if record.Pod == nil {
		return nil
	}
	pod := &corev1.Pod{}
	found, err := kit.Find(ctx, d.Client, types.NamespacedName{Namespace: record.Pod.Namespace, Name: record.Pod.Name}, pod)
	var reason string
	switch {
	case err != nil:
		return err
	case !found:
		reason = "runtime Pod disappeared"
	case pod.UID != record.Pod.UID:
		reason = "runtime Pod was replaced"
	case terminated(pod):
		reason = "runtime Pod terminated"
	case kit.RestartedContainer(pod):
		reason = "runtime process restarted within the same Pod"
	default:
		return nil
	}
	return &kit.LostError{Identity: record.Observation.Identity, Reason: reason + "; uncertain work is never replayed"}
}

// confirmSuspended proves the Sandbox's process terminated. The exact retired
// Pod is checked independently: changed owner references could hide a running
// process from the Sandbox owner scan.
func (d *Lifecycle) confirmSuspended(ctx context.Context, record *journalRecord, sb *sandboxv1beta1.Sandbox) error {
	condition := apimeta.FindStatusCondition(sb.Status.Conditions, string(sandboxv1beta1.SandboxConditionSuspended))
	if sb.Spec.OperatingMode != sandboxv1beta1.SandboxOperatingModeSuspended || condition == nil || condition.Status != metav1.ConditionTrue ||
		condition.ObservedGeneration != sb.Generation || condition.Reason != sandboxv1beta1.SandboxReasonSuspendedPodTerminated {
		return sdk.ErrInstanceRunning
	}
	if _, err := d.pod(ctx, record, sb); !apierrors.IsNotFound(err) {
		return runningUnless(err)
	}
	if record.Pod == nil {
		return nil
	}
	return d.verifyAbsent(ctx, record.key(record.Pod.Name), &corev1.Pod{})
}

// runningUnless maps a successful read of a retired object to a live instance.
func runningUnless(err error) error {
	if err == nil {
		return sdk.ErrInstanceRunning
	}
	return err
}

// resume rewrites the suspended Sandbox to this sequence's blueprint while it
// still has no Pod.
func (d *Lifecycle) resume(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	sb, err := d.sandbox(ctx, record)
	if err != nil {
		return err
	}
	if _, err := d.verifyStorage(ctx, record, sb); err != nil {
		return err
	}
	if record.ResumePrepared && sb.Spec.OperatingMode == sandboxv1beta1.SandboxOperatingModeRunning {
		return attestBlueprint(record, sb)
	}
	if err := d.verifySuspendedReservation(ctx, cm, record); err != nil {
		return err
	}
	_, previous, err := d.ReadAt(ctx, record.Request.Key, d.HistoryKey(record.Request.Key, record.Request.Sequence-1), nil)
	if err != nil {
		return err
	}
	if err := d.verifyRetiredBlueprint(ctx, record, previous, sb); err != nil {
		return err
	}
	if !record.ResumePrepared {
		record.ResumePrepared = true
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	desired := desiredTemplate(record)
	if err := d.rotateTemplate(ctx, record, previous, desired); err != nil {
		return err
	}
	// Re-read after the template update. The blueprint can change only while
	// this exact Sandbox has no Pod; its resourceVersion fences the update.
	if sb, err = d.sandbox(ctx, record); err != nil {
		return err
	}
	if err := d.verifyRetiredBlueprint(ctx, record, previous, sb); err != nil {
		return err
	}
	// Read intent after reading the Sandbox version. Retirement always changes
	// its native operation marker, so either this check or the native write
	// loses when a concurrent stop has won the journal.
	_, current, err := d.Read(ctx, record.Request.Key)
	if err != nil {
		return err
	}
	if current.Operation != kit.OperationEnsure || current.Request.Sequence != record.Request.Sequence || current.Request.Revision != record.Request.Revision {
		return sdk.ErrRequestConflict
	}
	sb.Spec.PodTemplate = desired.Spec.PodTemplate
	sb.Spec.PodTemplate.ObjectMeta.Labels = map[string]string{
		extv1beta1.SandboxIDLabel:                  string(record.Claim.UID),
		sandboxv1beta1.SandboxTemplateRefHashLabel: sandboxcontrollers.NameHash(record.Template.Name),
	}
	maps.Copy(sb.Spec.PodTemplate.ObjectMeta.Labels, desired.Spec.PodTemplate.ObjectMeta.Labels)
	sb.Spec.OperatingMode = sandboxv1beta1.SandboxOperatingModeRunning
	metav1.SetMetaDataAnnotation(&sb.ObjectMeta, nativeOperationAnnotation, operationMarker(record))
	return d.Client.Update(ctx, sb)
}

func (d *Lifecycle) verifyRetiredBlueprint(ctx context.Context, record, previous *journalRecord, sb *sandboxv1beta1.Sandbox) error {
	if err := d.confirmSuspended(ctx, record, sb); err != nil {
		return err
	}
	return attestBlueprint(previous, sb)
}

func (d *Lifecycle) rotateTemplate(ctx context.Context, record, previous *journalRecord, desired *extv1beta1.SandboxTemplate) error {
	template := &extv1beta1.SandboxTemplate{}
	if err := d.Client.Get(ctx, record.key(record.Template.Name), template); err != nil {
		return err
	}
	switch {
	case !owned(template, desired, record.Template):
		return sdk.ErrStaleIdentity
	case apiequality.Semantic.DeepEqual(template.Spec, desired.Spec):
		return nil
	case !apiequality.Semantic.DeepEqual(template.Spec, desiredTemplate(previous).Spec):
		return fmt.Errorf("suspended template changed outside the journal")
	}
	template.Spec = desired.Spec
	return d.Client.Update(ctx, template)
}

func retainedData(record *journalRecord) (*sdk.RetainedDataReference, error) {
	identity := record.Observation.Identity
	data, err := json.Marshal(struct {
		Key      sdk.AllocationKey
		Identity sdk.InstanceIdentity
		Claim    objectReference
		Sandbox  objectReference
		Storage  *storageIdentity
	}{record.Request.Key, identity, record.Claim, record.Sandbox, record.Storage})
	return &sdk.RetainedDataReference{ID: identity.AllocationID, SourceInstance: identity, ProofSHA256: kit.Digest(data)}, err
}
