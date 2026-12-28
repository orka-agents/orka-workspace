package fake

import (
	"context"
	"fmt"
	"maps"
	"net"
	"reflect"
	"slices"
	"strconv"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const podInstanceLabel = "fake.workspace.orka.ai/instance"
const podRequestAnnotation = "fake.workspace.orka.ai/request-revision"

func validatePodRequest(request sdk.WorkloadRequest) error {
	if err := request.Validate(); err != nil {
		return err
	}
	if err := validatePodFeatures(request); err != nil || request.Runtime == nil {
		return err
	}
	if err := validatePodStorage(request); err != nil {
		return err
	}
	runtime := request.Runtime
	if err := kit.ValidateTemplateMetadata(runtime.Template.ObjectMeta); err != nil {
		return err
	}
	if runtime.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		return fmt.Errorf("fake runtime requires restartPolicy Never; another process needs a new workload sequence")
	}
	for _, container := range runtime.Template.Spec.Containers {
		declared := slices.ContainsFunc(container.Ports, func(port corev1.ContainerPort) bool {
			return port.ContainerPort == runtime.BootstrapPort && (port.Protocol == "" || port.Protocol == corev1.ProtocolTCP)
		})
		if container.Name == runtime.ContainerName && len(container.Ports) != 0 && !declared {
			return fmt.Errorf("runtime bootstrap port is not declared by the supervisor container")
		}
	}
	return nil
}

func validatePodFeatures(request sdk.WorkloadRequest) error {
	if request.RestoreFrom != nil {
		return fmt.Errorf("fake provider does not support checkpoint import")
	}
	if request.Runtime == nil {
		return nil
	}
	// Pods enforce egress only through a Kubernetes NetworkPolicy; running a
	// host-name allowlist request without it would drop the requested isolation.
	if request.Runtime.Egress != nil {
		return fmt.Errorf("fake Pod runtime does not support required feature %q", api.WorkspaceFeatureEgressAllowlist)
	}
	for _, feature := range request.Runtime.RequiredFeatures {
		if !slices.Contains(podFeatures, feature) {
			return fmt.Errorf("fake Pod runtime does not support required feature %q", feature)
		}
	}
	return nil
}

func validatePodStorage(request sdk.WorkloadRequest) error {
	if request.Runtime == nil {
		return nil
	}
	for _, volume := range request.Runtime.Template.Spec.Volumes {
		// Only sources that retire with the exact Pod are supported.
		ephemeral := corev1.VolumeSource{EmptyDir: volume.EmptyDir, DownwardAPI: volume.DownwardAPI, Projected: volume.Projected}
		if reflect.DeepEqual(ephemeral, corev1.VolumeSource{}) || !reflect.DeepEqual(volume.VolumeSource, ephemeral) {
			return fmt.Errorf("fake runtime volume %q requires an unsupported storage lifecycle", volume.Name)
		}
	}
	return nil
}

// desiredPod has no workspace owner: foreground GC would terminate the
// runtime before core authorizes retirement. The protected journal tracks the
// exact Pod UID for cleanup instead.
func desiredPod(record *journalRecord) *corev1.Pod {
	template := record.Request.Runtime.Template.DeepCopy()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: record.Pod.Namespace, Name: record.Pod.Name, Labels: map[string]string{}, Annotations: map[string]string{}}, Spec: template.Spec}
	maps.Copy(pod.Labels, template.Labels)
	maps.Copy(pod.Annotations, template.Annotations)
	pod.Labels[podInstanceLabel] = record.Observation.Identity.InstanceID
	pod.Annotations[podRequestAnnotation] = record.Request.Revision
	return pod
}

func podKey(record *journalRecord) types.NamespacedName {
	return types.NamespacedName{Namespace: record.Pod.Namespace, Name: record.Pod.Name}
}

func (d *Lifecycle) pod(ctx context.Context, record *journalRecord) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if err := d.Client.Get(ctx, podKey(record), pod); err != nil {
		return nil, err
	}
	expected := desiredPod(record)
	switch {
	case record.Pod.UID != "" && pod.UID != record.Pod.UID:
		return nil, sdk.ErrStaleIdentity
	case !maps.Equal(pod.Labels, expected.Labels) || !maps.Equal(pod.Annotations, expected.Annotations) || len(pod.OwnerReferences) != 0:
		return nil, fmt.Errorf("runtime Pod ownership or request metadata changed: %w", sdk.ErrStaleIdentity)
	case !kit.PodSpecsMatch(expected.Spec, pod.Spec):
		return nil, fmt.Errorf("runtime Pod differs from its admitted template")
	case kit.RestartedContainer(pod):
		return nil, fmt.Errorf("runtime Pod restarted a process: %w", sdk.ErrStaleIdentity)
	}
	return pod, nil
}

func (d *Lifecycle) ensurePod(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	pod, err := d.pod(ctx, record)
	if apierrors.IsNotFound(err) {
		if record.Pod.UID != "" {
			return kit.ErrPending
		}
		if record.CreateIssued {
			return fmt.Errorf("runtime Pod creation is unresolved; absence cannot authorize replay: %w", sdk.ErrStaleIdentity)
		}
		pod = desiredPod(record)
		if err := kit.VerifyNetworkPolicies(ctx, d.Client, record.Request.Runtime, pod.Namespace, pod.Labels); err != nil {
			return err
		}
		if err = d.Issue(ctx, cm, record, &record.CreateIssued, pod); apierrors.IsAlreadyExists(err) {
			return kit.ErrPending
		}
	}
	if err != nil {
		return err
	}
	if pod.UID == "" {
		return fmt.Errorf("API server has not assigned runtime Pod UID")
	}
	if record.Pod.UID == "" {
		record.Pod.UID = pod.UID
		if err := d.Save(ctx, cm, record); err != nil {
			return err
		}
	}
	if err := d.observePod(ctx, record); err != nil {
		return err
	}
	return d.Save(ctx, cm, record)
}

// observePod refreshes the record's observation from the exact Pod.
func (d *Lifecycle) observePod(ctx context.Context, record *journalRecord) error {
	if err := validatePodFeatures(record.Request); err != nil {
		return err
	}
	pod, err := d.pod(ctx, record)
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	record.Observation = record.Withdrawn()
	if err != nil || record.Pod.UID == "" || pod.DeletionTimestamp != nil || net.ParseIP(pod.Status.PodIP) == nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return nil
	}
	if err := kit.VerifyNetworkPolicies(ctx, d.Client, record.Request.Runtime, pod.Namespace, pod.Labels); err != nil {
		return err
	}
	record.serve("http://"+net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(record.Request.Runtime.BootstrapPort))), record.Pod)
	return nil
}

// stopPod uses the durable UID even if admission or Pod contents changed.
func (d *Lifecycle) stopPod(ctx context.Context, record *journalRecord) error {
	pod := &corev1.Pod{}
	found, err := kit.Find(ctx, d.Client, podKey(record), pod)
	switch {
	case err != nil:
		return err
	case record.Pod.UID == "" && (found || record.CreateIssued):
		return fmt.Errorf("runtime Pod creation is unresolved; exact termination cannot be proved")
	case !found:
		return nil
	case pod.UID != record.Pod.UID:
		return sdk.ErrStaleIdentity
	case pod.DeletionTimestamp == nil:
		if err := client.IgnoreNotFound(d.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID})); err != nil {
			return err
		}
	}
	return kit.ErrPending
}
