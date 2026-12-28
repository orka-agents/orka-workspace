// Copyright (c) 2026. MIT License - see LICENSE file for details.

package v1alpha1

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// LifecycleContractV1 is separate from the stored workspace schema version.
const LifecycleContractV1 = "orka.workspace.lifecycle.v1"

var (
	ErrStaleIdentity   = errors.New("allocation or instance identity is stale")
	ErrRequestConflict = errors.New("immutable workload request changed")
)

// AllocationKey binds operations to one workspace and installed provider. Names
// alone never authorize operations on a replacement object.
type AllocationKey struct {
	Namespace    string    `json:"namespace"`
	Name         string    `json:"name"`
	WorkspaceUID types.UID `json:"workspaceUID"`
	ProviderUID  types.UID `json:"providerUID"`
}

func (k AllocationKey) Validate() error {
	if k.Namespace == "" || k.Name == "" || k.WorkspaceUID == "" || k.ProviderUID == "" {
		return fmt.Errorf("namespace, name, workspace UID and provider UID are required")
	}
	return nil
}

// WorkloadRequest is immutable allocation intent. It contains public startup
// configuration only. Orka delivers credentials after verifying the exact
// reported instance, using the separate one-time bootstrap protocol.
// +kubebuilder:validation:XValidation:rule="(self.sequence == 1) == !has(self.previousInstance)",message="only the first sequence omits previousInstance"
// +kubebuilder:validation:XValidation:rule="!has(self.retainedData) || (has(self.previousInstance) && self.retainedData.sourceInstance.allocationID == self.previousInstance.allocationID && self.retainedData.sourceInstance.instanceID == self.previousInstance.instanceID && self.retainedData.sourceInstance.requestRevision == self.previousInstance.requestRevision)",message="retained data must belong to the previous instance"
type WorkloadRequest struct {
	// RestoreFrom pins an independently retained Data artifact. The provider
	// acquires its own durable artifact reference before starting the instance.
	// +optional
	RestoreFrom *WorkloadCheckpointReference `json:"restoreFrom,omitempty"`
	// Sequence starts at one and increases only after the previous instance has stopped.
	// +kubebuilder:validation:Minimum=1
	Sequence int64 `json:"sequence"`
	// PreviousInstance fences the exact retired instance when Sequence increases.
	// +optional
	PreviousInstance *InstanceIdentity `json:"previousInstance,omitempty"`
	// RetainedData pins the verified data lineage used for a cold resume.
	// +optional
	RetainedData *RetainedDataReference `json:"retainedData,omitempty"`
	Key          AllocationKey          `json:"key"`
	// +kubebuilder:validation:Pattern=`^sha256:[a-f0-9]{64}$`
	Revision          string                      `json:"revision"`
	Image             string                      `json:"image"`
	Command           []string                    `json:"command,omitempty"`
	Args              []string                    `json:"args,omitempty"`
	Resources         corev1.ResourceRequirements `json:"resources,omitempty"`
	ParametersRef     *TypedObjectReference       `json:"parametersRef,omitempty"`
	ParametersBinding *ImmutableObjectBinding     `json:"parametersBinding,omitempty"`
	Runtime           *RuntimeWorkload            `json:"runtime,omitempty"`
}

// WorkloadCheckpointReference carries public checkpoint identity only. Native
// artifact references stay in the provider's private persisted catalog.
type WorkloadCheckpointReference struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Type=string
	UID types.UID `json:"uid"`
	// +kubebuilder:validation:Pattern=`^sha256:[a-f0-9]{64}$`
	Digest string `json:"digest"`
}

// RuntimeWorkload freezes the public supervisor definition used by RuntimePool
// materialization. Providers translate this definition to their backend; Orka
// compares the realized Pod when accessible. The template includes admitted
// storage, isolation, networking and public bootstrap configuration. It must
// never refer to Orka's private bootstrap or runtime credential Secrets.
type RuntimeWorkload struct {
	// NetworkPolicy carries the admitted network permission envelope. Before
	// reporting startup readiness, the provider ensures required isolation
	// directions are applied and no selecting policy grants permissions outside
	// these rules.
	// +optional
	NetworkPolicy *networkingv1.NetworkPolicySpec `json:"networkPolicy,omitempty"`
	// Egress carries the admitted host-name egress allowlist for backends that
	// enforce egress at a gateway instead of with Kubernetes NetworkPolicy. It
	// is mutually exclusive with NetworkPolicy; providers reject the shape they
	// cannot enforce.
	// +optional
	Egress *RuntimeEgressPolicy `json:"egress,omitempty"`
	// BootstrapPort is the public one-time listener port on the reported instance.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	BootstrapPort    int32                       `json:"bootstrapPort"`
	PoolBinding      ImmutableObjectBinding      `json:"poolBinding"`
	ClassBinding     ImmutableObjectBinding      `json:"classBinding"`
	Protocol         string                      `json:"protocol"`
	ContainerName    string                      `json:"containerName"`
	Template         corev1.PodTemplateSpec      `json:"template"`
	RequiredFeatures []ExecutionWorkspaceFeature `json:"requiredFeatures,omitempty"`
}

// WorkloadRevision hashes all immutable request fields except Revision itself.
func WorkloadRevision(request WorkloadRequest) (string, error) {
	request.Revision = ""
	if request.Runtime != nil {
		request.Runtime = request.Runtime.DeepCopy()
		defaultEmbeddedWorkloadPod(&request.Runtime.Template.Spec)
	}
	data, err := json.Marshal(request)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// Embedded Pod fields are defaulted by the workspace CRD before persistence.
// Hash their defaulted form so the same intent keeps its revision after that
// round trip. Schema tests exercise the actual API-server defaulting algorithm.
func defaultEmbeddedWorkloadPod(pod *corev1.PodSpec) {
	for i := range pod.Containers {
		defaultEmbeddedContainer((*corev1.EphemeralContainerCommon)(&pod.Containers[i]))
	}
	for i := range pod.InitContainers {
		defaultEmbeddedContainer((*corev1.EphemeralContainerCommon)(&pod.InitContainers[i]))
	}
	for i := range pod.EphemeralContainers {
		defaultEmbeddedContainer(&pod.EphemeralContainers[i].EphemeralContainerCommon)
	}
	for _, volume := range pod.Volumes {
		if disk := volume.AzureDisk; disk != nil {
			disk.FSType = cmp.Or(disk.FSType, new("ext4"))
			disk.ReadOnly = cmp.Or(disk.ReadOnly, new(false))
		}
		if disk := volume.ISCSI; disk != nil {
			disk.ISCSIInterface = cmp.Or(disk.ISCSIInterface, "default")
		}
		if disk := volume.RBD; disk != nil {
			disk.Keyring = cmp.Or(disk.Keyring, "/etc/ceph/keyring")
			disk.RBDPool = cmp.Or(disk.RBDPool, "rbd")
			disk.RadosUser = cmp.Or(disk.RadosUser, "admin")
		}
		if disk := volume.ScaleIO; disk != nil {
			disk.FSType = cmp.Or(disk.FSType, "xfs")
			disk.StorageMode = cmp.Or(disk.StorageMode, "ThinProvisioned")
		}
	}
}

func defaultEmbeddedContainer(container *corev1.EphemeralContainerCommon) {
	for i := range container.Ports {
		container.Ports[i].Protocol = cmp.Or(container.Ports[i].Protocol, corev1.ProtocolTCP)
	}
	for _, env := range container.Env {
		if env.ValueFrom != nil && env.ValueFrom.FileKeyRef != nil {
			env.ValueFrom.FileKeyRef.Optional = cmp.Or(env.ValueFrom.FileKeyRef.Optional, new(false))
		}
	}
	for _, probe := range []*corev1.Probe{container.LivenessProbe, container.ReadinessProbe, container.StartupProbe} {
		if probe != nil && probe.GRPC != nil {
			probe.GRPC.Service = cmp.Or(probe.GRPC.Service, new(string))
		}
	}
}

func (r WorkloadRequest) Validate() error {
	if err := r.validateLineage(); err != nil {
		return err
	}
	if err := r.Key.Validate(); err != nil {
		return err
	}
	if err := validatePinnedImage(r.Image); err != nil {
		return err
	}
	if err := r.validateParameters(); err != nil {
		return err
	}
	if r.Runtime != nil {
		if err := r.validateRuntime(); err != nil {
			return err
		}
	}
	revision, err := WorkloadRevision(r)
	if err != nil {
		return err
	}
	if r.Revision != revision {
		return ErrRequestConflict
	}
	return nil
}

// validateLineage checks what this sequence continues or restores.
func (r WorkloadRequest) validateLineage() error {
	if r.RestoreFrom != nil && (r.RestoreFrom.Name == "" || r.RestoreFrom.UID == "" || !validDigest(r.RestoreFrom.Digest)) {
		return fmt.Errorf("restore requires exact checkpoint name, UID and digest")
	}
	if r.Sequence < 1 || (r.Sequence == 1) != (r.PreviousInstance == nil) {
		return fmt.Errorf("first workload sequence must be one; replacements require the previous instance")
	}
	if r.PreviousInstance != nil && !r.PreviousInstance.Valid() {
		return ErrStaleIdentity
	}
	if r.RetainedData != nil && (r.PreviousInstance == nil || r.RetainedData.SourceInstance != *r.PreviousInstance || !r.RetainedData.Valid()) {
		return fmt.Errorf("cold resume requires retained data from the exact previous instance")
	}
	return nil
}

func (r WorkloadRequest) validateParameters() error {
	if r.ParametersRef != nil && (r.ParametersRef.Group == "" || r.ParametersRef.Kind == "" || r.ParametersRef.Name == "") {
		return fmt.Errorf("parameter reference requires group, kind and name")
	}
	if (r.ParametersRef == nil) != (r.ParametersBinding == nil) {
		return fmt.Errorf("parameter reference and immutable binding must be supplied together")
	}
	if r.ParametersBinding != nil && (r.ParametersBinding.Name != r.ParametersRef.Name || !validBinding(*r.ParametersBinding)) {
		return fmt.Errorf("parameter binding must pin the referenced name, UID, generation and profile hash")
	}
	return nil
}

func validBinding(binding ImmutableObjectBinding) bool {
	return binding.Name != "" && binding.UID != "" && binding.Generation > 0 && validDigest(binding.ProfileHash)
}

func validDigest(value string) bool {
	if !strings.HasPrefix(value, "sha256:") || len(value) != 71 {
		return false
	}
	_, err := hex.DecodeString(value[7:])
	return err == nil
}

func validatePinnedImage(image string) error {
	parts := strings.Split(image, "@sha256:")
	if len(parts) != 2 || parts[0] == "" || len(parts[1]) != 64 {
		return fmt.Errorf("workload image must be pinned by SHA-256 digest")
	}
	if _, err := hex.DecodeString(parts[1]); err != nil {
		return fmt.Errorf("invalid image digest: %w", err)
	}
	return nil
}

func (r WorkloadRequest) validateRuntime() error {
	runtime := r.Runtime
	if runtime.BootstrapPort < 1 || runtime.BootstrapPort > 65535 {
		return fmt.Errorf("runtime requires a valid bootstrap port")
	}
	if !validBinding(runtime.PoolBinding) || !validBinding(runtime.ClassBinding) || runtime.Protocol != "orka.harness.v2" {
		return fmt.Errorf("runtime requires immutable pool/class bindings and orka.harness.v2")
	}
	if runtime.NetworkPolicy != nil && runtime.Egress != nil {
		return fmt.Errorf("runtime network permissions use either a NetworkPolicy or a host-name egress allowlist, not both")
	}
	if runtime.Egress != nil {
		if err := runtime.Egress.Validate(); err != nil {
			return err
		}
	}
	if runtime.Egress.HasCredentialInjection() && !slices.Contains(runtime.RequiredFeatures, WorkspaceFeatureEgressCredentialInjection) {
		return fmt.Errorf("runtime egress credential replacement requires the %s feature", WorkspaceFeatureEgressCredentialInjection)
	}
	pod := runtime.Template.Spec
	if len(pod.ImagePullSecrets) != 0 {
		return fmt.Errorf("runtime cannot reference image-pull credential Secrets before bootstrap")
	}
	if len(pod.EphemeralContainers) != 0 {
		return fmt.Errorf("runtime templates cannot contain ephemeral containers")
	}
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		return fmt.Errorf("runtime must explicitly disable ServiceAccount token mounting")
	}
	for _, container := range slices.Concat(pod.InitContainers, pod.Containers) {
		if err := validatePublicContainer(container); err != nil {
			return err
		}
	}
	if err := r.validateSupervisor(); err != nil {
		return err
	}
	for _, volume := range pod.Volumes {
		if err := validatePublicVolume(volume); err != nil {
			return err
		}
	}
	return nil
}

// validateSupervisor matches the runtime container to the frozen request.
func (r WorkloadRequest) validateSupervisor() error {
	containers := r.Runtime.Template.Spec.Containers
	at := slices.IndexFunc(containers, func(container corev1.Container) bool { return container.Name == r.Runtime.ContainerName })
	if at < 0 {
		return fmt.Errorf("runtime container is missing from the template")
	}
	type definition struct {
		Image         string
		Command, Args []string
		Resources     corev1.ResourceRequirements
	}
	container := containers[at]
	if !apiequality.Semantic.DeepEqual(definition{container.Image, container.Command, container.Args, container.Resources}, definition{r.Image, r.Command, r.Args, r.Resources}) {
		return fmt.Errorf("runtime container must match the frozen image, command, arguments and resources")
	}
	return nil
}

// validatePublicContainer rejects mutable images and environment that would
// resolve credentials or configuration after admission.
func validatePublicContainer(container corev1.Container) error {
	if err := validatePinnedImage(container.Image); err != nil {
		return fmt.Errorf("runtime container %q: %w", container.Name, err)
	}
	if len(container.EnvFrom) != 0 {
		return fmt.Errorf("runtime environment sources must be resolved before allocation")
	}
	for _, env := range container.Env {
		if source := env.ValueFrom; source != nil && (source.SecretKeyRef != nil || source.ConfigMapKeyRef != nil || source.FileKeyRef != nil) {
			return fmt.Errorf("runtime environment cannot resolve mutable configuration or credentials")
		}
	}
	return nil
}

func validatePublicVolume(volume corev1.Volume) error {
	if volumeUsesSecret(volume.VolumeSource) || volume.ConfigMap != nil {
		return fmt.Errorf("runtime cannot reference credential Secrets or mutable configuration before bootstrap")
	}
	if volume.Image != nil {
		if err := validatePinnedImage(volume.Image.Reference); err != nil {
			return fmt.Errorf("runtime image volume %q: %w", volume.Name, err)
		}
	}
	if volume.Projected == nil {
		return nil
	}
	for _, source := range volume.Projected.Sources {
		// Only downward metadata belongs in public allocation intent. Reject
		// unknown or mixed sources as well as credential and configuration
		// projections, including certificate and trust-bundle rotation.
		if source.DownwardAPI == nil || !apiequality.Semantic.DeepEqual(source, corev1.VolumeProjection{DownwardAPI: source.DownwardAPI}) {
			return fmt.Errorf("runtime projected volumes allow only downward API metadata before bootstrap")
		}
	}
	return nil
}

func volumeUsesSecret(volume corev1.VolumeSource) bool {
	return volume.Secret != nil ||
		(volume.ISCSI != nil && volume.ISCSI.SecretRef != nil) ||
		(volume.RBD != nil && volume.RBD.SecretRef != nil) ||
		(volume.FlexVolume != nil && volume.FlexVolume.SecretRef != nil) ||
		(volume.Cinder != nil && volume.Cinder.SecretRef != nil) ||
		(volume.CephFS != nil && volume.CephFS.SecretRef != nil) ||
		(volume.AzureFile != nil && volume.AzureFile.SecretName != "") ||
		(volume.ScaleIO != nil && volume.ScaleIO.SecretRef != nil) ||
		(volume.StorageOS != nil && volume.StorageOS.SecretRef != nil) ||
		(volume.CSI != nil && volume.CSI.NodePublishSecretRef != nil)
}

// InstanceIdentity is the full fence for one physical incarnation. AllocationID
// may survive a restart; InstanceID must change for every replacement process.
type InstanceIdentity struct {
	AllocationID string `json:"allocationID"`
	InstanceID   string `json:"instanceID"`
	// +kubebuilder:validation:Pattern=`^sha256:[a-f0-9]{64}$`
	RequestRevision string `json:"requestRevision"`
}

// PodReference allows Orka to retain read-only UID and materialization checks.
// Providers without Kubernetes Pods leave it nil and supply their own evidence.
type PodReference struct {
	Namespace string    `json:"namespace"`
	Name      string    `json:"name"`
	UID       types.UID `json:"uid"`
}

// StartupEvidence is an infrastructure claim, never runtime admission. Orka
// must still bind bootstrap credentials and probe the authenticated exact fence.
type StartupEvidence struct {
	// Process identifies a native runtime process that is not a Kubernetes Pod.
	// Its sealed bootstrap challenge prevents rerouting credentials to a replacement.
	// +optional
	Process *NativeProcessEvidence `json:"process,omitempty"`
	// PersistentVolumes reports the exact durable storage mounted by this instance.
	// Core independently reads accessible claims and volumes before credential delivery.
	// +listType=map
	// +listMapKey=volumeName
	// +optional
	PersistentVolumes []PersistentVolumeEvidence `json:"persistentVolumes,omitempty"`
	ContractVersion   string                     `json:"contractVersion"`
	Identity          InstanceIdentity           `json:"identity"`
	Endpoint          string                     `json:"endpoint"`
	Pod               *PodReference              `json:"pod,omitempty"`
}

// NativeProcessEvidence is public process and placement evidence. The worker
// Pod is infrastructure; its spec is not the admitted runtime container spec.
type NativeProcessEvidence struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
	// +kubebuilder:validation:Minimum=1
	Version int64        `json:"version"`
	Worker  PodReference `json:"worker"`
	// ChallengeSHA256 pins the process's public, one-time encryption challenge.
	// +kubebuilder:validation:Pattern=`^sha256:[a-f0-9]{64}$`
	ChallengeSHA256 string `json:"challengeSHA256"`
	// RouterTarget, when set, selects this process behind a backend router
	// that dispatches on an explicit target rather than the endpoint authority.
	// It must equal "<namespace>/<name>". The startup Endpoint is then the
	// router's HTTPS URL, every request carries this target, and the admitted
	// bootstrap port is the process's default port 80 rather than the router's.
	// +kubebuilder:validation:MaxLength=507
	// +optional
	RouterTarget string `json:"routerTarget,omitempty"`
}

// NativeRouterTargetPort is the process port a router target reaches without
// a tunnel. A routed bootstrap listener must use it.
const NativeRouterTargetPort = 80

// PersistentVolumeEvidence pins the claim and backing volume used by one Pod mount.
type PersistentVolumeEvidence struct {
	// VolumeName is the corresponding admitted Pod volume name.
	// +kubebuilder:validation:MinLength=1
	VolumeName string                  `json:"volumeName"`
	Claim      PodReference            `json:"claim"`
	Volume     ObjectIdentityReference `json:"volume"`
}

// AllocationState is the observed physical instance state.
// +kubebuilder:validation:Enum=Pending;Ready;Stopped;Deleted
type AllocationState string

const (
	AllocationPending AllocationState = "Pending"
	AllocationReady   AllocationState = "Ready"
	AllocationStopped AllocationState = "Stopped"
	AllocationDeleted AllocationState = "Deleted"
)

// RetainedDataReference identifies provider-verified durable lineage. The provider
// must revalidate its private journal and backend resources before resuming. This
// is public provenance, never a credential or authority to adopt foreign data.
type RetainedDataReference struct {
	// ID is an opaque identifier owned by this workspace and provider installation.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ID             string           `json:"id"`
	SourceInstance InstanceIdentity `json:"sourceInstance"`
	// ProofSHA256 binds the provider's immutable verified lineage record.
	// +kubebuilder:validation:Pattern=`^sha256:[a-f0-9]{64}$`
	ProofSHA256 string `json:"proofSHA256"`
}

func (i InstanceIdentity) Valid() bool {
	return i.AllocationID != "" && i.InstanceID != "" && validDigest(i.RequestRevision)
}

func (r RetainedDataReference) Valid() bool {
	return r.ID != "" && r.SourceInstance.Valid() && validDigest(r.ProofSHA256)
}

// AllocationObservation binds provider evidence to a single immutable request.
type AllocationObservation struct {
	// Sequence is the workload sequence actually observed by the provider.
	// +kubebuilder:validation:Minimum=1
	Sequence int64 `json:"sequence"`
	// RetainedData is published only after capture and exact termination are verified.
	// +optional
	RetainedData *RetainedDataReference         `json:"retainedData,omitempty"`
	Key          AllocationKey                  `json:"key"`
	Identity     InstanceIdentity               `json:"identity"`
	State        AllocationState                `json:"state"`
	Startup      *StartupEvidence               `json:"startup,omitempty"`
	Disposition  *ExecutionWorkspaceDisposition `json:"disposition,omitempty"`
}

// ValidateStartup rejects incomplete or mismatched provider claims. It does not
// replace the consumer's Pod, one-time listener, or authenticated fence probes.
func ValidateStartup(request WorkloadRequest, observed AllocationObservation) error {
	if err := request.Validate(); err != nil {
		return err
	}
	if observed.Sequence != request.Sequence || observed.Key != request.Key || observed.Identity.RequestRevision != request.Revision || !observed.Identity.Valid() {
		return ErrStaleIdentity
	}
	evidence := observed.Startup
	if observed.State != AllocationReady || evidence == nil {
		return fmt.Errorf("startup evidence is not ready")
	}
	if evidence.ContractVersion != LifecycleContractV1 || evidence.Identity != observed.Identity {
		return ErrStaleIdentity
	}
	if err := evidence.validateListener(request.Runtime); err != nil {
		return err
	}
	switch {
	case request.Runtime != nil && evidence.Pod == nil && evidence.Process == nil:
		return fmt.Errorf("runtime startup requires an exact Pod or native process identity")
	case evidence.Pod != nil && !evidence.Pod.complete():
		return fmt.Errorf("startup Pod reference requires namespace, name and UID")
	case evidence.Process != nil && (evidence.Pod != nil || !evidence.Process.complete()):
		return fmt.Errorf("native startup requires exact process, worker and sealed challenge identities")
	}
	return evidence.validateVolumes()
}

func (e *StartupEvidence) validateVolumes() error {
	volumes := map[string]bool{}
	for _, volume := range e.PersistentVolumes {
		exact := volume.VolumeName != "" && volume.Claim.complete() && volume.Volume.Name != "" && volume.Volume.UID != ""
		if !exact || volumes[volume.VolumeName] || e.Pod == nil || volume.Claim.Namespace != e.Pod.Namespace {
			return fmt.Errorf("persistent volume evidence requires unique mounts and exact claim/volume identities")
		}
		volumes[volume.VolumeName] = true
	}
	return nil
}

func (p PodReference) complete() bool {
	return p.Namespace != "" && p.Name != "" && p.UID != ""
}

func (p NativeProcessEvidence) complete() bool {
	return p.Namespace != "" && p.Name != "" && p.UID != "" && p.Version >= 1 && p.Worker.complete() && validDigest(p.ChallengeSHA256)
}

// validateListener checks that the endpoint reaches the admitted bootstrap
// listener. A routed authority is not the process listener: its target reaches
// the process's default port, which must then be the admitted one.
func (e *StartupEvidence) validateListener(runtime *RuntimeWorkload) error {
	u, err := url.Parse(e.Endpoint)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" || strings.HasSuffix(u.Host, ":") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("startup endpoint must be an HTTP(S) URL without credentials, query or fragment")
	}
	port, err := strconv.Atoi(cmp.Or(u.Port(), map[string]string{"http": "80", "https": "443"}[u.Scheme]))
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("startup endpoint port must be between 1 and 65535")
	}
	if p := e.Process; p != nil && p.RouterTarget != "" {
		if u.Scheme != "https" {
			return fmt.Errorf("routed startup endpoint must use HTTPS")
		}
		if p.RouterTarget != p.Namespace+"/"+p.Name || strings.Count(p.RouterTarget, "/") != 1 {
			return fmt.Errorf("native router target must equal the exact process namespace and name")
		}
		port = NativeRouterTargetPort
	}
	if runtime != nil && int(runtime.BootstrapPort) != port {
		return fmt.Errorf("startup listener port %d differs from the admitted bootstrap port", port)
	}
	return nil
}

// WorkloadRetirementAction selects the physical action authorized after core drain.
// +kubebuilder:validation:Enum=Stop;Suspend;Delete
type WorkloadRetirementAction string

const (
	WorkloadRetirementStop    WorkloadRetirementAction = "Stop"
	WorkloadRetirementSuspend WorkloadRetirementAction = "Suspend"
	WorkloadRetirementDelete  WorkloadRetirementAction = "Delete"
)

// WorkloadRetirement is core's durable authorization to retire one exact instance.
// DesiredState alone does not authorize terminating a workload: core first closes
// runtime admission and completes its drain and Task/RuntimeSession settlement.
// +kubebuilder:validation:XValidation:rule="self.action != 'Stop' || !has(self.notAfter)",message="notAfter bounds only a Suspend authorization"
type WorkloadRetirement struct {
	// +kubebuilder:validation:Minimum=1
	Sequence int64                    `json:"sequence"`
	Identity InstanceIdentity         `json:"identity"`
	Action   WorkloadRetirementAction `json:"action"`

	// NotAfter is the latest time at which a provider may start the authorized
	// Suspend. Core sets it when the data-preserving window is bounded, such as
	// a worker eviction deadline. A provider that has not started the
	// suspension by NotAfter, less the SDK's SuspendDeadlineClockSkew margin,
	// must not start it: it stops the exact instance instead, publishes no
	// retained data, and reports SuspendDeadlineExceeded. A suspension started
	// earlier may finish. Absent means the authorization does not expire.
	//
	// It is written only with a Suspend authorization. While the action stays
	// Suspend, core may add it or move it earlier, never remove or extend it.
	// Superseding Suspend with Delete may keep it unchanged or clear it;
	// Delete ignores it. A Stop authorization never carries it.
	// +optional
	NotAfter *metav1.Time `json:"notAfter,omitempty"`
}
