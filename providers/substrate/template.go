package substrate

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"path"
	"reflect"
	"regexp"
	"slices"
	"strings"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	profile "github.com/orka-agents/orka-workspace/providers/substrate/api/v1alpha1"
	pb "github.com/orka-agents/orka-workspace/providers/substrate/nativepb"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const durableVolumeName = "orka-workspace"
const durableMountPath = "/durable/orka-workspace"
const identityVolumeName = "orka-substrate-identity"
const identityMountPath = "/run/orka-substrate-identity"
const bootstrapNonceEnv = "ORKA_ACP_CREDENTIAL_BOOTSTRAP_NONCE"
const egressTrustVolumeName = "orka-substrate-egress-trust"
const egressTrustMountPath = "/run/orka-substrate-egress-trust"
const egressTrustFile = "trust-bundle.pem"

// gvisorReservedMemoryBytes is what an Agent Substrate v1.0.0 gVisor worker
// keeps from its Pod memory limit for itself and checkpoint page cache
// (cmd/ateworker-gvisor/memory.go: 32Mi + 2*16Mi). Its reported capacity is
// the limit minus this, and gVisor books no per-Actor overhead.
const gvisorReservedMemoryBytes = 64 << 20

// maxNativeCPUMillicores mirrors the native Resources.cpu_millicores bound.
const maxNativeCPUMillicores = 999999

// egressTrustBundles are projected into one file. The interception CA serves
// HTTPS rules; public roots serve TLS passthrough rules.
var egressTrustBundles = []string{"egress-mitm.ate.dev", "system-roots.ate.dev"}

// egressTrustEnvironment points common TLS clients at the projected bundle.
// Admitted runtimes cannot override these names.
var egressTrustEnvironment = []string{"SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "AWS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS", "CURL_CA_BUNDLE", "GIT_SSL_CAINFO", "SSL_CERT_DIR"}

// unsupportedEnvironment names Pod and core overrides that cannot be silently
// discarded: native sessions use the supervisor defaults, and Actor identity
// uses SystemInfo.
var unsupportedEnvironment = []string{"ORKA_ACP_SESSION_BASE_DIR", "ORKA_ACP_MCP_BROKER_URL", "ORKA_ACP_POD_NAMESPACE"}

func workerPoolAPIVersion() string { return "ate.dev/v1" }

// features are the runtime features this backend can enforce. Credential
// injection also needs a configured gateway credential provider.
var features = []api.ExecutionWorkspaceFeature{
	api.WorkspaceFeatureACPRuntime, api.WorkspaceFeatureNativeProcess, api.WorkspaceFeatureSuspend, api.WorkspaceFeatureCheckpoint,
	api.WorkspaceFeatureRestore, api.WorkspaceFeatureEgressAllowlist, api.WorkspaceFeatureEgressCredentialInjection,
}

func validateRequest(request sdk.WorkloadRequest) error {
	if err := request.Validate(); err != nil {
		return err
	}
	if request.Runtime == nil || len(request.Runtime.Template.Spec.Containers) != 1 || len(request.Runtime.Template.Spec.InitContainers) != 0 || request.Runtime.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		return fmt.Errorf("native runtime requires one supervisor and restartPolicy Never")
	}
	for _, feature := range request.Runtime.RequiredFeatures {
		if !slices.Contains(features, feature) {
			return fmt.Errorf("native runtime feature %s is unsupported", feature)
		}
	}
	return validateNativeEgress(request.Runtime)
}

// resolveProfile freezes everything a new record takes from its exact profile
// and the operator infrastructure that profile names.
func (d *Lifecycle) resolveProfile(ctx context.Context, record *journalRecord) error {
	request := record.Request
	object := &profile.SubstrateWorkspaceProfile{}
	if err := kit.Parameters(ctx, d.Client, request, profile.GroupVersion.WithKind("SubstrateWorkspaceProfile"), object); err != nil {
		return err
	}
	if err := object.Validate(); err != nil {
		return err
	}
	ref, err := object.Spec.TemplateRef.Resolve(object.Namespace)
	if err != nil {
		return err
	}
	record.Atespace = ref.Namespace
	record.SuspendEnabled = object.Spec.Suspend != nil
	if object.Spec.Retention != nil {
		record.MaxSuspended = object.Spec.Retention.MaxSuspendedWorkspaces
	}
	if !record.SuspendEnabled && slices.ContainsFunc(request.Runtime.RequiredFeatures, func(feature api.ExecutionWorkspaceFeature) bool {
		return feature == api.WorkspaceFeatureSuspend || feature == api.WorkspaceFeatureCheckpoint || feature == api.WorkspaceFeatureRestore
	}) {
		return fmt.Errorf("requested Data lifecycle features require a DataOnly profile")
	}
	workspace, err := kit.Workspace(ctx, d.Client, request.Key)
	if err != nil {
		return err
	}
	if err := validateWorkspacePolicy(workspace, record); err != nil {
		return err
	}
	source, err := d.compileTemplate(ctx, record, ref.Name)
	if err != nil {
		return err
	}
	// The spare count is a mutable annotation outside the profile hash; an
	// invalid value disables spares and the replenisher reports it.
	spares, _ := spareWorkerCount(object.Annotations)
	return d.prepareRuntimePool(ctx, record, source, spares, object.UID)
}

// validateWorkspacePolicy bounds retained data. A workspace without a Session
// still needs the DataOnly layout to restore a checkpoint; if it is ever
// suspended nothing resumes it, so its expiry bounds that data instead.
func validateWorkspacePolicy(workspace *api.ExecutionWorkspace, record *journalRecord) error {
	lifecycle := workspace.Spec.Lifecycle
	expires := lifecycle.MaxLifetime != nil && lifecycle.MaxLifetime.Duration > 0
	idles := lifecycle.IdleTimeout != nil && lifecycle.IdleTimeout.Duration > 0
	switch {
	case !kit.AllDelete(lifecycle.DeletionPolicy):
		return fmt.Errorf("native runtime requires delete disposition policy")
	case !record.SuspendEnabled:
		return nil
	case workspace.Spec.Mode != api.ExecutionWorkspaceModeInteractive || !slices.Contains(lifecycle.AllowedOnDetach, api.WorkspaceOnDetachSuspend):
		return fmt.Errorf("native suspension requires an interactive workspace that allows Suspend")
	case !idles && !expires:
		return fmt.Errorf("native suspension requires a positive retention expiry")
	case record.MaxSuspended != nil && !expires:
		return fmt.Errorf("suspended count cap requires a positive maxLifetime")
	default:
		return nil
	}
}

func templateDigest(template *pb.ActorTemplate) (string, error) {
	stable := proto.CloneOf(template)
	stable.Metadata = &pb.ResourceMetadata{Atespace: template.GetMetadata().GetAtespace(), Name: template.GetMetadata().GetName()}
	stable.Status = nil
	return protoDigest(stable)
}

// compileTemplate derives the record's immutable template from the operator's
// infrastructure template, and returns the operator pool it selects.
func (d *Lifecycle) compileTemplate(ctx context.Context, record *journalRecord, name string) (*unstructured.Unstructured, error) {
	base, err := d.template(ctx, record.Atespace, name)
	if err != nil {
		return nil, err
	}
	if base.GetMetadata().GetUid() == "" {
		return nil, fmt.Errorf("native infrastructure requires an exact template identity")
	}
	source, err := d.operatorPool(ctx, base)
	if err != nil {
		return nil, err
	}
	record.Placement = api.PodReference{Namespace: source.GetNamespace(), Name: source.GetName(), UID: source.GetUID()}
	compiled := proto.CloneOf(base)
	compiled.Metadata = &pb.ResourceMetadata{Atespace: record.Atespace, Name: record.Template.Name}
	compiled.Status = nil
	// Every server-defaulted field is explicit so the immutable template digest
	// survives server defaulting. Snapshots hold only durable volumes, and no
	// golden snapshot can seed a fresh Actor: every new Actor cold boots.
	compiled.SnapshotConfig = &pb.SnapshotConfig{
		StorageLocation:      base.GetSnapshotConfig().GetStorageLocation(),
		PreferredFidelity:    pb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
		GoldenSnapshotConfig: &pb.GoldenSnapshotConfig{Mode: pb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED},
	}
	compiled.GoldenEgressPolicy = nil
	for _, volume := range compiled.Volumes {
		if slices.Contains([]string{durableVolumeName, identityVolumeName, egressTrustVolumeName}, volume.GetName()) {
			return nil, fmt.Errorf("native infrastructure uses a reserved runtime volume")
		}
	}
	container, err := compileContainer(record)
	if err != nil {
		return nil, err
	}
	// gVisor applies limits to the entire Actor, not its individual containers.
	if compiled.Resources, err = compileResources(base.GetResources(), record.Request.Runtime.Template.Spec.Containers[0].Resources); err != nil {
		return nil, err
	}
	if record.SuspendEnabled {
		compiled.Volumes = append(compiled.Volumes, &pb.Volume{Name: durableVolumeName, DurableDir: &pb.DurableDirVolumeSource{}})
	}
	compiled.Volumes = append(compiled.Volumes, &pb.Volume{Name: identityVolumeName, SystemInfo: &pb.SystemInfoVolumeSource{DataSources: []*pb.SystemInfoDataSource{{ActorMetadata: &pb.ActorMetadataDataSource{Items: []*pb.ActorMetadataItem{
		{Field: pb.ActorMetadataField_ACTOR_METADATA_FIELD_ATESPACE, Path: "atespace"}, {Field: pb.ActorMetadataField_ACTOR_METADATA_FIELD_NAME, Path: "name"}, {Field: pb.ActorMetadataField_ACTOR_METADATA_FIELD_UID, Path: "uid"},
	}}}}}})
	// All Actor egress traverses the native gateway. Only HTTPS rules are
	// intercepted; HTTP and TLS passthrough need no gateway CA. The trust
	// bundle and its environment are added only when interception is
	// admitted, keeping the runtime within the upstream environment limit.
	if egressInterceptsTLS(record) {
		compiled.Volumes = append(compiled.Volumes, &pb.Volume{Name: egressTrustVolumeName, SystemInfo: &pb.SystemInfoVolumeSource{DataSources: []*pb.SystemInfoDataSource{{TrustBundle: &pb.TrustBundleDataSource{Names: slices.Clone(egressTrustBundles), Path: egressTrustFile}}}}})
	}
	compiled.Containers = []*pb.Container{container}
	record.TemplateSpec = compiled
	return source, validateDataOnlyTemplate(compiled)
}

// operatorPool returns the one operator WorkerPool the infrastructure
// template selects. Private per-instance pools and spares carry birth labels
// and are never candidates.
func (d *Lifecycle) operatorPool(ctx context.Context, base *pb.ActorTemplate) (*unstructured.Unstructured, error) {
	match := base.GetWorkerSelector().GetMatchLabels()
	if len(match) == 0 {
		return nil, fmt.Errorf("native template must select exactly one WorkerPool")
	}
	pools, err := d.workerPools(ctx, client.MatchingLabels(match))
	if err != nil {
		return nil, err
	}
	pools = slices.DeleteFunc(pools, func(pool *unstructured.Unstructured) bool {
		_, allocation := pool.GetLabels()[workerAllocationLabel]
		_, instance := pool.GetLabels()[workerInstanceLabel]
		return allocation || instance
	})
	if len(pools) != 1 || pools[0].GetUID() == "" {
		return nil, fmt.Errorf("native selector must identify one exact WorkerPool")
	}
	return pools[0], nil
}

func compileContainer(record *journalRecord) (*pb.Container, error) {
	runtime := record.Request.Runtime
	pod, container := runtime.Template.Spec, runtime.Template.Spec.Containers[0]
	if runtime.BootstrapPort != 80 {
		return nil, fmt.Errorf("native runtime requires bootstrap port 80")
	}
	for _, validate := range []func() error{
		func() error { return validateNativeScheduling(pod) },
		func() error { return validateNativePodRuntime(pod) },
		func() error { return validateNativeVolumes(pod.Volumes, record.SuspendEnabled) },
		func() error { return validateNativeContainerRuntime(container) },
	} {
		if err := validate(); err != nil {
			return nil, err
		}
	}
	if _, err := nativeBootstrapNonce(container.Env); err != nil {
		return nil, err
	}
	securityContext, err := compileSecurityContext(pod.SecurityContext, container.SecurityContext)
	if err != nil {
		return nil, err
	}
	environment, err := compileEnvironment(record, container.Env)
	if err != nil {
		return nil, err
	}
	compiled := &pb.Container{Name: container.Name, Image: container.Image, Command: []string{"/bin/sh", "-ec"}, Env: environment, SecurityContext: securityContext, WakeupProbe: &pb.WakeupProbe{HttpGet: &pb.HttpGetAction{Path: "/v2/health", Port: 80}, TimeoutSeconds: 120}}
	script := "chmod 0755 /; "
	if record.SuspendEnabled {
		if !hasEnv(environment, "ORKA_ACP_DURABLE_WORKSPACE_DIR", durableMountPath) || !hasEnv(environment, "ORKA_ACP_DURABLE_WORKSPACE_KEY", "shared") ||
			!reflect.DeepEqual(container.VolumeMounts, []corev1.VolumeMount{{Name: durableVolumeName, MountPath: durableMountPath}}) {
			return nil, fmt.Errorf("data-only native profile requires admitted durable workspace mount and environment")
		}
		script += "chmod 0711 /durable /durable/orka-workspace; "
		compiled.VolumeMounts = append(compiled.VolumeMounts, &pb.VolumeMount{Name: durableVolumeName, MountPath: durableMountPath})
	} else if len(container.VolumeMounts) != 0 {
		return nil, fmt.Errorf("native mount %s is not supported", container.VolumeMounts[0].Name)
	}
	args := slices.Concat(container.Command, container.Args)
	if container.WorkingDir != "" {
		// The native DTO fixes cwd to /. Pass the admitted directory as data,
		// then change cwd before exec without interpreting shell metacharacters.
		script += `cd "$1" || exit "$?"; shift; `
		args = slices.Insert(args, 0, container.WorkingDir)
	}
	compiled.Args = append([]string{script + `exec "$@"`, "orka-substrate-init"}, args...)
	compiled.VolumeMounts = append(compiled.VolumeMounts, &pb.VolumeMount{Name: identityVolumeName, MountPath: identityMountPath})
	if egressInterceptsTLS(record) {
		compiled.VolumeMounts = append(compiled.VolumeMounts, &pb.VolumeMount{Name: egressTrustVolumeName, MountPath: egressTrustMountPath})
	}
	return compiled, nil
}

func hasEnv(environment []*pb.EnvVar, name, value string) bool {
	return slices.ContainsFunc(environment, func(env *pb.EnvVar) bool { return env.GetName() == name && env.GetValue() == value })
}

// compileEnvironment resolves the admitted environment to literals. The native
// DTO treats values literally, so Kubernetes expansions must be resolved
// before admission to this backend.
func compileEnvironment(record *journalRecord, environment []corev1.EnvVar) ([]*pb.EnvVar, error) {
	var compiled []*pb.EnvVar
	seen := map[string]bool{}
	for _, env := range environment {
		switch {
		case env.Name == "" || seen[env.Name] || len(env.Name) > 256 || len(env.Value) > 32768:
			return nil, fmt.Errorf("native environment is invalid")
		case hasKubernetesExpansion(env.Value):
			return nil, fmt.Errorf("native environment expansion for %s is unsupported", env.Name)
		case slices.Contains(unsupportedEnvironment, env.Name):
			return nil, fmt.Errorf("native runtime environment %s is unsupported", env.Name)
		case slices.Contains(egressTrustEnvironment, env.Name):
			return nil, fmt.Errorf("native runtime environment %s conflicts with egress gateway trust", env.Name)
		case env.Name == "ORKA_ACP_LISTEN_ADDRESS" && (env.Value != ":80" || env.ValueFrom != nil):
			return nil, fmt.Errorf("native runtime listener must be literal :80")
		}
		seen[env.Name] = true
		value, err := compileEnvValue(record, env)
		if err != nil {
			return nil, err
		}
		compiled = append(compiled, &pb.EnvVar{Name: env.Name, Value: value})
	}
	intercepts := egressInterceptsTLS(record)
	if intercepts {
		for _, name := range egressTrustEnvironment {
			value := egressTrustMountPath + "/" + egressTrustFile
			if name == "SSL_CERT_DIR" {
				value = egressTrustMountPath
			}
			compiled = append(compiled, &pb.EnvVar{Name: name, Value: value})
		}
	}
	if len(compiled) <= maxNativeEnvironment {
		return compiled, nil
	}
	if intercepts {
		return nil, fmt.Errorf("native environment exceeds the upstream limit of %d with the egress trust variables HTTPS interception requires", maxNativeEnvironment)
	}
	return nil, fmt.Errorf("native environment exceeds upstream limit")
}

// compileEnvValue resolves the downward identity fields a native Actor has.
func compileEnvValue(record *journalRecord, env corev1.EnvVar) (string, error) {
	if env.ValueFrom == nil {
		return env.Value, nil
	}
	field := env.ValueFrom.FieldRef
	if env.Value != "" || field == nil || !reflect.DeepEqual(env.ValueFrom, &corev1.EnvVarSource{FieldRef: field}) {
		return "", fmt.Errorf("native environment must be literal or an admitted identity field")
	}
	if field.APIVersion != "" && field.APIVersion != "v1" {
		return "", fmt.Errorf("native downward field API version is unsupported")
	}
	switch field.FieldPath {
	case "metadata.uid":
		return record.Observation.Identity.InstanceID, nil
	case "metadata.name":
		return record.Actor.Name, nil
	case "metadata.namespace":
		return kit.RuntimeNamespace(record.Request), nil
	default:
		return "", fmt.Errorf("native downward field is unsupported")
	}
}

func validateNativeVolumes(volumes []corev1.Volume, durable bool) error {
	seen := false
	for _, volume := range volumes {
		switch {
		case volume.EmptyDir != nil && volume.EmptyDir.SizeLimit != nil && !volume.EmptyDir.SizeLimit.IsZero():
			return fmt.Errorf("native emptyDir quota for %s is unsupported", volume.Name)
		case volume.EmptyDir != nil:
			return fmt.Errorf("native emptyDir volume %s is unsupported", volume.Name)
		case volume.Name != durableVolumeName || !durable || seen || !reflect.DeepEqual(volume.VolumeSource, corev1.VolumeSource{}):
			return fmt.Errorf("native runtime volume %s is unsupported", volume.Name)
		}
		seen = true
	}
	return nil
}

// maxNativeEnvironment is the upstream bound on one container's environment.
const maxNativeEnvironment = 32

// egressInterceptsTLS reports whether the admitted allowlist contains an HTTPS
// rule, which the gateway terminates with its own CA.
func egressInterceptsTLS(record *journalRecord) bool {
	runtime := record.Request.Runtime
	if runtime == nil || runtime.Egress == nil {
		return false
	}
	return slices.ContainsFunc(runtime.Egress.Rules, func(rule api.RuntimeEgressRule) bool {
		return rule.Protocol == api.RuntimeEgressHTTPS
	})
}

func hasKubernetesExpansion(value string) bool {
	return strings.Contains(value, "$(") || strings.Contains(value, "$$")
}

func nativeBootstrapNonce(env []corev1.EnvVar) (string, error) {
	nonce := ""
	for _, variable := range env {
		if variable.Name != bootstrapNonceEnv {
			continue
		}
		if nonce != "" || variable.Value == "" || variable.ValueFrom != nil || hasKubernetesExpansion(variable.Value) {
			return "", fmt.Errorf("native bootstrap nonce must be a unique nonempty literal")
		}
		nonce = variable.Value
	}
	if nonce == "" {
		return "", fmt.Errorf("native bootstrap nonce must be a unique nonempty literal")
	}
	return nonce, nil
}

func validateNativePodRuntime(pod corev1.PodSpec) error {
	if pod.ActiveDeadlineSeconds != nil {
		return fmt.Errorf("native runtime active deadline is unsupported")
	}
	if pod.TerminationGracePeriodSeconds != nil || pod.DNSPolicy != "" || pod.DNSConfig != nil ||
		pod.ServiceAccountName != "" || pod.DeprecatedServiceAccount != "" ||
		pod.HostNetwork || pod.HostPID || pod.HostIPC || pod.ShareProcessNamespace != nil && *pod.ShareProcessNamespace ||
		pod.Hostname != "" || pod.Subdomain != "" || len(pod.HostAliases) != 0 || pod.HostnameOverride != nil ||
		pod.SetHostnameAsFQDN != nil && *pod.SetHostnameAsFQDN || pod.HostUsers != nil && !*pod.HostUsers ||
		len(pod.ReadinessGates) != 0 || pod.EnableServiceLinks != nil && *pod.EnableServiceLinks {
		return fmt.Errorf("native runtime Pod settings are unsupported")
	}
	return nil
}

func validateNativeContainerRuntime(container corev1.Container) error {
	if len(container.Command) == 0 {
		return fmt.Errorf("native supervisor requires an explicit command")
	}
	if slices.ContainsFunc(slices.Concat(container.Command, container.Args), hasKubernetesExpansion) {
		return fmt.Errorf("native command/argument expansion is unsupported")
	}
	if container.WorkingDir != "" && (!path.IsAbs(container.WorkingDir) || strings.ContainsRune(container.WorkingDir, 0)) {
		return fmt.Errorf("native working directory must be an absolute path")
	}
	if container.StartupProbe != nil || container.ReadinessProbe != nil || container.LivenessProbe != nil {
		return fmt.Errorf("native runtime Kubernetes probes are unsupported")
	}
	if container.Lifecycle != nil || container.Stdin || container.StdinOnce || container.TTY ||
		len(container.ResizePolicy) != 0 || container.RestartPolicy != nil || len(container.RestartPolicyRules) != 0 ||
		len(container.VolumeDevices) != 0 || container.TerminationMessagePath != "" || container.TerminationMessagePolicy != "" {
		return fmt.Errorf("native runtime container settings are unsupported")
	}
	if container.ImagePullPolicy != "" && container.ImagePullPolicy != corev1.PullIfNotPresent {
		return fmt.Errorf("native runtime image pull policy is unsupported")
	}
	for _, port := range container.Ports {
		if port.ContainerPort != 80 || port.Protocol != "" && port.Protocol != corev1.ProtocolTCP {
			return fmt.Errorf("native runtime container ports must use TCP 80")
		}
	}
	return nil
}

// Runtime Pod placement cannot be translated to the native Actor scheduler.
// Its exact operator WorkerPool has a separately pinned scheduling contract.
func validateNativeScheduling(pod corev1.PodSpec) error {
	if len(pod.NodeSelector) != 0 || pod.NodeName != "" || pod.Affinity != nil || len(pod.Tolerations) != 0 || pod.SchedulerName != "" ||
		pod.PriorityClassName != "" || pod.Priority != nil || pod.PreemptionPolicy != nil || pod.RuntimeClassName != nil ||
		len(pod.Overhead) != 0 || len(pod.TopologySpreadConstraints) != 0 || len(pod.SchedulingGates) != 0 || pod.SchedulingGroup != nil ||
		len(pod.ResourceClaims) != 0 || pod.Resources != nil || pod.OS != nil || len(pod.EvictionResponders) != 0 {
		return fmt.Errorf("native runtime Pod scheduling constraints are unsupported")
	}
	for _, container := range pod.Containers {
		if len(container.Resources.Claims) != 0 {
			return fmt.Errorf("native runtime resource claims are unsupported")
		}
		for _, port := range container.Ports {
			if port.HostPort != 0 || port.HostIP != "" {
				return fmt.Errorf("native runtime host port placement is unsupported")
			}
		}
	}
	return nil
}

// The pinned OCI builder always starts as UID/GID 0 and exposes only capability
// changes. Accept explicit constraints matching those defaults, and reject any
// other supplied setting instead of silently discarding it.
func compileSecurityContext(podContext *corev1.PodSecurityContext, containerContext *corev1.SecurityContext) (*pb.SecurityContext, error) {
	pod, container := *cmp.Or(podContext, &corev1.PodSecurityContext{}), *cmp.Or(containerContext, &corev1.SecurityContext{})
	// An omitted Kubernetes identity can select the image USER, which cannot be
	// honored here.
	if cmp.Or(container.RunAsUser, pod.RunAsUser) == nil || cmp.Or(container.RunAsGroup, pod.RunAsGroup) == nil {
		return nil, fmt.Errorf("native process requires explicit effective UID/GID 0")
	}
	for _, id := range []*int64{pod.RunAsUser, pod.RunAsGroup, container.RunAsUser, container.RunAsGroup} {
		if id != nil && *id != 0 {
			return nil, fmt.Errorf("native process requires UID/GID 0")
		}
	}
	for _, denied := range []*bool{pod.RunAsNonRoot, container.RunAsNonRoot, container.Privileged, container.ReadOnlyRootFilesystem} {
		if denied != nil && *denied {
			return nil, fmt.Errorf("native process cannot require non-root, privilege or a read-only root filesystem")
		}
	}
	capabilities := container.Capabilities
	pod.RunAsUser, pod.RunAsGroup, pod.RunAsNonRoot = nil, nil, nil
	container.RunAsUser, container.RunAsGroup, container.RunAsNonRoot = nil, nil, nil
	container.Privileged, container.ReadOnlyRootFilesystem, container.Capabilities = nil, nil, nil
	if !reflect.DeepEqual(pod, corev1.PodSecurityContext{}) || !reflect.DeepEqual(container, corev1.SecurityContext{}) {
		return nil, fmt.Errorf("native security context contains unsupported settings")
	}
	if capabilities == nil {
		return nil, nil
	}
	add, err := compileCapabilities(capabilities.Add, false)
	if err != nil {
		return nil, err
	}
	drop, err := compileCapabilities(capabilities.Drop, true)
	if err != nil {
		return nil, err
	}
	return &pb.SecurityContext{Capabilities: &pb.Capabilities{Add: add, Drop: drop}}, nil
}

func compileCapabilities(values []corev1.Capability, allowAll bool) ([]string, error) {
	if len(values) > 64 {
		return nil, fmt.Errorf("native capabilities exceed the upstream limit")
	}
	var out []string
	for _, capability := range values {
		name := string(capability)
		if name == "ALL" && !allowAll || len(name) > 63 || strings.HasPrefix(name, "CAP_") || !nativeCapabilityName.MatchString(name) || slices.Contains(out, name) {
			return nil, fmt.Errorf("native capability %s is unsupported", name)
		}
		out = append(out, name)
	}
	return out, nil
}

var nativeCapabilityName = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)

// compileResources sizes the whole Actor. The admitted container limits
// override the operator template's; both CPU and memory must end positive and
// exactly representable, because the native scheduler books them against a
// worker sized for exactly this Actor.
func compileResources(base *pb.ResourceRequirements, requirements corev1.ResourceRequirements) (*pb.ResourceRequirements, error) {
	for name, quantity := range requirements.Requests {
		// The native scheduler reserves the full Actor limit. This covers a
		// smaller request without inventing an unadmitted maximum for request-
		// only resources, which the pinned backend cannot represent.
		limit, bounded := requirements.Limits[name]
		switch {
		case name != corev1.ResourceCPU && name != corev1.ResourceMemory:
			return nil, fmt.Errorf("native resource request %s is unsupported", name)
		case quantity.Sign() < 0:
			return nil, fmt.Errorf("native resource request must not be negative")
		case !quantity.IsZero() && (!bounded || limit.Cmp(quantity) < 0):
			return nil, fmt.Errorf("native resource request %s requires an admitted limit at least as large", name)
		}
	}
	limits := &pb.Resources{CpuMillicores: base.GetLimits().GetCpuMillicores(), MemoryBytes: base.GetLimits().GetMemoryBytes()}
	for name, quantity := range requirements.Limits {
		if quantity.Sign() <= 0 {
			return nil, fmt.Errorf("native resource must be positive")
		}
		switch name {
		case corev1.ResourceCPU:
			millicores := quantity.MilliValue()
			if resource.NewMilliQuantity(millicores, resource.DecimalSI).Cmp(quantity) != 0 {
				return nil, fmt.Errorf("native CPU limit must be a whole number of millicores")
			}
			limits.CpuMillicores = millicores
		case corev1.ResourceMemory:
			// Value rounds up, so an exact integral byte count is the only
			// value that compares equal; fractional or overflowing limits fail.
			bytes := quantity.Value()
			if resource.NewQuantity(bytes, resource.BinarySI).Cmp(quantity) != 0 {
				return nil, fmt.Errorf("native memory limit must be a whole number of bytes")
			}
			limits.MemoryBytes = bytes
		default:
			return nil, fmt.Errorf("native resource %s is unsupported", name)
		}
	}
	if limits.CpuMillicores <= 0 || limits.CpuMillicores > maxNativeCPUMillicores || limits.MemoryBytes <= 0 || limits.MemoryBytes > math.MaxInt64-gvisorReservedMemoryBytes {
		return nil, fmt.Errorf("native Actor requires positive CPU and memory limits from the admitted runtime or the operator template")
	}
	return &pb.ResourceRequirements{Limits: limits}, nil
}

func (d *Lifecycle) verifyPlacement(ctx context.Context, record *journalRecord) error {
	pool := poolObject()
	if err := d.Client.Get(ctx, client.ObjectKey{Namespace: record.Placement.Namespace, Name: record.Placement.Name}, pool); err != nil {
		return err
	}
	if pool.GetUID() != record.Placement.UID || pool.GetDeletionTimestamp() != nil || len(record.SourceSelector) == 0 {
		return sdk.ErrStaleIdentity
	}
	for key, value := range record.SourceSelector {
		if key == workerAllocationLabel || key == workerInstanceLabel || pool.GetLabels()[key] != value {
			return sdk.ErrStaleIdentity
		}
	}
	return nil
}

// rotatedEnvironment changes with every bootstrap and never affects retained
// data.
var rotatedEnvironment = []string{
	"ORKA_ACP_POD_UID", "ORKA_ACP_POD_NAME", "ORKA_ACP_CREDENTIAL_BOOTSTRAP_NONCE", "ORKA_ACP_CREDENTIAL_BOOTSTRAP_PUBLIC_KEY",
	"ORKA_ACP_RUNTIME_POOL_UID", "ORKA_ACP_RUNTIME_POOL_GENERATION", "ORKA_ACP_CONTROLLER_EPOCH", "ORKA_ACP_PROVIDER_TOKEN_GENERATION",
}

func compatibleRestore(previous, next *pb.ActorTemplate) bool {
	return proto.Equal(restoreShape(previous), restoreShape(next))
}

func restoreShape(template *pb.ActorTemplate) *pb.ActorTemplate {
	out := proto.CloneOf(template)
	out.Metadata, out.Status = nil, nil
	delete(out.GetWorkerSelector().GetMatchLabels(), workerAllocationLabel)
	delete(out.GetWorkerSelector().GetMatchLabels(), workerInstanceLabel)
	for _, container := range out.GetContainers() {
		for _, env := range container.GetEnv() {
			if slices.Contains(rotatedEnvironment, env.GetName()) {
				env.Value = ""
			}
		}
	}
	return out
}
