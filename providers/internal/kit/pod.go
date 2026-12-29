// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kit

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PodSpecsMatch compares a realized Pod with its admitted template. Only
// fields populated by API defaulting, admission or scheduling are normalized;
// every container, volume, security and network field stays fail-closed.
func PodSpecsMatch(expected, actual corev1.PodSpec) bool {
	want, got := normalizePodSpec(expected), normalizePodSpec(actual)
	got.Tolerations = stripDefaultTolerations(want.Tolerations, got.Tolerations)
	// Scheduling and priority/runtime-class admission fill omitted values.
	// Explicit template fields remain part of the frozen intent.
	if want.NodeName == "" {
		got.NodeName = ""
	}
	if want.Overhead == nil {
		got.Overhead = nil
	}
	if want.Priority == nil {
		got.Priority = nil
	}
	if want.PreemptionPolicy == nil {
		got.PreemptionPolicy = nil
	}
	if want.PriorityClassName == "" {
		got.PriorityClassName = ""
	}
	return apiequality.Semantic.DeepEqual(want, got)
}

// RestartedContainer reports a process that restarted within its Pod.
func RestartedContainer(pod *corev1.Pod) bool {
	return slices.ContainsFunc(slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses), func(status corev1.ContainerStatus) bool {
		return status.RestartCount > 0
	})
}

// ValidateTemplateMetadata rejects template metadata a realized Pod would
// silently lose: providers carry only namespace, labels and annotations.
func ValidateTemplateMetadata(metadata metav1.ObjectMeta) error {
	metadata.Namespace, metadata.Labels, metadata.Annotations = "", nil, nil
	if !apiequality.Semantic.DeepEqual(metadata, metav1.ObjectMeta{}) {
		return fmt.Errorf("runtime template metadata supports only namespace, labels, and annotations")
	}
	return nil
}

// normalizePodSpec makes documented API defaults explicit on a copy.
func normalizePodSpec(in corev1.PodSpec) corev1.PodSpec {
	spec := *in.DeepCopy()
	spec.DNSPolicy = cmp.Or(spec.DNSPolicy, corev1.DNSClusterFirst)
	spec.RestartPolicy = cmp.Or(spec.RestartPolicy, corev1.RestartPolicyAlways)
	spec.SchedulerName = cmp.Or(spec.SchedulerName, corev1.DefaultSchedulerName)
	spec.SecurityContext = cmp.Or(spec.SecurityContext, &corev1.PodSecurityContext{})
	spec.TerminationGracePeriodSeconds = cmp.Or(spec.TerminationGracePeriodSeconds, new(int64(corev1.DefaultTerminationGracePeriodSeconds)))
	spec.EnableServiceLinks = cmp.Or(spec.EnableServiceLinks, new(corev1.DefaultEnableServiceLinks))
	// Pod defaulting gives the canonical account precedence over its deprecated
	// alias, then admission defaults an omitted one.
	spec.ServiceAccountName = cmp.Or(spec.ServiceAccountName, spec.DeprecatedServiceAccount, "default")
	spec.DeprecatedServiceAccount = spec.ServiceAccountName
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range containers {
			normalizeContainer(&containers[i])
		}
	}
	for i := range spec.Volumes {
		if source := spec.Volumes[i].DownwardAPI; source != nil {
			source.DefaultMode = cmp.Or(source.DefaultMode, new(corev1.DownwardAPIVolumeSourceDefaultMode))
			normalizeDownwardItems(source.Items)
		}
		if source := spec.Volumes[i].Projected; source != nil {
			source.DefaultMode = cmp.Or(source.DefaultMode, new(corev1.ProjectedVolumeSourceDefaultMode))
			for _, projection := range source.Sources {
				if projection.DownwardAPI != nil {
					normalizeDownwardItems(projection.DownwardAPI.Items)
				}
			}
		}
	}
	return spec
}

func normalizeDownwardItems(items []corev1.DownwardAPIVolumeFile) {
	for i := range items {
		normalizeFieldRef(items[i].FieldRef)
	}
}

func normalizeFieldRef(ref *corev1.ObjectFieldSelector) {
	if ref != nil {
		ref.APIVersion = cmp.Or(ref.APIVersion, "v1")
	}
}

func normalizeContainer(container *corev1.Container) {
	// Kubernetes retains an explicit latest tag even beside a digest. Admitted
	// images are digest-pinned, so an omitted tag stays IfNotPresent.
	pull := corev1.PullIfNotPresent
	if image, _, _ := strings.Cut(container.Image, "@"); strings.HasSuffix(image, ":latest") {
		pull = corev1.PullAlways
	}
	container.ImagePullPolicy = cmp.Or(container.ImagePullPolicy, pull)
	container.TerminationMessagePath = cmp.Or(container.TerminationMessagePath, corev1.TerminationMessagePathDefault)
	container.TerminationMessagePolicy = cmp.Or(container.TerminationMessagePolicy, corev1.TerminationMessageReadFile)
	for i := range container.Ports {
		container.Ports[i].Protocol = cmp.Or(container.Ports[i].Protocol, corev1.ProtocolTCP)
	}
	for _, env := range container.Env {
		if env.ValueFrom != nil {
			normalizeFieldRef(env.ValueFrom.FieldRef)
		}
	}
	for _, probe := range []*corev1.Probe{container.LivenessProbe, container.ReadinessProbe, container.StartupProbe} {
		normalizeProbe(probe)
	}
	if container.Lifecycle != nil {
		for _, handler := range []*corev1.LifecycleHandler{container.Lifecycle.PostStart, container.Lifecycle.PreStop} {
			if handler != nil {
				normalizeHTTPGet(handler.HTTPGet)
			}
		}
	}
}

// Match Kubernetes v1.37 core/v1 probe and action defaults on both copies;
// explicit thresholds and handlers remain part of the admitted template.
func normalizeProbe(probe *corev1.Probe) {
	if probe == nil {
		return
	}
	probe.TimeoutSeconds = cmp.Or(probe.TimeoutSeconds, 1)
	probe.PeriodSeconds = cmp.Or(probe.PeriodSeconds, 10)
	probe.SuccessThreshold = cmp.Or(probe.SuccessThreshold, 1)
	probe.FailureThreshold = cmp.Or(probe.FailureThreshold, 3)
	normalizeHTTPGet(probe.HTTPGet)
	if probe.GRPC != nil {
		probe.GRPC.Service = cmp.Or(probe.GRPC.Service, new(string))
	}
}

func normalizeHTTPGet(action *corev1.HTTPGetAction) {
	if action == nil {
		return
	}
	action.Path = cmp.Or(action.Path, "/")
	action.Scheme = cmp.Or(action.Scheme, corev1.URISchemeHTTP)
	// Nil means HTTP/1.1 even when H2CContainerProbe is disabled. When the
	// gate is enabled, Pod defaulting also writes this value explicitly.
	action.Protocol = cmp.Or(action.Protocol, new(corev1.HTTPProtocolHTTP1))
}

// stripDefaultTolerations removes the 300-second NoExecute tolerations
// DefaultTolerationSeconds injects when no declared toleration covers that key
// and effect. A frozen toleration for the same taint stays exact.
func stripDefaultTolerations(expected, actual []corev1.Toleration) []corev1.Toleration {
	declared := func(key string) bool {
		return slices.ContainsFunc(expected, func(frozen corev1.Toleration) bool {
			return (frozen.Key == key || frozen.Key == "") && (frozen.Effect == corev1.TaintEffectNoExecute || frozen.Effect == "")
		})
	}
	return slices.DeleteFunc(actual, func(toleration corev1.Toleration) bool {
		injected := corev1.Toleration{Key: toleration.Key, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: new(int64(300))}
		return (toleration.Key == corev1.TaintNodeNotReady || toleration.Key == corev1.TaintNodeUnreachable) &&
			apiequality.Semantic.DeepEqual(toleration, injected) && !declared(toleration.Key)
	})
}
