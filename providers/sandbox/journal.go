// Copyright (c) 2026. MIT License - see LICENSE file for details.

// Package sandbox runs admitted workloads on Agent Sandbox.
package sandbox

import (
	"context"
	"fmt"
	"reflect"
	"strconv"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	profilev1alpha1 "github.com/orka-agents/orka-workspace/providers/sandbox/api/v1alpha1"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	ControllerName            = "sandbox.workspace.orka.ai"
	AdapterVersion            = "0.1.0-dev"
	journalVersion            = "sandbox.workspace.journal.v1"
	ownershipLabel            = "sandbox.workspace.orka.ai/workspace-uid"
	providerLabel             = "sandbox.workspace.orka.ai/provider-uid"
	allocationLabel           = "sandbox.workspace.orka.ai/allocation"
	nativeOperationAnnotation = "sandbox.workspace.orka.ai/operation"
)

type objectReference struct {
	Name         string    `json:"name"`
	UID          types.UID `json:"uid,omitempty"`
	CreateIssued bool      `json:"createIssued,omitempty"`
}

type storageIdentity struct {
	ClaimName  string    `json:"claimName"`
	ClaimUID   types.UID `json:"claimUID"`
	VolumeName string    `json:"volumeName"`
	VolumeUID  types.UID `json:"volumeUID"`
}

type journalRecord struct {
	kit.Record
	Namespace            string                                `json:"namespace"`
	Anchor               objectReference                       `json:"anchor"`
	Template             objectReference                       `json:"template"`
	WarmPool             objectReference                       `json:"warmPool"`
	Claim                objectReference                       `json:"claim"`
	Sandbox              objectReference                       `json:"sandbox"`
	Pod                  *sdk.PodReference                     `json:"pod,omitempty"`
	PreviousPod          *sdk.PodReference                     `json:"previousPod,omitempty"`
	Volume               *profilev1alpha1.SandboxDurableVolume `json:"volume,omitempty"`
	StorageClassUID      types.UID                             `json:"storageClassUID,omitempty"`
	Storage              *storageIdentity                      `json:"storage,omitempty"`
	RetentionResolved    bool                                  `json:"retentionResolved,omitempty"`
	MaxSuspended         *int32                                `json:"maxSuspended,omitempty"`
	RetentionReservation *retentionReservation                 `json:"retentionReservation,omitempty"`
	ResumePrepared       bool                                  `json:"resumePrepared,omitempty"`
}

type store = kit.Journal[journalRecord, *journalRecord]

var format = kit.Format[journalRecord, *journalRecord]{
	Controller: ControllerName,
	Name:       "sandbox",
	Version:    journalVersion,
	Identity: func(key sdk.AllocationKey) string {
		return key.Namespace + "\x00" + key.Name + "\x00" + string(key.WorkspaceUID) + "\x00" + string(key.ProviderUID)
	},
	Labels:      labels,
	Selector:    selector,
	Marker:      func(cm *corev1.ConfigMap, _ *journalRecord) string { return kit.UIDMarker(cm) },
	MarkedReads: true,
	Issued:      func(record *journalRecord) bool { return record.Anchor.CreateIssued },
	Validate:    validateJournalRecord,
	Evidence:    proveNoAnchor,
}

func journals(c client.Client) store { return store{Client: c, Format: format} }

func selector(key sdk.AllocationKey) map[string]string {
	return map[string]string{ownershipLabel: string(key.WorkspaceUID), providerLabel: string(key.ProviderUID)}
}

func labels(record *journalRecord) map[string]string {
	out := selector(record.Request.Key)
	out[allocationLabel] = record.Observation.Identity.AllocationID
	return out
}

func validateJournalRecord(record *journalRecord) error {
	if err := record.Request.Validate(); err != nil {
		return fmt.Errorf("invalid journal request: %w", err)
	}
	if record.Request.Runtime == nil {
		return fmt.Errorf("journal request has no runtime")
	}
	if record.Volume != nil {
		volume, err := (&profilev1alpha1.SandboxSuspendPolicy{Mode: profilev1alpha1.SandboxSuspendModeDataOnly, Volume: *record.Volume}).ResolveVolume()
		if err != nil {
			return fmt.Errorf("invalid journal durable volume: %w", err)
		}
		if volume.StorageClassName == "" || record.StorageClassUID == "" || !reflect.DeepEqual(volume, *record.Volume) {
			return fmt.Errorf("journal durable volume is not a normalized pinned volume: %w", sdk.ErrStaleIdentity)
		}
	}
	reservation := record.RetentionReservation
	if record.MaxSuspended != nil && *record.MaxSuspended < 0 ||
		reservation != nil && (record.MaxSuspended == nil || reservation.LedgerUID == "" || reservation.Sequence <= 0 || reservation.Sequence > record.Request.Sequence) {
		return sdk.ErrStaleIdentity
	}
	return nil
}

// proveNoAnchor finds a native anchor created before the first status
// publication, which outlives a lost journal.
func proveNoAnchor(ctx context.Context, c client.Client, workspace *api.ExecutionWorkspace, journal string) error {
	anchors := &corev1.ConfigMapList{}
	if err := c.List(ctx, anchors, client.MatchingLabels(selector(kit.KeyOf(workspace)))); err != nil {
		return err
	}
	for _, anchor := range anchors.Items {
		if anchor.Data["journalName"] == journal {
			return fmt.Errorf("allocation journal is missing while native ownership anchor remains")
		}
	}
	return nil
}

func newRecord(request sdk.WorkloadRequest) *journalRecord {
	id := "sb-" + kit.RandomID()
	return &journalRecord{
		Record: kit.NewRecord(journalVersion, request, id, id+"-1"), Namespace: kit.RuntimeNamespace(request),
		Anchor: objectReference{Name: id + "-owner"}, Template: objectReference{Name: id + "-template"},
		WarmPool: objectReference{Name: id + "-warm"}, Claim: objectReference{Name: id},
	}
}

// operationMarker stamps the native Sandbox with the journaled intent.
func operationMarker(record *journalRecord) string {
	return strconv.FormatInt(record.Request.Sequence, 10) + ":" + string(record.Operation)
}

func (r *journalRecord) key(name string) types.NamespacedName {
	return types.NamespacedName{Namespace: r.Namespace, Name: name}
}

// RetainsData holds for every record with a durable volume.
func (r *journalRecord) RetainsData() bool { return r.Volume != nil }

// claimName is the PVC upstream derives from the durable volume and Sandbox.
func (r *journalRecord) claimName() string { return durableVolumeName + "-" + r.Claim.Name }

// sandboxReference names the Sandbox upstream creates for the claim, even
// before its lifetime was recorded.
func (r *journalRecord) sandboxReference() objectReference {
	return objectReference{Name: r.Claim.Name, UID: r.Sandbox.UID}
}

// Lifecycle uses an uncached client. Every native mutation follows durable
// intent, and all identity records survive until workspace finalization.
type Lifecycle struct {
	store
	kit.NoLiveEffects
}

var _ kit.Driver = (*Lifecycle)(nil)

// New returns a lifecycle over a durable store.
func New(c client.Client) *Lifecycle { return &Lifecycle{store: journals(c)} }
