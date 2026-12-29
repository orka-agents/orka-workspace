package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const retentionDataKey = "retention.json"
const retentionVersion = "sandbox.workspace.retention.v1"
const retentionClassLabel = "sandbox.workspace.orka.ai/class-uid"

var errRetentionFull = errors.New("Sandbox class suspended workspace capacity is full")

type retentionReservation struct {
	LedgerUID types.UID `json:"ledgerUID"`
	Sequence  int64     `json:"sequence"`
}

type retentionOccupant struct {
	JournalName  string    `json:"journalName"`
	JournalUID   types.UID `json:"journalUID"`
	AllocationID string    `json:"allocationID"`
	Sequence     int64     `json:"sequence"`
}

// sameHolder ignores the sequence, which advances with each suspension.
func (o retentionOccupant) sameHolder(other retentionOccupant) bool {
	other.Sequence = o.Sequence
	return o == other
}

type retentionLedger struct {
	Version      string                       `json:"version"`
	Limit        int32                        `json:"limit"`
	Reservations map[string]retentionOccupant `json:"reservations"`
}

// retentionKey scopes the cap to a class UID and workspace namespace, even
// when several classes share a profile or their runtime Pods live in another
// namespace. A slot is reserved before suspension intent and its native
// effects. Uncertain outcomes keep it; only observed running compute or
// completed cleanup releases it.
func retentionKey(record *journalRecord) types.NamespacedName {
	key := record.Request.Key
	return types.NamespacedName{Namespace: key.Namespace, Name: kit.ObjectName("sandbox-retention-", string(key.ProviderUID)+"\x00"+string(record.Request.Runtime.ClassBinding.UID))}
}

func newLedger(record *journalRecord) *corev1.ConfigMap {
	key, class := retentionKey(record), record.Request.Runtime.ClassBinding
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name,
		Labels:          map[string]string{providerLabel: string(record.Request.Key.ProviderUID), retentionClassLabel: string(class.UID)},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: api.GroupVersion.String(), Kind: "ExecutionWorkspaceClass", Name: class.Name, UID: class.UID}}}}
}

func decodeRetention(cm *corev1.ConfigMap, record *journalRecord) (*retentionLedger, error) {
	expected, raw := newLedger(record), cm.Data[retentionDataKey]
	if cm.UID == "" || cm.DeletionTimestamp != nil || !maps.Equal(cm.Labels, expected.Labels) || !reflect.DeepEqual(cm.OwnerReferences, expected.OwnerReferences) || len(cm.Data) != 1 || len(cm.BinaryData) != 0 {
		return nil, sdk.ErrStaleIdentity
	}
	ledger := &retentionLedger{}
	if len(raw) == 0 || len(raw) > kit.MaxJournalBytes || json.Unmarshal([]byte(raw), ledger) != nil {
		return nil, fmt.Errorf("suspended occupancy journal is invalid")
	}
	if ledger.Version != retentionVersion || record.MaxSuspended != nil && ledger.Limit != *record.MaxSuspended || ledger.Reservations == nil || len(ledger.Reservations) > int(ledger.Limit) {
		return nil, sdk.ErrStaleIdentity
	}
	for uid, occupant := range ledger.Reservations {
		if uid == "" || occupant.JournalName == "" || occupant.JournalUID == "" || occupant.AllocationID == "" || occupant.Sequence <= 0 {
			return nil, sdk.ErrStaleIdentity
		}
	}
	return ledger, nil
}

func setRetention(cm *corev1.ConfigMap, ledger *retentionLedger) error {
	data, err := json.Marshal(ledger)
	if err != nil {
		return err
	}
	if len(data) > kit.MaxJournalBytes {
		return fmt.Errorf("suspended occupancy journal exceeds %d bytes", kit.MaxJournalBytes)
	}
	cm.Data = map[string]string{retentionDataKey: string(data)}
	return nil
}

func (d *Lifecycle) updateRetention(ctx context.Context, cm *corev1.ConfigMap, ledger *retentionLedger) error {
	if err := setRetention(cm, ledger); err != nil {
		return err
	}
	return d.Client.Update(ctx, cm)
}

// ledger reads the class's occupancy, nil when none was ever created.
func (d *Lifecycle) ledger(ctx context.Context, record *journalRecord) (*corev1.ConfigMap, *retentionLedger, error) {
	cm := &corev1.ConfigMap{}
	if found, err := kit.Find(ctx, d.Client, retentionKey(record), cm); !found {
		return nil, nil, err
	}
	ledger, err := decodeRetention(cm, record)
	return cm, ledger, err
}

func occupantFor(cm *corev1.ConfigMap, record *journalRecord, sequence int64) retentionOccupant {
	return retentionOccupant{JournalName: cm.Name, JournalUID: cm.UID, AllocationID: record.Observation.Identity.AllocationID, Sequence: sequence}
}

// verifyRetentionScope keeps a lost ledger or an older, unreserved suspended
// journal from resetting the class count. It checks current journals only.
func (d *Lifecycle) verifyRetentionScope(ctx context.Context, record *journalRecord, ledgerCM *corev1.ConfigMap, ledger *retentionLedger) error {
	key := record.Request.Key
	journals := &corev1.ConfigMapList{}
	if err := d.Client.List(ctx, journals, client.InNamespace(key.Namespace), client.MatchingLabels{providerLabel: string(key.ProviderUID)}); err != nil {
		return err
	}
	for i := range journals.Items {
		object := &journals.Items[i]
		if !strings.HasPrefix(object.Name, "sandbox-workspace-") {
			continue
		}
		// Another class's journal, whatever its condition, holds no slot here.
		var scope struct {
			Request sdk.WorkloadRequest `json:"request"`
		}
		if err := json.Unmarshal([]byte(object.Data[kit.JournalDataKey]), &scope); err != nil {
			return fmt.Errorf("cannot account for Sandbox journal %s: %w", object.Name, err)
		}
		if scope.Request.Runtime == nil || scope.Request.Runtime.ClassBinding.UID != record.Request.Runtime.ClassBinding.UID {
			continue
		}
		existing, _, err := d.Decode(object, nil)
		if err != nil {
			return fmt.Errorf("cannot account for Sandbox journal %s: %w", object.Name, err)
		}
		reservation, state := existing.RetentionReservation, existing.Observation.State
		if state == sdk.AllocationDeleted || state == sdk.AllocationReady ||
			existing.Operation != kit.OperationSuspend && reservation == nil {
			continue
		}
		if ledger == nil || reservation == nil || reservation.LedgerUID != ledgerCM.UID || ledger.Reservations[string(existing.Request.Key.WorkspaceUID)] != occupantFor(object, existing, reservation.Sequence) {
			return fmt.Errorf("suspended occupancy journal is missing or incomplete while retained lifecycle evidence remains")
		}
	}
	return nil
}

func (d *Lifecycle) verifySuspendedReservation(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	if record.MaxSuspended == nil || record.Volume == nil {
		return nil
	}
	reservation := record.RetentionReservation
	if reservation == nil || record.Operation == kit.OperationSuspend && reservation.Sequence != record.Request.Sequence {
		return fmt.Errorf("suspended workspace has no exact reserved occupancy identity")
	}
	ledgerCM, ledger, err := d.ledger(ctx, record)
	if err != nil {
		return err
	}
	if ledger == nil || reservation.LedgerUID != ledgerCM.UID || ledger.Reservations[string(record.Request.Key.WorkspaceUID)] != occupantFor(cm, record, reservation.Sequence) {
		return sdk.ErrStaleIdentity
	}
	return nil
}

func (d *Lifecycle) reserveSuspended(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	if record.MaxSuspended == nil {
		return nil
	}
	if *record.MaxSuspended <= 0 {
		return errRetentionFull
	}
	if record.Operation == kit.OperationSuspend {
		return d.verifySuspendedReservation(ctx, cm, record)
	}
	return kit.Retry(func() error {
		ledgerCM, ledger, err := d.ledger(ctx, record)
		if err != nil {
			return err
		}
		if err := d.verifyRetentionScope(ctx, record, ledgerCM, ledger); err != nil {
			return err
		}
		if ledger == nil {
			ledgerCM = newLedger(record)
			ledger = &retentionLedger{Version: retentionVersion, Limit: *record.MaxSuspended, Reservations: map[string]retentionOccupant{}}
			if err := setRetention(ledgerCM, ledger); err != nil {
				return err
			}
			if err := kit.CreateOnce(ctx, d.Client, ledgerCM); err != nil {
				return err
			}
		}
		owner, expected := string(record.Request.Key.WorkspaceUID), occupantFor(cm, record, record.Request.Sequence)
		current, exists := ledger.Reservations[owner]
		if exists && (!current.sameHolder(expected) || current.Sequence > expected.Sequence) {
			return sdk.ErrStaleIdentity
		}
		if !exists && len(ledger.Reservations) >= int(ledger.Limit) {
			return errRetentionFull
		}
		ledger.Reservations[owner] = expected
		if err := d.updateRetention(ctx, ledgerCM, ledger); err != nil {
			return err
		}
		record.RetentionReservation = &retentionReservation{LedgerUID: ledgerCM.UID, Sequence: record.Request.Sequence}
		return nil
	})
}

// releaseSuspended frees this record's slot. Sequence fencing keeps a delayed
// resume release from freeing a newer suspension's slot, and it is safe to
// retry after its response was lost.
func (d *Lifecycle) releaseSuspended(ctx context.Context, cm *corev1.ConfigMap, record *journalRecord) error {
	reservation := record.RetentionReservation
	if reservation == nil {
		if record.Observation.State != sdk.AllocationDeleted {
			return nil
		}
		// A reservation can be lost before its reference reaches the journal.
		// Proven deletion can release that exact entry without inferring one
		// for an older suspended journal.
		reservation = &retentionReservation{Sequence: record.Request.Sequence}
	}
	err := kit.Retry(func() error {
		ledgerCM, ledger, err := d.ledger(ctx, record)
		if err != nil || ledger == nil {
			return err
		}
		if reservation.LedgerUID != "" && ledgerCM.UID != reservation.LedgerUID {
			return sdk.ErrStaleIdentity
		}
		owner, expected := string(record.Request.Key.WorkspaceUID), occupantFor(cm, record, reservation.Sequence)
		current, exists := ledger.Reservations[owner]
		switch {
		case !exists || current.sameHolder(expected) && current.Sequence > expected.Sequence:
			return nil
		case current != expected:
			return sdk.ErrStaleIdentity
		}
		delete(ledger.Reservations, owner)
		return d.updateRetention(ctx, ledgerCM, ledger)
	})
	if err != nil || record.RetentionReservation == nil {
		return err
	}
	record.RetentionReservation = nil
	return d.Save(ctx, cm, record)
}
