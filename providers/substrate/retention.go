package substrate

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	sdk "github.com/orka-agents/orka-workspace/sdk"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const retentionClassLabel = "substrate.workspace.orka.ai/class-uid"

// A bounded provider-owned ConfigMap serializes suspended occupancy. A pending
// capture reserves its slot before any native effect; resume and deletion
// release it. Missing occupied records fail closed rather than reset the quota.
func retentionKey(record *journalRecord) types.NamespacedName {
	key := record.Request.Key
	return types.NamespacedName{Namespace: key.Namespace, Name: kit.ObjectName("substrate-retention-", string(key.ProviderUID)+"\x00"+string(record.Request.Runtime.ClassBinding.UID))}
}

func occupantKey(key sdk.AllocationKey) string { return "workspace-" + string(key.WorkspaceUID) }

// retentionLedger reads the class's occupancy, nil when none was ever created.
func (d *Lifecycle) retentionLedger(ctx context.Context, record *journalRecord) (*corev1.ConfigMap, error) {
	cm := &corev1.ConfigMap{}
	if found, err := kit.Find(ctx, d.Client, retentionKey(record), cm); !found {
		return nil, err
	}
	if cm.Labels[providerLabel] != string(record.Request.Key.ProviderUID) || cm.Labels[retentionClassLabel] != string(record.Request.Runtime.ClassBinding.UID) {
		return nil, sdk.ErrStaleIdentity
	}
	return cm, nil
}

func newRetentionLedger(record *journalRecord, limit string) *corev1.ConfigMap {
	key, class := retentionKey(record), record.Request.Runtime.ClassBinding
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: key.Namespace, Name: key.Name,
		Labels:          map[string]string{providerLabel: string(record.Request.Key.ProviderUID), retentionClassLabel: string(class.UID)},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: api.GroupVersion.String(), Kind: "ExecutionWorkspaceClass", Name: class.Name, UID: class.UID}},
	}, Data: map[string]string{"limit": limit}}
}

func (d *Lifecycle) reserveSuspended(ctx context.Context, record *journalRecord) error {
	if record.MaxSuspended == nil {
		return nil
	}
	limit := strconv.Itoa(int(*record.MaxSuspended))
	owner, journal := occupantKey(record.Request.Key), d.Key(record.Request.Key).Name
	return kit.Retry(func() error {
		cm, err := d.retentionLedger(ctx, record)
		if err != nil {
			return err
		}
		if cm != nil && cm.Data["limit"] != limit {
			return sdk.ErrStaleIdentity
		}
		if cm != nil && cm.Data[owner] == journal {
			return nil
		}
		if cm != nil && record.Operation == kit.OperationSuspend {
			return fmt.Errorf("suspended workspace lost its reserved occupancy identity")
		}
		// Anyone who can write ConfigMaps here can reproduce the ledger. Rescan
		// retained evidence before adding an occupant, so a recreated or edited
		// ledger cannot reset the quota.
		if err := d.verifySuspendedOccupancy(ctx, record, cm); err != nil {
			return err
		}
		if cm == nil {
			cm = newRetentionLedger(record, limit)
			if err := kit.CreateOnce(ctx, d.Client, cm); err != nil {
				return err
			}
		}
		if len(cm.Data)-1 >= int(*record.MaxSuspended) {
			return fmt.Errorf("native class suspended workspace capacity is full")
		}
		cm.Data[owner] = journal
		return d.Client.Update(ctx, cm)
	})
}

// verifySuspendedOccupancy fails closed when retained suspend evidence for the
// record's class is unreadable or absent from the ledger. A nil ledger accepts
// no retained evidence at all.
func (d *Lifecycle) verifySuspendedOccupancy(ctx context.Context, record *journalRecord, ledger *corev1.ConfigMap) error {
	journals := &corev1.ConfigMapList{}
	if err := d.Client.List(ctx, journals, client.InNamespace(record.Request.Key.Namespace), client.MatchingLabels{providerLabel: string(record.Request.Key.ProviderUID)}); err != nil {
		return err
	}
	for i := range journals.Items {
		object := &journals.Items[i]
		if _, journal := object.Data[kit.JournalDataKey]; !journal && !strings.HasPrefix(object.Name, "substrate-workspace-") && !strings.HasPrefix(object.Name, "substrate-history-") {
			continue // Ownership anchors and quota ledgers are not journals.
		}
		existing, historical, err := d.Decode(object, nil)
		if err != nil {
			return fmt.Errorf("cannot account for native journal %q: %w", object.Name, err)
		}
		suspended := existing.Operation == kit.OperationSuspend
		switch {
		case existing.Request.Runtime.ClassBinding.UID != record.Request.Runtime.ClassBinding.UID || existing.Observation.State == sdk.AllocationDeleted:
		case ledger == nil && suspended:
			return errors.New("suspended occupancy journal is missing while retained lifecycle evidence remains")
		case historical || !suspended && !existing.SuspendedReservation:
			// A workspace's current journal owns its occupancy while suspended
			// and until a resumed successor first reaches Ready.
		case ledger == nil || ledger.Data[occupantKey(existing.Request.Key)] != object.Name:
			return fmt.Errorf("suspended occupancy ledger is missing retained workspace %q", existing.Request.Key.Name)
		}
	}
	return nil
}

func (d *Lifecycle) releaseSuspended(ctx context.Context, record *journalRecord) error {
	if record.MaxSuspended == nil {
		return nil
	}
	return kit.Retry(func() error {
		cm, err := d.retentionLedger(ctx, record)
		if err != nil || cm == nil {
			return err
		}
		delete(cm.Data, occupantKey(record.Request.Key))
		return d.Client.Update(ctx, cm)
	})
}
