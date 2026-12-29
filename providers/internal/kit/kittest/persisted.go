// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kittest

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	api "github.com/orka-agents/orka-workspace/api/v1alpha1"
	"github.com/orka-agents/orka-workspace/providers/internal/kit"
	corev1 "k8s.io/api/core/v1"
)

// Persisted requires this provider to keep reading records an earlier release
// wrote, without changing any field it still uses. It returns every ConfigMap
// so the provider can check its own record kinds. Never regenerate the files
// to make a change pass: live clusters hold them.
func Persisted[R any, P kit.RecordPointer[R]](t *testing.T, journals kit.Journal[R, P], file string, retired ...string) []corev1.ConfigMap {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var stored struct {
		ConfigMaps []corev1.ConfigMap       `json:"configMaps"`
		Workspaces []api.ExecutionWorkspace `json:"workspaces"`
	}
	if err := json.Unmarshal(data, &stored); err != nil {
		t.Fatal(err)
	}
	current := 0
	for i := range stored.ConfigMaps {
		cm := &stored.ConfigMaps[i]
		if cm.Data[kit.JournalDataKey] == "" {
			continue
		}
		record, historical, err := journals.Decode(cm, nil)
		if err != nil {
			t.Fatalf("%s is no longer readable: %v", cm.Name, err)
		}
		if !journals.Protected(cm) {
			t.Fatalf("%s is no longer recognized as a journal", cm.Name)
		}
		assertSameFields(t, []byte(cm.Data[kit.JournalDataKey]), record, retired)
		if historical {
			continue
		}
		for j := range stored.Workspaces {
			if workspace := &stored.Workspaces[j]; kit.KeyOf(workspace) == record.Common().Request.Key {
				if err := journals.Marked(workspace, cm, record); err != nil {
					t.Fatalf("%s no longer matches its workspace marker: %v", cm.Name, err)
				}
				current++
			}
		}
	}
	if current == 0 {
		t.Fatal("no current journal was checked")
	}
	return stored.ConfigMaps
}

func assertSameFields(t *testing.T, stored []byte, record any, retired []string) {
	t.Helper()
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	var before, after map[string]any
	if err := json.Unmarshal(stored, &before); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &after); err != nil {
		t.Fatal(err)
	}
	for _, field := range retired {
		delete(before, field)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("persisted record changed:\n%v\n%v", before, after)
	}
}
