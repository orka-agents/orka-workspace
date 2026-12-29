// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kit

import (
	"context"
	"errors"
	"strings"
	"testing"

	sdk "github.com/orka-agents/orka-workspace/sdk"
)

func TestFailureCauseIsOneBoundedLine(t *testing.T) {
	if got := failureCause(errors.New("first line\n\tsecond   line")); got != "first line second line" {
		t.Fatalf("cause was not collapsed to one line: %q", got)
	}
	got := []rune(failureCause(errors.New(strings.Repeat("é", 2*maxFailureCauseRunes))))
	if len(got) != maxFailureCauseRunes || got[len(got)-1] != '…' {
		t.Fatalf("cause was not bounded to %d runes: %d", maxFailureCauseRunes, len(got))
	}
}

type recordedDriver struct {
	Driver
	record *Record
}

func (d recordedDriver) Recorded(context.Context, sdk.AllocationKey) (*Record, error) {
	return d.record, nil
}

func TestFailureLookupRejectsAnotherInstanceJournal(t *testing.T) {
	record := NewRecord("v1", sdk.WorkloadRequest{Sequence: 1}, "allocation", "instance")
	record.Failure = "lost"
	p := &pass{driver: recordedDriver{record: &record}, observed: record.Observation}
	if p.readFailure(t.Context()); p.err != nil || p.failure != "lost" {
		t.Fatalf("recorded failure = %q, %v", p.failure, p.err)
	}
	p = &pass{driver: recordedDriver{record: &record}, observed: record.Observation}
	p.observed.Identity.InstanceID += "-other"
	if p.readFailure(t.Context()); !errors.Is(p.err, sdk.ErrStaleIdentity) || p.failure != "" {
		t.Fatalf("another instance's journal was trusted: %q, %v", p.failure, p.err)
	}
}

func TestSettledRecordIsNeverLive(t *testing.T) {
	record := NewRecord("v1", sdk.WorkloadRequest{}, "allocation", "instance")
	if !record.Live() {
		t.Fatal("a new record is not live")
	}
	for _, state := range []sdk.AllocationState{sdk.AllocationStopped, sdk.AllocationDeleted} {
		record.Observation.State = state
		if record.Live() {
			t.Fatalf("a %s record would be started again", state)
		}
	}
}
