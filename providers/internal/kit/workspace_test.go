// Copyright (c) 2026. MIT License - see LICENSE file for details.

package kit

import (
	"errors"
	"strings"
	"testing"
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
