package cockroachdb

import (
	"strings"
	"testing"
)

// An invalid x-force-lock value must be rejected by Open instead of
// silently disabling force lock.
func TestOpenRejectsInvalidForceLock(t *testing.T) {
	d := &CockroachDb{}
	_, err := d.Open("cockroach://localhost:1/db?x-force-lock=treu")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "x-force-lock") {
		t.Errorf("expected error naming x-force-lock, got %v", err)
	}
}
