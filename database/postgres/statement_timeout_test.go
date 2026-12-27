package postgres

import (
	"strings"
	"testing"
)

func TestOpenRejectsNegativeStatementTimeout(t *testing.T) {
	drv, err := (&Postgres{}).Open("postgres://user:pass@localhost:5432/db?sslmode=disable&x-statement-timeout=-1")
	if err == nil {
		if drv != nil {
			if err := drv.Close(); err != nil {
				t.Errorf("close driver: %v", err)
			}
		}
		t.Fatal("expected error for negative x-statement-timeout, got nil")
	}
	if !strings.Contains(err.Error(), "x-statement-timeout") {
		t.Fatalf("expected x-statement-timeout error, got: %v", err)
	}
}
