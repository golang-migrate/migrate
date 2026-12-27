package mysql

import (
	"strings"
	"testing"
)

func TestOpenRejectsNegativeStatementTimeout(t *testing.T) {
	drv, err := (&Mysql{}).Open("mysql://user:pass@tcp(localhost:3306)/db?x-statement-timeout=-1")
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
