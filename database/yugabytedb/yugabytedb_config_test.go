package yugabytedb

import (
	"strings"
	"testing"
)

// Invalid x- options must be rejected by Open instead of silently
// falling back to the defaults.
func TestOpenRejectsInvalidOptions(t *testing.T) {
	for _, tc := range []struct {
		query string
		param string
	}{
		{"x-force-lock=treu", "x-force-lock"},
		{"x-max-retry-interval=5", "x-max-retry-interval"},
		{"x-max-retry-elapsed-time=soon", "x-max-retry-elapsed-time"},
		{"x-max-retries=ten", "x-max-retries"},
	} {
		d := &YugabyteDB{}
		_, err := d.Open("yugabyte://localhost:1/db?" + tc.query)
		if err == nil {
			t.Errorf("%s: expected error, got nil", tc.query)
		} else if !strings.Contains(err.Error(), tc.param) {
			t.Errorf("%s: expected error naming %s, got %v", tc.query, tc.param, err)
		}
	}
}
