package migrate

import (
	"errors"
	"testing"
)

func TestMultiErrorNilElement(t *testing.T) {
	m := MultiError{Errs: []error{nil, errors.New("boom"), nil, errors.New("bang")}}
	if got, want := m.Error(), "boom and bang"; got != want {
		t.Fatalf("expected %q, got %q", want, got)
	}
}
