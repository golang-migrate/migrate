package source

import "testing"

func ExampleDriver() {
	// see source/stub for an example

	// source/stub/stub.go has the driver implementation
	// source/stub/stub_test.go runs source/testing/test.go:Test
}

type schemeDriver struct{ Driver }

func (d *schemeDriver) Open(string) (Driver, error) {
	return d, nil
}

func TestRegisterMixedCaseScheme(t *testing.T) {
	d := &schemeDriver{}
	Register("CustomSrc", d)
	t.Cleanup(func() {
		driversMu.Lock()
		delete(drivers, "customsrc")
		driversMu.Unlock()
	})

	got, err := Open("CustomSrc://example/migrations")
	if err != nil {
		t.Fatal(err)
	}
	if got != d {
		t.Fatal("expected the registered driver")
	}
}
