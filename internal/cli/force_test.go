package cli

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestMainForceNilVersion(t *testing.T) {
	// Main calls os.Exit, so exercise it in a subprocess of the test binary.
	if os.Getenv("MIGRATE_TEST_CLI") == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{"migrate"}, os.Args[i+1:]...)
				Main("test-version")
				return
			}
		}
		t.Fatal("missing CLI arguments")
	}

	tests := []struct {
		name     string
		args     []string
		wantCode int
		wantText string
	}{
		{name: "nil version", args: []string{"force", "-1"}},
		{name: "nil version after --", args: []string{"force", "--", "-1"}},
		{name: "positive version", args: []string{"force", "7"}},
		{name: "version below nil version", args: []string{"force", "-2"}, wantCode: 1, wantText: "argument V must be >= -1"},
		{name: "unknown flag", args: []string{"force", "-x"}, wantCode: 2, wantText: "flag provided but not defined: -x"},
		{name: "help", args: []string{"force", "-help"}, wantText: "Set version V"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("MIGRATE_TEST_CLI", "1")
			args := []string{"-test.run=^TestMainForceNilVersion$", "--", "-path", ".", "-database", "stub://"}
			cmd := exec.Command(os.Args[0], append(args, tt.args...)...)
			cmd.Dir = t.TempDir()
			output, err := cmd.CombinedOutput()
			code := 0
			if err != nil {
				if exitErr, ok := err.(*exec.ExitError); ok {
					code = exitErr.ExitCode()
				} else {
					t.Fatal(err)
				}
			}
			if code != tt.wantCode || !strings.Contains(string(output), tt.wantText) {
				t.Fatalf("exit %d, want %d; output: %s; want text %q", code, tt.wantCode, output, tt.wantText)
			}
		})
	}
}
