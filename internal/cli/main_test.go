package cli

import (
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestMainDatabaseEnv(t *testing.T) {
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

	const envName = "MIGRATE_TEST_DATABASE_URL"
	const databaseURL = "stub://user:test-password@localhost/database"
	tests := []struct {
		name     string
		value    string
		unset    bool
		args     []string
		wantCode int
		wantText string
	}{
		{name: "environment URL", value: databaseURL, args: []string{"-database-env", envName, "force", "7"}},
		{name: "explicit URL", value: "invalid", args: []string{"-database", databaseURL, "force", "7"}},
		{name: "conflicting flags", value: databaseURL, args: []string{"-database", databaseURL, "-database-env", envName, "force", "7"}, wantCode: 1, wantText: "mutually exclusive"},
		{name: "unset variable", unset: true, args: []string{"-database-env", envName, "force", "7"}, wantCode: 1, wantText: "is not set or is empty"},
		{name: "empty variable", args: []string{"-database-env", envName, "force", "7"}, wantCode: 1, wantText: "is not set or is empty"},
		{name: "no implicit fallback", value: databaseURL, args: []string{"force", "7"}, wantCode: 1, wantText: "URL cannot be empty"},
		{name: "help without variable", unset: true, args: []string{"-database-env", envName, "-help"}, wantText: "-database-env"},
		{name: "help with secret", value: databaseURL, args: []string{"-database-env", envName, "-help"}, wantText: "-database-env"},
		{name: "version without variable", unset: true, args: []string{"-database-env", envName, "-version"}, wantText: "test-version"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("MIGRATE_TEST_CLI", "1")
			t.Setenv(envName, tt.value)
			if tt.unset {
				if err := os.Unsetenv(envName); err != nil {
					t.Fatal(err)
				}
			}
			args := []string{"-test.run=^TestMainDatabaseEnv$", "--", "-path", "."}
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
			if strings.Contains(string(output), "test-password") {
				t.Fatal("CLI output exposed the database password")
			}
		})
	}
}

func TestMainPath(t *testing.T) {
	// Run Main in a subprocess with the arguments after --.
	if os.Getenv("MIGRATE_TEST_PATH") == "1" {
		os.Args = append([]string{"migrate"}, flag.Args()...)
		Main("test-version")
		return
	}

	dir := t.TempDir()
	// A truncated or decoded path can select a different, valid migration.
	migrations := map[string]string{
		"db":              "1_default.up.sql",
		"db#2":            "1_billing.up.sql",
		"db migrations":   "1_users.up.sql",
		"db%20migrations": "1_literal.up.sql",
	}
	if runtime.GOOS != "windows" {
		migrations["db?test"] = "1_test.up.sql"
	}
	for name, file := range migrations {
		path := filepath.Join(dir, name)
		if err := os.Mkdir(path, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, file), nil, 0644); err != nil {
			t.Fatal(err)
		}
	}

	tests := []struct {
		name string
		path string
		args []string
		want string
	}{
		{name: "space", path: "db migrations", want: "1/u users"},
		{name: "fragment", path: "db#2", want: "1/u billing"},
		{name: "query", path: "db?test", want: "1/u test"},
		{name: "percent escape", path: "./db%20migrations", want: "1/u literal"},
		{name: "absolute path", path: filepath.Join(dir, "db#2"), want: "1/u billing"},
		{name: "explicit source", path: "db", args: []string{"-source", "file://./db%20migrations"}, want: "1/u users"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if runtime.GOOS == "windows" && strings.Contains(tt.path, "?") {
				t.Skip("Windows does not allow ? in directory names")
			}
			cmd := exec.Command(os.Args[0], "-test.run=^TestMainPath$", "--", "-path", tt.path)
			cmd.Args = append(cmd.Args, tt.args...)
			cmd.Args = append(cmd.Args, "-database", "stub://", "up")
			cmd.Env = append(os.Environ(), "MIGRATE_TEST_PATH=1")
			cmd.Dir = dir
			output, err := cmd.CombinedOutput()
			if err != nil || !strings.Contains(string(output), tt.want) {
				t.Fatalf("migrate up: %v, output: %s, want %q", err, output, tt.want)
			}
		})
	}
}
