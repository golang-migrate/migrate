package bitbucket

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"

	"github.com/ktrysmt/go-bitbucket"
	"testing"

	st "github.com/golang-migrate/migrate/v4/source/testing"
)

var BitbucketTestSecret = "" // username:password

func init() {
	secrets, err := os.ReadFile(".bitbucket_test_secrets")
	if err == nil {
		BitbucketTestSecret = string(bytes.TrimSpace(secrets)[:])
	}
}

func Test(t *testing.T) {
	if len(BitbucketTestSecret) == 0 {
		t.Skip("test requires .bitbucket_test_secrets")
	}

	b := &Bitbucket{}

	d, err := b.Open("bitbucket://" + BitbucketTestSecret + "@abhishekbipp/test-migration/migrations/test#master")
	if err != nil {
		t.Fatal(err)
	}

	st.Test(t, d)
}

func TestWithInstanceIgnoresDirectories(t *testing.T) {
	for name, dirs := range map[string][]string{
		"directory before first migration":    {"0_archive.up.sql"},
		"directory duplicates up migration":   {"1_archive.up.sql"},
		"directory duplicates down migration": {"1_archive.down.sql"},
		"only files":                          nil,
	} {
		t.Run(name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/repositories/owner/repo/src/main/migrations/":
					entries := make([]map[string]string, 0, 2+len(dirs))
					entries = append(entries,
						map[string]string{"path": "migrations/1_init.up.sql", "type": "commit_file"},
						map[string]string{"path": "migrations/1_init.down.sql", "type": "commit_file"},
					)
					for _, dir := range dirs {
						entries = append(entries, map[string]string{"path": "migrations/" + dir, "type": "commit_directory"})
					}
					w.Header().Set("Content-Type", "application/json")
					if err := json.NewEncoder(w).Encode(map[string]interface{}{"values": entries}); err != nil {
						t.Error(err)
					}
				case "/repositories/owner/repo/src/main/migrations/1_init.up.sql":
					if _, err := io.WriteString(w, "up migration"); err != nil {
						t.Error(err)
					}
				case "/repositories/owner/repo/src/main/migrations/1_init.down.sql":
					if _, err := io.WriteString(w, "down migration"); err != nil {
						t.Error(err)
					}
				default:
					t.Errorf("unexpected request: %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer ts.Close()
			client := bitbucket.NewBasicAuth("user", "password")
			client.SetApiBaseURL(ts.URL)
			d, err := WithInstance(client, &Config{Owner: "owner", Repo: "repo", Ref: "main", Path: "migrations"})
			if err != nil {
				t.Fatal(err)
			}
			first, err := d.First()
			if err != nil {
				t.Fatal(err)
			}
			if first != 1 {
				t.Fatalf("First() = %d, want 1", first)
			}
			for _, direction := range []struct {
				name string
				read func(uint) (io.ReadCloser, string, error)
			}{{"up", d.ReadUp}, {"down", d.ReadDown}} {
				r, id, err := direction.read(first)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(r)
				closeErr := r.Close()
				if err != nil {
					t.Fatal(err)
				}
				if closeErr != nil {
					t.Fatal(closeErr)
				}
				if id != "init" || string(body) != direction.name+" migration" {
					t.Fatalf("Read%s() = %q,%q", direction.name, id, body)
				}
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
