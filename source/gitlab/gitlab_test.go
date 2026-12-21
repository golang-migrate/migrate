package gitlab

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	st "github.com/golang-migrate/migrate/v4/source/testing"
	"github.com/xanzy/go-gitlab"
)

var GitlabTestSecret = "" // username:token

func init() {
	secrets, err := os.ReadFile(".gitlab_test_secrets")
	if err == nil {
		GitlabTestSecret = string(bytes.TrimSpace(secrets)[:])
	}
}

func TestOpenIgnoresDirectories(t *testing.T) {
	for _, directory := range []string{"", "0_archive.up.sql", "1_archive.up.sql", "1_archive.down.sql"} {
		t.Run(directory, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/v4/projects/123/repository/tree":
					if r.URL.Query().Get("path") != "migrations" || r.URL.Query().Get("ref") != "main" {
						t.Errorf("unexpected tree query: %s", r.URL.RawQuery)
					}
					nodes := []*gitlab.TreeNode{
						{Name: "1_init.up.sql", Type: "blob", Path: "migrations/1_init.up.sql"},
						{Name: "1_init.down.sql", Type: "blob", Path: "migrations/1_init.down.sql"},
					}
					if directory != "" {
						nodes = append([]*gitlab.TreeNode{{Name: directory, Type: "tree", Path: "migrations/" + directory}}, nodes...)
					}
					if err := json.NewEncoder(w).Encode(nodes); err != nil {
						t.Error(err)
					}
				case "/api/v4/projects/123/repository/files/migrations/1_init.up.sql",
					"/api/v4/projects/123/repository/files/migrations/1_init.down.sql":
					if err := json.NewEncoder(w).Encode(map[string]string{"content": base64.StdEncoding.EncodeToString([]byte("SELECT 1;"))}); err != nil {
						t.Error(err)
					}
				default:
					t.Errorf("unexpected request: %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			// Open uses go-gitlab's default HTTP client. Trust only this test server.
			previousClient := http.DefaultClient
			http.DefaultClient = server.Client()
			defer func() { http.DefaultClient = previousClient }()

			driver, err := (&Gitlab{}).Open("gitlab://user:token@" + strings.TrimPrefix(server.URL, "https://") + "/123/migrations#main")
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := driver.Close(); err != nil {
					t.Error(err)
				}
			}()
			if version, err := driver.First(); err != nil || version != 1 {
				t.Fatalf("First() = %d, %v; want 1, nil", version, err)
			}
			for _, read := range []func(uint) (io.ReadCloser, string, error){driver.ReadUp, driver.ReadDown} {
				reader, identifier, err := read(1)
				if err != nil {
					t.Fatal(err)
				}
				content, err := io.ReadAll(reader)
				if closeErr := reader.Close(); closeErr != nil {
					t.Error(closeErr)
				}
				if err != nil || identifier != "init" || string(content) != "SELECT 1;" {
					t.Fatalf("read migration = %q, %q, %v", content, identifier, err)
				}
			}
		})
	}
}

func Test(t *testing.T) {
	if len(GitlabTestSecret) == 0 {
		t.Skip("test requires .gitlab_test_secrets")
	}

	g := &Gitlab{}
	d, err := g.Open("gitlab://" + GitlabTestSecret + "@gitlab.com/11197284/migrations")
	if err != nil {
		t.Fatal(err)
	}

	st.Test(t, d)
}
