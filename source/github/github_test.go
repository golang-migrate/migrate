package github

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"

	st "github.com/golang-migrate/migrate/v4/source/testing"
	gh "github.com/google/go-github/v39/github"
	"github.com/stretchr/testify/assert"
)

var GithubTestSecret = "" // username:token

func init() {
	secrets, err := os.ReadFile(".github_test_secrets")
	if err == nil {
		GithubTestSecret = string(bytes.TrimSpace(secrets)[:])
	}
}

func Test(t *testing.T) {
	if len(GithubTestSecret) == 0 {
		t.Skip("test requires .github_test_secrets")
	}

	g := &Github{}
	d, err := g.Open("github://" + GithubTestSecret + "@mattes/migrate_test_tmp/test#452b8003e7")
	if err != nil {
		t.Fatal(err)
	}

	st.Test(t, d)
}

func TestDefaultClient(t *testing.T) {
	g := &Github{}
	owner := "golang-migrate"
	repo := "migrate"
	path := "source/github/examples/migrations"

	url := fmt.Sprintf("github://%s/%s/%s", owner, repo, path)
	d, err := g.Open(url)
	if err != nil {
		t.Fatal(err)
	}

	ver, err := d.First()
	if err != nil {
		t.Fatal(err)
	}
	assert.Equal(t, uint(1085649617), ver)

	ver, err = d.Next(ver)
	if err != nil {
		t.Fatal(err)
	}
	assert.Equal(t, uint(1185749658), ver)
}

func TestWithInstanceIgnoresDirectories(t *testing.T) {
	for _, tc := range []struct {
		name         string
		entries      []map[string]string
		wantVersion  uint
		wantNotExist bool
	}{
		{name: "directory before migration", entries: []map[string]string{
			{"name": "0_archive.up.sql", "type": "dir"},
			{"name": "1_init.up.sql", "type": "file"},
		}, wantVersion: 1},
		{name: "directory shares migration version", entries: []map[string]string{
			{"name": "1_archive.up.sql", "type": "dir"},
			{"name": "1_init.up.sql", "type": "file"},
		}, wantVersion: 1},
		{name: "ordinary migrations", entries: []map[string]string{
			{"name": "README.md", "type": "file"},
			{"name": "1_init.up.sql", "type": "file"},
			{"name": "1_init.down.sql", "type": "file"},
		}, wantVersion: 1},
		{name: "only directories", entries: []map[string]string{
			{"name": "1_archive.up.sql", "type": "dir"},
		}, wantNotExist: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/repos/owner/repo/contents/migrations" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(tc.entries); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			client := gh.NewClient(server.Client())
			client.BaseURL, _ = url.Parse(server.URL + "/")
			d, err := WithInstance(client, &Config{Owner: "owner", Repo: "repo", Path: "migrations"})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := d.Close(); err != nil {
					t.Error(err)
				}
			}()
			version, err := d.First()
			if tc.wantNotExist {
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("First() error = %v, want not exist", err)
				}
			} else if err != nil || version != tc.wantVersion {
				t.Fatalf("First() = %d, %v; want %d, nil", version, err, tc.wantVersion)
			}
		})
	}
}
