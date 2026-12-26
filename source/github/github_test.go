package github

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"

	st "github.com/golang-migrate/migrate/v4/source/testing"
	"github.com/google/go-github/v39/github"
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

func TestReadFailedDownload(t *testing.T) {
	for _, status := range []int{http.StatusBadGateway, http.StatusServiceUnavailable} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/raw/") {
				w.WriteHeader(status)
				return
			}
			err := json.NewEncoder(w).Encode([]map[string]string{
				{"type": "file", "name": "1_a.up.sql", "download_url": "http://" + r.Host + "/raw/1_a.up.sql"},
				{"type": "file", "name": "1_a.down.sql", "download_url": "http://" + r.Host + "/raw/1_a.down.sql"},
			})
			assert.NoError(t, err)
		}))

		client := github.NewClient(nil)
		client.BaseURL, _ = url.Parse(server.URL + "/")
		d, err := WithInstance(client, &Config{Owner: "acme", Repo: "shop", Path: "migrations"})
		assert.NoError(t, err)

		r, _, err := d.ReadUp(1)
		assert.Error(t, err)
		assert.Nil(t, r)
		assert.Contains(t, fmt.Sprint(err), "1_a.up.sql")

		r, _, err = d.ReadDown(1)
		assert.Error(t, err)
		assert.Nil(t, r)
		assert.Contains(t, fmt.Sprint(err), "1_a.down.sql")
		server.Close()
	}
}
