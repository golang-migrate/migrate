package github

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"

	st "github.com/golang-migrate/migrate/v4/source/testing"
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

type exampleMigrationsTransport struct{}

func (exampleMigrationsTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	const want = "https://api.github.com/repos/golang-migrate/migrate/contents/source/github/examples/migrations"
	if req.Method != http.MethodGet || req.URL.String() != want || req.Header.Get("Authorization") != "" {
		return nil, fmt.Errorf("expected an unauthenticated GET to %s", want)
	}

	files, err := os.ReadDir("examples/migrations")
	if err != nil {
		return nil, err
	}
	entries := make([]map[string]string, 0, len(files))
	for _, file := range files {
		entries = append(entries, map[string]string{"type": "file", "name": file.Name()})
	}
	body, err := json.Marshal(entries)
	if err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    req,
	}, nil
}

func TestDefaultClient(t *testing.T) {
	// Exercise Open without a token or a dependency on GitHub's anonymous rate limit.
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	http.DefaultTransport = exampleMigrationsTransport{}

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
