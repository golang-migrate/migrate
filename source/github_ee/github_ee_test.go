package github_ee

import (
	"errors"
	"net/http"
	"net/http/httptest"
	nurl "net/url"
	"sync/atomic"
	"testing"

	"github.com/golang-migrate/migrate/v4/source"
	gh "github.com/golang-migrate/migrate/v4/source/github"
)

func Test(t *testing.T) {
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/repos/mattes/migrate_test_tmp/contents/test" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		if ref := r.URL.Query().Get("ref"); ref != "452b8003e7" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)

		_, err := w.Write([]byte("[]"))
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
	}))
	defer ts.Close()

	u, err := nurl.Parse(ts.URL)
	if err != nil {
		t.Fatal(err)
	}

	g := &GithubEE{}
	_, err = g.Open("github-ee://foo:bar@" + u.Host + "/mattes/migrate_test_tmp/test?verify-tls=false#452b8003e7")

	if err != nil {
		t.Fatal(err)
	}
}

func TestOpenRejectsMissingRepository(t *testing.T) {
	var requests atomic.Int32
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "unexpected repository request", http.StatusInternalServerError)
	}))
	defer ts.Close()
	u, err := nurl.Parse(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, repoPath := range []string{"", "/", "/owner", "/owner/", "/owner//migrations"} {
		t.Run(repoPath, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("Open() panicked: %v", r)
				}
			}()
			_, err := source.Open("github-ee://user:password@" + u.Host + repoPath + "?verify-tls=false")
			if !errors.Is(err, gh.ErrInvalidRepo) {
				t.Fatalf("Open() error = %v, want %v", err, gh.ErrInvalidRepo)
			}
		})
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("made %d requests for invalid repository paths", got)
	}
}
