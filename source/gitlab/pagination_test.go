package gitlab

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/golang-migrate/migrate/v4/source"
	"github.com/xanzy/go-gitlab"
)

func TestReadDirectoryWithoutTotalPages(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("page") {
		case "", "1":
			w.Header().Set("X-Page", "1")
			w.Header().Set("X-Next-Page", "2")
			_, _ = fmt.Fprint(w, `[{"type":"blob","name":"1_first.up.sql"}]`)
		case "2":
			w.Header().Set("X-Page", "2")
			_, _ = fmt.Fprint(w, `[{"type":"blob","name":"2_second.up.sql"}]`)
		default:
			http.Error(w, "unexpected page", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	client := gitlab.NewClient(server.Client(), "")
	if err := client.SetBaseURL(server.URL); err != nil {
		t.Fatal(err)
	}
	g := &Gitlab{
		client:      client,
		projectID:   "42",
		listOptions: &gitlab.ListTreeOptions{ListOptions: gitlab.ListOptions{PerPage: 1}},
		migrations:  source.NewMigrations(),
	}
	if err := g.readDirectory(); err != nil {
		t.Fatal(err)
	}
	if next, err := g.Next(1); err != nil || next != 2 {
		t.Fatalf("Next(1) = %d, %v; want 2, nil", next, err)
	}
}
