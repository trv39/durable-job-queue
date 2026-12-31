// Unit test verifying the built-in HTML status dashboard serves at GET / without shadowing 404 paths.
package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"s6-durable-job-queue/internal/store"
)

func TestDashboardRoute(t *testing.T) {
	repo, err := store.NewSQLiteStore(store.SQLiteConfig{
		Path: filepath.Join(t.TempDir(), "dash.db"),
	})
	if err != nil {
		t.Fatalf("NewSQLiteStore failed: %v", err)
	}
	defer repo.Close()

	srv := NewServer(repo)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET / failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for /, got %d", resp.StatusCode)
	}
	ct := resp.Header.Get("Content-Type")
	if !strings.Contains(ct, "text/html") {
		t.Fatalf("expected text/html content type, got %q", ct)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body failed: %v", err)
	}
	if !strings.Contains(string(body), "Durable Job Queue and DAG Workflow Engine") {
		t.Fatalf("dashboard HTML missing expected title")
	}

	miss, err := http.Get(ts.URL + "/unknown-path")
	if err != nil {
		t.Fatalf("GET /unknown-path failed: %v", err)
	}
	defer miss.Body.Close()
	if miss.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown path, got %d", miss.StatusCode)
	}
}
