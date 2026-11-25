package policy

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestConfigCommitPreviewConflictAndRestore(t *testing.T) {
	initial := DefaultConfig()
	store, err := NewStore(initial)
	if err != nil {
		t.Fatal(err)
	}
	updates := make(chan uint64, 2)
	mux := http.NewServeMux()
	RegisterHTTP(mux, store, func(s Snapshot) { updates <- s.Generation })
	cfg := initial.Copy()
	cfg.Default.Mode = Deadline
	cfg.Default.WindowMS = 40
	profile := cfg.Default
	profile.WindowMS = 10
	cfg.Rules = append(cfg.Rules, Rule{Prefix: "quiet.", Profile: profile})
	request := func(method, path string, value any, code int) *httptest.ResponseRecorder {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(method, path, bytes.NewReader(data))
		r.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, r)
		if response.Code != code {
			t.Fatalf("%s %s status %d, want %d: %s", method, path, response.Code, code, response.Body)
		}
		return response
	}
	result := request(http.MethodPost, "/policy/preview", PreviewRequest{1, cfg, []string{"quiet.a", "hot.b"}}, 200)
	var preview Preview
	if err := json.Unmarshal(result.Body.Bytes(), &preview); err != nil || len(preview.Changes) != 2 || store.Current().Generation != 1 {
		t.Fatalf("preview: %s %v", result.Body, err)
	}
	request(http.MethodPut, "/policy", UpdateRequest{1, cfg}, 200)
	request(http.MethodPut, "/policy", UpdateRequest{1, initial}, 409)
	if view := store.Resolve("quiet.a"); view.Generation != 2 || view.Profile.WindowMS != 10 {
		t.Fatalf("wrong rule: %+v", view)
	}
	bad := cfg.Copy()
	bad.Default.WindowMS = 0
	request(http.MethodPut, "/policy", UpdateRequest{2, bad}, 422)
	request(http.MethodGet, "/policy/revisions/1", nil, 200)
	request(http.MethodPost, "/policy/restore", RestoreRequest{2, 1}, 200)
	if view := store.Resolve("quiet.a"); view.Generation != 3 || view.Profile != initial.Default {
		t.Fatalf("wrong rollback: %+v", view)
	}
	if len(updates) != 2 {
		t.Fatalf("want only two actual updates, got %d", len(updates))
	}
}
