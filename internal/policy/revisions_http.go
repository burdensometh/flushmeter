package policy

import (
	"errors"
	"mime"
	"net/http"
	"strconv"
)

type RestoreRequest struct {
	ExpectedGeneration uint64 `json:"expected_generation"`
	SourceGeneration   uint64 `json:"source_generation"`
}

func registerRevisions(mux *http.ServeMux, store *Store, onCommit func(Snapshot)) {
	mux.HandleFunc("/policy/revisions/{generation}", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			MethodError(w, "GET")
			return
		}
		generation, err := strconv.ParseUint(r.PathValue("generation"), 10, 64)
		if err != nil || generation == 0 {
			WriteJSON(w, http.StatusBadRequest, HTTPError{Code: "generation", Detail: "generation must be positive"})
			return
		}
		snapshot, err := store.Retained(generation)
		if err != nil {
			revisionError(w, err)
			return
		}
		setETag(w, snapshot.Generation)
		WriteJSON(w, http.StatusOK, snapshot)
	})
	mux.HandleFunc("/policy/preview", func(w http.ResponseWriter, r *http.Request) {
		var request PreviewRequest
		if !revisionRequest(w, r, &request) {
			return
		}
		preview, err := store.Preview(request)
		if err != nil {
			revisionError(w, err)
			return
		}
		setETag(w, preview.BasedOn)
		WriteJSON(w, http.StatusOK, preview)
	})
	mux.HandleFunc("/policy/restore", func(w http.ResponseWriter, r *http.Request) {
		var request RestoreRequest
		if !revisionRequest(w, r, &request) {
			return
		}
		current, changed, err := store.Restore(request.ExpectedGeneration, request.SourceGeneration)
		if err != nil {
			revisionError(w, err)
			return
		}
		if changed && onCommit != nil {
			onCommit(current)
		}
		setETag(w, current.Generation)
		WriteJSON(w, http.StatusOK, UpdateResponse{current, changed})
	})
}

func revisionRequest[T any](w http.ResponseWriter, r *http.Request, request *T) bool {
	if r.Method != http.MethodPost {
		MethodError(w, "POST")
		return false
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		WriteJSON(w, http.StatusUnsupportedMediaType, HTTPError{Code: "content_type", Detail: "application/json is required"})
		return false
	}
	defer r.Body.Close()
	if err := readJSON(http.MaxBytesReader(w, r.Body, MaxConfigBytes), request); err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			WriteJSON(w, http.StatusRequestEntityTooLarge, HTTPError{Code: "body_limit", Detail: err.Error()})
		} else {
			WriteJSON(w, http.StatusBadRequest, HTTPError{Code: "invalid_json", Detail: err.Error()})
		}
		return false
	}
	return true
}

func revisionError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrRevisionMissing) {
		WriteJSON(w, http.StatusNotFound, HTTPError{Code: "missing_revision", Detail: err.Error()})
		return
	}
	writeUpdateError(w, err)
}
