package policy

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"strconv"
)

const MaxConfigBytes = 96 * 1024

type UpdateRequest struct {
	ExpectedGeneration uint64 `json:"expected_generation"`
	Config             Config `json:"config"`
}

type UpdateResponse struct {
	Snapshot
	Changed bool `json:"changed"`
}

type HTTPError struct {
	Code              string   `json:"code"`
	Detail            string   `json:"detail"`
	CurrentGeneration uint64   `json:"current_generation,omitempty"`
	Fields            []string `json:"fields,omitempty"`
}

func RegisterHTTP(mux *http.ServeMux, store *Store, onCommit func(Snapshot)) {
	registerRevisions(mux, store, onCommit)
	mux.HandleFunc("/policy", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			current := store.Current()
			setETag(w, current.Generation)
			WriteJSON(w, http.StatusOK, current)
		case http.MethodPut:
			updateHTTP(w, r, store, onCommit)
		default:
			MethodError(w, "GET, PUT")
		}
	})
	mux.HandleFunc("/policy/history", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			MethodError(w, "GET")
			return
		}
		WriteJSON(w, http.StatusOK, store.History())
	})
	mux.HandleFunc("/policy/resolve", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			MethodError(w, "GET")
			return
		}
		stream := r.URL.Query().Get("stream")
		if !ValidName(stream) {
			WriteJSON(w, http.StatusBadRequest, HTTPError{Code: "invalid_stream", Detail: "a valid stream query is required"})
			return
		}
		selection := store.Resolve(stream)
		setETag(w, selection.Generation)
		WriteJSON(w, http.StatusOK, selection)
	})
}

func updateHTTP(w http.ResponseWriter, r *http.Request, store *Store, onCommit func(Snapshot)) {
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		WriteJSON(w, http.StatusUnsupportedMediaType, HTTPError{
			Code: "content_type", Detail: "application/json is required",
		})
		return
	}
	defer r.Body.Close()
	var request UpdateRequest
	if err := readJSON(http.MaxBytesReader(w, r.Body, MaxConfigBytes), &request); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			WriteJSON(w, http.StatusRequestEntityTooLarge, HTTPError{Code: "body_limit", Detail: err.Error()})
			return
		}
		WriteJSON(w, http.StatusBadRequest, HTTPError{Code: "invalid_json", Detail: err.Error()})
		return
	}
	current, changed, err := store.Update(request.ExpectedGeneration, request.Config)
	if err != nil {
		writeUpdateError(w, err)
		return
	}
	if changed && onCommit != nil {
		onCommit(current)
	}
	setETag(w, current.Generation)
	WriteJSON(w, http.StatusOK, UpdateResponse{current, changed})
}

func writeUpdateError(w http.ResponseWriter, err error) {
	var conflict *Conflict
	if errors.As(err, &conflict) {
		setETag(w, conflict.Current)
		WriteJSON(w, http.StatusConflict, HTTPError{
			Code: "generation_conflict", Detail: err.Error(), CurrentGeneration: conflict.Current,
		})
		return
	}
	if errors.Is(err, ErrExhausted) {
		WriteJSON(w, http.StatusServiceUnavailable, HTTPError{Code: "version_limit", Detail: err.Error()})
		return
	}
	WriteJSON(w, http.StatusUnprocessableEntity, HTTPError{Code: "invalid_policy", Detail: err.Error(), Fields: Fields(err)})
}

func setETag(w http.ResponseWriter, generation uint64) {
	w.Header().Set("ETag", strconv.Quote(strconv.FormatUint(generation, 10)))
}

func WriteJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func MethodError(w http.ResponseWriter, allowed string) {
	w.Header().Set("Allow", allowed)
	WriteJSON(w, http.StatusMethodNotAllowed, HTTPError{Code: "method", Detail: "expected " + allowed})
}

func readJSON[T any](r io.Reader, value *T) error {
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return fmt.Errorf("read JSON: %w", err)
	}
	var trailing json.RawMessage
	switch err := decoder.Decode(&trailing); {
	case errors.Is(err, io.EOF):
		return nil
	case err == nil:
		return errors.New("expected one JSON document")
	default:
		return fmt.Errorf("read trailing data: %w", err)
	}
}

func Load(path string) (Config, error) {
	if path == "" {
		return DefaultConfig(), nil
	}
	file, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return Config{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > MaxConfigBytes {
		return Config{}, errors.New("configuration must be a regular file no larger than 96 KiB")
	}
	var config Config
	if err := readJSON(io.LimitReader(file, MaxConfigBytes+1), &config); err != nil {
		return Config{}, err
	}
	if err := config.Validate(); err != nil {
		return Config{}, err
	}
	return config.Canonical(), nil
}
