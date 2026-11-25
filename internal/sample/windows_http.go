package sample

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"flushmeter/internal/policy"
)

func RegisterWindows(mux *http.ServeMux, collector *Collector, now func() time.Time) {
	windows := NewWindows(collector, now)
	mux.HandleFunc("/windows", windows.handleIndex)
	mux.HandleFunc("/windows/{id}", windows.handleWindow)
	mux.HandleFunc("/windows/{id}/end", windows.handleEnd)
}

type beginWindow struct {
	Name    string `json:"name"`
	Session uint64 `json:"session,omitempty"`
}

func (w *Windows) handleIndex(response http.ResponseWriter, request *http.Request) {
	switch request.Method {
	case http.MethodGet:
		policy.WriteJSON(response, http.StatusOK, w.List())
	case http.MethodPost:
		w.beginHTTP(response, request)
	default:
		policy.MethodError(response, "GET, POST")
	}
}

func (w *Windows) beginHTTP(response http.ResponseWriter, request *http.Request) {
	media, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		policy.WriteJSON(response, http.StatusUnsupportedMediaType, policy.HTTPError{
			Code: "content_type", Detail: "application/json is required",
		})
		return
	}
	reader := http.MaxBytesReader(response, request.Body, 2048)
	defer reader.Close()
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	var input beginWindow
	if err := decoder.Decode(&input); err != nil {
		badQuery(response, "invalid window request")
		return
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		badQuery(response, "expected one window request")
		return
	}
	window, err := w.Begin(input.Name, input.Session)
	if err != nil {
		windowError(response, err)
		return
	}
	response.Header().Set("Location", "/windows/"+strconv.FormatUint(window.ID, 10))
	policy.WriteJSON(response, http.StatusCreated, window)
}

func (w *Windows) handleWindow(response http.ResponseWriter, request *http.Request) {
	id, ok := windowID(response, request)
	if !ok {
		return
	}
	var window WindowInfo
	var err error
	switch request.Method {
	case http.MethodGet:
		window, err = w.Read(id, request.URL.Query().Get("preview") == "1")
	case http.MethodDelete:
		window, err = w.Cancel(id)
	default:
		policy.MethodError(response, "GET, DELETE")
		return
	}
	serveWindow(response, window, err)
}

func (w *Windows) handleEnd(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		policy.MethodError(response, "POST")
		return
	}
	id, ok := windowID(response, request)
	if !ok {
		return
	}
	window, err := w.End(id)
	serveWindow(response, window, err)
}

func windowID(response http.ResponseWriter, request *http.Request) (uint64, bool) {
	id, err := strconv.ParseUint(request.PathValue("id"), 10, 64)
	if err != nil || id == 0 {
		badQuery(response, "window ID must be positive")
		return 0, false
	}
	return id, true
}

func serveWindow(response http.ResponseWriter, window WindowInfo, err error) {
	if err != nil {
		windowError(response, err)
		return
	}
	policy.WriteJSON(response, http.StatusOK, window)
}

func windowError(response http.ResponseWriter, err error) {
	status, code := http.StatusBadRequest, "window_input"
	switch {
	case errors.Is(err, ErrWindowMissing):
		status, code = http.StatusNotFound, "missing_window"
	case errors.Is(err, ErrScopeMissing):
		status, code = http.StatusNotFound, "missing_scope"
	case errors.Is(err, ErrActiveScope):
		status, code = http.StatusConflict, "inactive_session"
	case errors.Is(err, ErrWindowLimit):
		status, code = http.StatusTooManyRequests, "window_limit"
	}
	policy.WriteJSON(response, status, policy.HTTPError{Code: code, Detail: err.Error()})
}
