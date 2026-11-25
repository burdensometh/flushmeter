package sample

import (
	"errors"
	"sort"
	"sync"
	"time"

	"flushmeter/internal/policy"
)

const (
	maxOpenWindows     = 24
	maxRetainedWindows = 64
	windowLifetime     = 10 * time.Minute
)

var (
	ErrWindowLimit   = errors.New("all observation window slots are occupied")
	ErrWindowMissing = errors.New("window does not exist or has expired")
	ErrScopeMissing  = errors.New("session scope is no longer available")
	ErrWindowLabel   = errors.New("name must be a valid label")
	ErrActiveScope   = errors.New("a session window must begin while the connection is active")
)

type WindowState string

const (
	WindowOpen        WindowState = "open"
	WindowEnded       WindowState = "ended"
	WindowUnavailable WindowState = "unavailable"
	WindowCanceled    WindowState = "canceled"
)

type WindowInfo struct {
	ID      uint64      `json:"id"`
	Name    string      `json:"name"`
	Session uint64      `json:"session,omitempty"`
	State   WindowState `json:"state"`
	Opened  time.Time   `json:"opened"`
	Expires time.Time   `json:"expires"`
	Closed  *time.Time  `json:"closed,omitempty"`
	Sample  *Interval   `json:"sample,omitempty"`
}

type samplingWindow struct {
	first checkpoint
	info  WindowInfo
}

type Windows struct {
	mu       sync.Mutex
	data     *Collector
	now      func() time.Time
	sequence uint64
	active   int
	windows  map[uint64]*samplingWindow
}

func NewWindows(data *Collector, now func() time.Time) *Windows {
	return &Windows{data: data, now: now, windows: make(map[uint64]*samplingWindow)}
}

func (w *Windows) Begin(name string, session uint64) (WindowInfo, error) {
	if !policy.ValidName(name) {
		return WindowInfo{}, ErrWindowLabel
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	w.expire(now)
	if w.active >= maxOpenWindows {
		return WindowInfo{}, ErrWindowLimit
	}
	first, exists := w.data.checkpoint(now, session)
	if !exists {
		return WindowInfo{}, ErrScopeMissing
	}
	if !first.active {
		return WindowInfo{}, ErrActiveScope
	}
	w.trim()
	w.sequence++
	w.active++
	info := WindowInfo{
		ID: w.sequence, Name: name, Session: session, State: WindowOpen, Opened: now, Expires: now.Add(windowLifetime),
	}
	w.windows[info.ID] = &samplingWindow{first: first, info: info}
	return info, nil
}

func (w *Windows) expire(now time.Time) {
	for id, window := range w.windows {
		if !now.Before(window.info.Expires) {
			if window.info.State == WindowOpen {
				w.active--
			}
			delete(w.windows, id)
		}
	}
}

func (w *Windows) trim() {
	if len(w.windows) < maxRetainedWindows {
		return
	}
	var oldest uint64
	for id, window := range w.windows {
		if window.info.State != WindowOpen && (oldest == 0 || id < oldest) {
			oldest = id
		}
	}
	delete(w.windows, oldest)
}

func (w *Windows) Read(id uint64, preview bool) (WindowInfo, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	w.expire(now)
	window := w.windows[id]
	if window == nil {
		return WindowInfo{}, ErrWindowMissing
	}
	info := window.info
	if preview && info.State == WindowOpen {
		last, exists := w.data.checkpoint(now, info.Session)
		if !exists {
			return info, ErrScopeMissing
		}
		sample := interval(w.data.pid, info.Session, window.first, last)
		info.Sample = &sample
	}
	return info, nil
}

func (w *Windows) End(id uint64) (WindowInfo, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	w.expire(now)
	window := w.windows[id]
	if window == nil {
		return WindowInfo{}, ErrWindowMissing
	}
	if window.info.State != WindowOpen {
		return window.info, nil
	}
	w.active--
	window.info.Closed = &now
	last, exists := w.data.checkpoint(now, window.info.Session)
	if !exists {
		window.info.State = WindowUnavailable
		return window.info, nil
	}
	window.info.State = WindowEnded
	sample := interval(w.data.pid, window.info.Session, window.first, last)
	window.info.Sample = &sample
	return window.info, nil
}

func (w *Windows) Cancel(id uint64) (WindowInfo, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	w.expire(now)
	window := w.windows[id]
	if window == nil {
		return WindowInfo{}, ErrWindowMissing
	}
	if window.info.State == WindowOpen {
		w.active--
		window.info.State = WindowCanceled
		window.info.Closed = &now
	}
	return window.info, nil
}

func (w *Windows) List() []WindowInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.expire(w.now())
	out := make([]WindowInfo, 0, len(w.windows))
	for _, window := range w.windows {
		info := window.info
		info.Sample = nil
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
