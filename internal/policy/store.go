package policy

import (
	"errors"
	"fmt"
	"math"
	"sync"
)

const historyLimit = 32

var ErrExhausted = errors.New("policy version exhausted")

type Conflict struct {
	Expected uint64
	Current  uint64
}

func (err *Conflict) Error() string {
	return fmt.Sprintf("expected generation %d, current generation is %d", err.Expected, err.Current)
}

type Revision struct {
	Generation      uint64   `json:"generation"`
	Previous        uint64   `json:"previous,omitempty"`
	ChangedDefault  bool     `json:"changed_default"`
	ChangedPrefixes []string `json:"changed_prefixes"`
}

type Store struct {
	mu          sync.RWMutex
	current     Snapshot
	revisions   []Revision
	archive     []Snapshot
	nextWatcher uint64
	watchers    map[uint64]chan uint64
}

func NewStore(config Config) (*Store, error) {
	canonical := config.Canonical()
	if err := canonical.Validate(); err != nil {
		return nil, err
	}
	first := Snapshot{Generation: 1, Config: canonical}
	return &Store{
		current:   first,
		revisions: []Revision{{Generation: 1, ChangedDefault: true, ChangedPrefixes: changedPrefixes(Config{}, canonical)}},
		archive:   []Snapshot{first},
		watchers:  make(map[uint64]chan uint64),
	}, nil
}

func (s *Store) Current() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.current.Copy()
}

func (s *Store) Resolve(stream string) Selection {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.current.Resolve(stream)
}

func (s *Store) Update(expected uint64, next Config) (Snapshot, bool, error) {
	canonical := next.Canonical()
	if err := canonical.Validate(); err != nil {
		return Snapshot{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updateLocked(expected, canonical)
}

func (s *Store) updateLocked(expected uint64, canonical Config) (Snapshot, bool, error) {
	if expected != s.current.Generation {
		return Snapshot{}, false, &Conflict{expected, s.current.Generation}
	}
	if canonical.Equal(s.current.Config) {
		return s.current.Copy(), false, nil
	}
	if s.current.Generation == math.MaxUint64 {
		return Snapshot{}, false, ErrExhausted
	}
	revision := Revision{
		Generation: s.current.Generation + 1, Previous: s.current.Generation,
		ChangedDefault:  canonical.Default != s.current.Config.Default,
		ChangedPrefixes: changedPrefixes(s.current.Config, canonical),
	}
	s.current = Snapshot{Generation: revision.Generation, Config: canonical}
	if len(s.revisions) == historyLimit {
		copy(s.revisions, s.revisions[1:])
		s.revisions = s.revisions[:historyLimit-1]
		copy(s.archive, s.archive[1:])
		s.archive = s.archive[:historyLimit-1]
	}
	s.revisions = append(s.revisions, revision)
	s.archive = append(s.archive, s.current)
	for _, watcher := range s.watchers {
		select {
		case watcher <- revision.Generation:
		default:
			// A subscriber reads Current after receiving the signal.
		}
	}
	return s.current.Copy(), true, nil
}

func (s *Store) Subscribe() (Snapshot, <-chan uint64, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextWatcher++
	id := s.nextWatcher
	watcher := make(chan uint64, 1)
	s.watchers[id] = watcher
	return s.current.Copy(), watcher, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.watchers, id)
	}
}

func (s *Store) History() []Revision {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Revision, len(s.revisions))
	for index, entry := range s.revisions {
		entry.ChangedPrefixes = append([]string{}, entry.ChangedPrefixes...)
		out[index] = entry
	}
	return out
}

func changedPrefixes(before, after Config) []string {
	previous := make(map[string]Profile, len(before.Rules))
	for _, rule := range before.Rules {
		previous[rule.Prefix] = rule.Profile
	}
	out := make([]string, 0)
	for _, rule := range after.Rules {
		old, exists := previous[rule.Prefix]
		if !exists || old != rule.Profile {
			out = append(out, rule.Prefix)
		}
		delete(previous, rule.Prefix)
	}
	for _, rule := range before.Rules {
		if _, removed := previous[rule.Prefix]; removed {
			out = append(out, rule.Prefix)
		}
	}
	return out
}
