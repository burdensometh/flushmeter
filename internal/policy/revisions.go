package policy

import (
	"errors"
	"fmt"
	"slices"
)

var ErrRevisionMissing = errors.New("policy revision is outside the retained history")

func (s *Store) Retained(generation uint64) (Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if snapshot, found := s.findLocked(generation); found {
		return snapshot.Copy(), nil
	}
	return Snapshot{}, ErrRevisionMissing
}

func (s *Store) findLocked(generation uint64) (Snapshot, bool) {
	first := s.archive[0].Generation
	if generation < first || generation > s.current.Generation {
		return Snapshot{}, false
	}
	offset := generation - first
	if offset >= uint64(len(s.archive)) {
		return Snapshot{}, false
	}
	return s.archive[offset], true
}

func (s *Store) Restore(expected, source uint64) (Snapshot, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if expected != s.current.Generation {
		return Snapshot{}, false, &Conflict{Expected: expected, Current: s.current.Generation}
	}
	snapshot, exists := s.findLocked(source)
	if !exists {
		return Snapshot{}, false, ErrRevisionMissing
	}
	return s.updateLocked(expected, snapshot.Config)
}

type PreviewRequest struct {
	ExpectedGeneration uint64   `json:"expected_generation"`
	Config             Config   `json:"config"`
	Streams            []string `json:"streams"`
}

type Preview struct {
	BasedOn         uint64       `json:"based_on"`
	WouldPublish    uint64       `json:"would_publish"`
	Changed         bool         `json:"changed"`
	Changes         []RuleChange `json:"changes"`
	ChangedPrefixes []string     `json:"changed_prefixes"`
}

type RuleChange struct {
	Stream  string    `json:"stream"`
	Before  Selection `json:"before"`
	After   Selection `json:"after"`
	Changed bool      `json:"changed"`
}

func (s *Store) Preview(request PreviewRequest) (Preview, error) {
	if len(request.Streams) > MaxRules*2 {
		return Preview{}, errors.New("too many streams in preview")
	}
	config := request.Config.Canonical()
	if err := config.Validate(); err != nil {
		return Preview{}, err
	}
	current := s.Current()
	if current.Generation != request.ExpectedGeneration {
		return Preview{}, &Conflict{Expected: request.ExpectedGeneration, Current: current.Generation}
	}
	changed := !current.Config.Equal(config)
	generation := current.Generation
	if changed {
		if generation == ^uint64(0) {
			return Preview{}, ErrExhausted
		}
		generation++
	}
	result := Preview{
		BasedOn: current.Generation, WouldPublish: generation, Changed: changed,
		Changes:         make([]RuleChange, 0, len(request.Streams)),
		ChangedPrefixes: changedPrefixes(current.Config, config),
	}
	next := Snapshot{Generation: generation, Config: config}
	streams := slices.Clone(request.Streams)
	slices.Sort(streams)
	for _, name := range slices.Compact(streams) {
		if !ValidName(name) {
			return Preview{}, fmt.Errorf("invalid stream name %q", name)
		}
		a, b := current.Resolve(name), next.Resolve(name)
		result.Changes = append(result.Changes, RuleChange{
			Stream: name, Before: a, After: b, Changed: a.Profile != b.Profile || a.Prefix != b.Prefix,
		})
	}
	return result, nil
}
