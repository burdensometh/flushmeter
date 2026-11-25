package policy

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

type Mode string

const (
	Window   Mode = "window"
	Deadline Mode = "deadline"
)

const (
	MaxRules        = 64
	MaxStreamName   = 48
	MaxWindowMS     = 10000
	MaxBatchRecords = 512
	MaxBatchBytes   = 256 * 1024
	MaxRetries      = 12
	MaxRetryMS      = 10000
	MaxFrameBytes   = 2 * 1024 * 1024
)

var namePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)

type Profile struct {
	Mode         Mode `json:"mode"`
	WindowMS     int  `json:"window_ms"`
	MaxAgeMS     int  `json:"max_age_ms"`
	BatchRecords int  `json:"batch_records"`
	BatchBytes   int  `json:"batch_bytes"`
	AckMS        int  `json:"ack_ms"`
	MaxRetries   int  `json:"max_retries"`
}

type Rule struct {
	Prefix  string  `json:"prefix"`
	Profile Profile `json:"profile"`
}

type Config struct {
	Default Profile `json:"default"`
	Rules   []Rule  `json:"rules"`
}

type FieldError struct {
	Field  string
	Detail string
}

func (e *FieldError) Error() string {
	return e.Field + ": " + e.Detail
}

type ProfileError struct {
	Fields []*FieldError
}

func (e *ProfileError) Error() string {
	parts := make([]string, 0, len(e.Fields))
	for _, field := range e.Fields {
		parts = append(parts, field.Error())
	}
	return strings.Join(parts, "; ")
}

func DefaultConfig() Config {
	return Config{
		Default: Profile{
			Mode: Window, WindowMS: 260, MaxAgeMS: 760,
			BatchRecords: 64, BatchBytes: 32768, AckMS: 500, MaxRetries: 2,
		},
		Rules: []Rule{},
	}
}

func ValidName(name string) bool {
	return len(name) <= MaxStreamName && namePattern.MatchString(name)
}

func (p Profile) WindowDuration() time.Duration {
	return time.Duration(p.WindowMS) * time.Millisecond
}

func (p Profile) AgeLimit() time.Duration {
	return time.Duration(p.MaxAgeMS) * time.Millisecond
}

func (p Profile) AckTimeout() time.Duration {
	return time.Duration(p.AckMS) * time.Millisecond
}

func (p Profile) Validate() error {
	details := &ProfileError{}
	if p.Mode != Window && p.Mode != Deadline {
		details.Fields = append(details.Fields, &FieldError{
			Field: "mode", Detail: "must be window or deadline",
		})
	}
	bounds := []struct {
		name  string
		value int
		min   int
		max   int
	}{
		{"window_ms", p.WindowMS, 1, MaxWindowMS},
		{"max_age_ms", p.MaxAgeMS, 1, MaxWindowMS},
		{"batch_records", p.BatchRecords, 1, MaxBatchRecords},
		{"batch_bytes", p.BatchBytes, 64, MaxBatchBytes},
		{"ack_ms", p.AckMS, 10, MaxRetryMS},
		{"max_retries", p.MaxRetries, 0, MaxRetries},
	}
	for _, bound := range bounds {
		if bound.value < bound.min || bound.value > bound.max {
			details.Fields = append(details.Fields, &FieldError{
				Field: bound.name, Detail: fmt.Sprintf("must be between %d and %d", bound.min, bound.max),
			})
		}
	}
	if p.MaxAgeMS < p.WindowMS {
		details.Fields = append(details.Fields, &FieldError{
			Field: "max_age_ms", Detail: "must be at least window_ms",
		})
	}
	if len(details.Fields) == 0 {
		return nil
	}
	return details
}

func (c Config) Validate() error {
	if err := c.Default.Validate(); err != nil {
		return fmt.Errorf("default: %w", err)
	}
	if len(c.Rules) > MaxRules {
		return fmt.Errorf("rules: maximum is %d", MaxRules)
	}
	prefixes := make(map[string]struct{}, len(c.Rules))
	for index, rule := range c.Rules {
		if !ValidName(rule.Prefix) {
			return fmt.Errorf("rules[%d]: invalid prefix", index)
		}
		if _, seen := prefixes[rule.Prefix]; seen {
			return fmt.Errorf("rules[%d]: duplicate prefix %q", index, rule.Prefix)
		}
		prefixes[rule.Prefix] = struct{}{}
		if err := rule.Profile.Validate(); err != nil {
			return fmt.Errorf("rules[%d]: %w", index, err)
		}
	}
	return nil
}

func (c Config) Copy() Config {
	return Config{Default: c.Default, Rules: append([]Rule{}, c.Rules...)}
}

func (c Config) Canonical() Config {
	out := c.Copy()
	sort.Slice(out.Rules, func(left, right int) bool {
		a, b := out.Rules[left].Prefix, out.Rules[right].Prefix
		if len(a) != len(b) {
			return len(a) > len(b)
		}
		return a < b
	})
	return out
}

func (c Config) Equal(other Config) bool {
	if c.Default != other.Default || len(c.Rules) != len(other.Rules) {
		return false
	}
	for index, rule := range c.Rules {
		if rule != other.Rules[index] {
			return false
		}
	}
	return true
}

type Selection struct {
	Generation uint64  `json:"generation"`
	Prefix     string  `json:"prefix,omitempty"`
	Profile    Profile `json:"profile"`
}

type Snapshot struct {
	Generation uint64 `json:"generation"`
	Config     Config `json:"config"`
}

func (s Snapshot) Copy() Snapshot {
	s.Config = s.Config.Copy()
	return s
}

func (s Snapshot) Resolve(stream string) Selection {
	for _, rule := range s.Config.Rules {
		if strings.HasPrefix(stream, rule.Prefix) {
			return Selection{s.Generation, rule.Prefix, rule.Profile}
		}
	}
	return Selection{Generation: s.Generation, Profile: s.Config.Default}
}

func Fields(err error) []string {
	var profileError *ProfileError
	if !errors.As(err, &profileError) {
		return nil
	}
	out := make([]string, 0, len(profileError.Fields))
	for _, field := range profileError.Fields {
		out = append(out, field.Field)
	}
	return out
}
