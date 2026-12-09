package receipt

import "strings"

// RejectionClass classifies a downstream refusal of a batch.
//
// A permanent refusal means the downstream can never process that batch: the
// ledger settles it immediately as [Rejected], retains a queryable result and
// never retransmits it. A temporary refusal means the downstream is only
// momentarily unable to keep up: the batch stays in the retry loop.
type RejectionClass string

const (
	// ClassTemporary is the retryable classification. It is also the default
	// for reason-less nacks sent by older clients.
	ClassTemporary RejectionClass = "temporary"
	// ClassPermanent is the definitive, non-retryable classification.
	ClassPermanent RejectionClass = "permanent"
)

// Aliases for callers that prefer the verdict vocabulary over the class one.
const (
	TemporaryRejection = ClassTemporary
	PermanentRejection = ClassPermanent
)

var permanentReasonTokens = map[string]struct{}{
	"permanent":            {},
	"permanent_reject":     {},
	"permanent_rejection":  {},
	"permanently_rejected": {},
	"permanent_failure":    {},
	"permanent_error":      {},
	"hard":                 {},
	"hard_reject":          {},
	"hard_rejection":       {},
	"fatal":                {},
	"fatal_reject":         {},
	"fatal_rejection":      {},
	"fatal_error":          {},
	"terminal":             {},
	"terminal_reject":      {},
	"final":                {},
	"definitive":           {},
	"rejected":             {},
	"rejection":            {},
	"reject":               {},
	"unprocessable":        {},
	"unprocessable_entity": {},
	"unsupported":          {},
	"cannot_process":       {},
	"permanent_refusal":    {},
	"永久拒收":                 {},
	"永久":                   {},
}

var temporaryReasonTokens = map[string]struct{}{
	"temporary":           {},
	"temp":                {},
	"temporary_reject":    {},
	"temporary_rejection": {},
	"transient":           {},
	"busy":                {},
	"backlog":             {},
	"overloaded":          {},
	"overload":            {},
	"retry":               {},
	"retryable":           {},
	"try_again":           {},
	"try_later":           {},
	"retry_later":         {},
	"throttled":           {},
	"rate_limited":        {},
	"rate_limit":          {},
	"capacity":            {},
	"unavailable":         {},
	"not_ready":           {},
	"slow":                {},
	"lagging":             {},
	"timeout":             {},
	"temporary_refusal":   {},
	"临时拒收":                {},
	"临时":                  {},
	"暂时":                  {},
}

// NormalizeRejectionToken folds a peer-supplied reason into a stable lookup
// token: lower-cased, trimmed and with whitespace turned into underscores.
func NormalizeRejectionToken(token string) string {
	token = strings.ToLower(strings.TrimSpace(token))
	return strings.ReplaceAll(token, " ", "_")
}

// ClassifyRejection maps a free-form rejection reason to a class.
//
// The zero value (a reason-less nack from an old client) and any token this
// build does not recognize resolve to [ClassTemporary]. Retrying is the safe
// backward-compatible behavior: an unknown or ambiguous refusal must never be
// prematurely settled as permanent.
func ClassifyRejection(token string) RejectionClass {
	normalized := NormalizeRejectionToken(token)
	if normalized == "" {
		return ClassTemporary
	}
	if _, ok := permanentReasonTokens[normalized]; ok {
		return ClassPermanent
	}
	if _, ok := temporaryReasonTokens[normalized]; ok {
		return ClassTemporary
	}
	switch {
	case strings.Contains(normalized, "permanent"),
		strings.Contains(normalized, "fatal"),
		strings.Contains(normalized, "terminal"),
		strings.Contains(normalized, "永久"):
		return ClassPermanent
	case strings.Contains(normalized, "temporary"),
		strings.Contains(normalized, "transient"),
		strings.Contains(normalized, "busy"),
		strings.Contains(normalized, "retry"),
		strings.Contains(normalized, "临时"),
		strings.Contains(normalized, "暂时"):
		return ClassTemporary
	default:
		return ClassTemporary
	}
}

// IsPermanentRejection reports whether the token classifies as permanent.
func IsPermanentRejection(token string) bool {
	return ClassifyRejection(token) == ClassPermanent
}
