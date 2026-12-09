package transport

import (
	"flushmeter/internal/receipt"
)

// rejectionDecision resolves the optional classification carried by a nack
// (or the explicit reject command). The canonical wire form is
// {"op":"nack","batch":N,"last_seq":M,"reason":"permanent|temporary"}; the
// additional carriers accepted here are spelling compatibility for peers and
// test clients. A command without any classification hint is the legacy
// reason-less nack: it must stay retryable.
func (c Command) rejectionDecision() (receipt.RejectionClass, string) {
	return rejectionFromHints(c.reasonHint, c.rejectHint, c.flagHint)
}

// rejectionFromHints normalizes the decoded hint values in priority order.
// Boolean/number hints are direct permanent verdicts; string hints go through
// the receipt package's token vocabulary so synonyms and unknown tokens behave
// consistently with the ledger.
func rejectionFromHints(hints ...any) (receipt.RejectionClass, string) {
	for _, hint := range hints {
		switch value := hint.(type) {
		case nil:
			continue
		case bool:
			if value {
				return receipt.ClassPermanent, string(receipt.ClassPermanent)
			}
		case float64:
			if value != 0 {
				return receipt.ClassPermanent, string(receipt.ClassPermanent)
			}
		case string:
			token := receipt.NormalizeRejectionToken(value)
			if token == "" {
				continue
			}
			return receipt.ClassifyRejection(token), token
		}
	}
	return receipt.ClassTemporary, ""
}
