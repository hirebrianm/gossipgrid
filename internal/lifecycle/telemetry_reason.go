package lifecycle

import "strings"

// Bounded lifecycle reason codes for telemetry recording (Milestone 6B
// Stage 2, section 5).
//
// The state machine's transition reasons are developer-authored diagnostic
// sentences that embed cluster/epoch identities and binding details. They
// are appropriate for the durable transition log and structured logging,
// but they are NOT appropriate for the telemetry reason field: the
// telemetry contract (see internal/telemetry) requires bounded,
// deliberately selected reason CODES — never arbitrary internal error
// strings or interpolated free text.
//
// TelemetryReasonCode maps a transition reason to one of the fixed codes
// below. The mapping is a deliberate, closed vocabulary: every production
// transition site's reason prefix has an entry, and any reason that does
// not match a known prefix maps to ReasonCodeUnclassified. The raw reason
// text is NEVER passed through, so no internal error text, response body,
// or oversized interpolated string can reach the telemetry stream.
const (
	// ReasonCodeJoin: the replica joined an authorized epoch
	// (join-authorized / join discovery transitions).
	ReasonCodeJoin = "join"

	// ReasonCodeGenesisAuthorized: operator authorization accepted and
	// the seed's durable binding was written (awaiting finalization).
	ReasonCodeGenesisAuthorized = "genesis_authorized"

	// ReasonCodeGenesisFinalized: completely finalized metadata observed
	// with a matching binding; the seed promoted to READY.
	ReasonCodeGenesisFinalized = "genesis_finalized"

	// ReasonCodeGenesisRevoked: the one-time genesis authorization was
	// revoked before finalization; the seed failed closed to
	// RECOVERY_REQUIRED.
	ReasonCodeGenesisRevoked = "genesis_revoked"

	// ReasonCodeSeedRestart: the designated seed reconciled its state
	// from a matching durable binding after a restart.
	ReasonCodeSeedRestart = "seed_restart"

	// ReasonCodePromotionReady: baseline and catch-up synchronization
	// completed; a SYNCING replica promoted to READY.
	ReasonCodePromotionReady = "promotion_ready"

	// ReasonCodeEpochMismatch: the local binding no longer matches the
	// authoritative epoch; the replica failed closed to
	// RECOVERY_REQUIRED.
	ReasonCodeEpochMismatch = "epoch_mismatch"

	// ReasonCodeMetadataDiscovered: the first startup metadata read found
	// cluster metadata with no local binding; the replica moved to
	// DISCOVERING awaiting authorization. The initialized vs
	// not-yet-initialized distinction stays in the durable transition
	// log; the telemetry code is deliberately the same for both.
	ReasonCodeMetadataDiscovered = "metadata_discovered"

	// ReasonCodeReevaluation: a matching durable binding was observed
	// (e.g. the metadata ConfigMap was restored) and the replica
	// reconciled back to DISCOVERING for re-evaluation.
	ReasonCodeReevaluation = "reevaluation"

	// ReasonCodeUnclassified: the reason did not match a known
	// production prefix (including test-only and future reasons). The
	// transition is still reported (previous and resulting states are
	// separate event fields); only the free-text reason is withheld.
	ReasonCodeUnclassified = "unclassified"
)

// telemetryReasonPrefixes maps known production transition-reason prefixes
// to their bounded telemetry reason code. Every entry is a developer-
// selected constant; the result is always one of the fixed codes above.
var telemetryReasonPrefixes = []struct{ prefix, code string }{
	{"genesis authorization revoked:", ReasonCodeGenesisRevoked},
	{"genesis authorized and bound:", ReasonCodeGenesisAuthorized},
	{"genesis finalized:", ReasonCodeGenesisFinalized},
	{"seed restart:", ReasonCodeSeedRestart},
	{"synchronization complete:", ReasonCodePromotionReady},
	{"epoch mismatch:", ReasonCodeEpochMismatch},
	{"metadata available;", ReasonCodeMetadataDiscovered},
	{"metadata restored with matching epoch;", ReasonCodeReevaluation},
	{"join authorized", ReasonCodeJoin},
	{"join:", ReasonCodeJoin},
}

// TelemetryReasonCode maps a lifecycle transition reason to a bounded,
// deliberately selected telemetry reason code from the closed vocabulary
// above. It never returns the input text: unknown, oversized, or
// interpolated reasons map to ReasonCodeUnclassified. The returned value
// is always one of the fixed ReasonCode constants, so it is trivially
// bounded (short ASCII, no control characters, no embedded identities).
func TelemetryReasonCode(reason string) string {
	for _, m := range telemetryReasonPrefixes {
		if strings.HasPrefix(reason, m.prefix) {
			return m.code
		}
	}
	return ReasonCodeUnclassified
}
