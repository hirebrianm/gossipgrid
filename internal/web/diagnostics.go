package web

// Shared diagnostic resource ownership (Milestone 6B Stage 2).
//
// The Stage 1 cluster-view aggregator and the Stage 2 telemetry aggregator
// each originally allocated their OWN peer-request and aggregation
// semaphores. That made the documented process-wide diagnostic budget a
// per-endpoint budget: two concurrent aggregations (one cluster view, one
// telemetry) could each admit maxConcurrentAggregations aggregations and
// each issue up to maxConcurrentPeers peer requests, so the CLAIMED combined
// limits ("at most two active aggregations across both endpoints", "at most
// five concurrent diagnostic peer requests across both endpoints") did not
// actually hold.
//
// DiagnosticResources owns the two bounded semaphores ONCE. Both aggregators
// share a single instance in production, so the combined budget is real:
//
//   - aggSem has maxConcurrentAggregations (2) slots: at most two diagnostic
//     aggregations run at once ACROSS BOTH endpoints; a third is rejected
//     promptly (busy), never queued.
//   - peerSem has maxConcurrentPeers (5) slots: at most five in-flight
//     diagnostic peer requests ACROSS BOTH endpoints; excess workers wait
//     only for a cancellation or a slot, bounded by the per-aggregation
//     deadline.
//
// This is deliberately a tiny, focused share of two channels — NOT a generic
// worker-pool framework. The two aggregators keep their own (type-specific)
// worker loops; only the bounded-resource ownership is shared.

// DiagnosticResources is the shared, process-wide diagnostic budget: the
// bounded peer-request semaphore and aggregation-admission semaphore used by
// both the cluster-view and telemetry aggregators. A single instance is
// created once and shared so the combined concurrency limits hold across
// both diagnostic endpoints.
type DiagnosticResources struct {
	// peerSem bounds the TOTAL number of in-flight diagnostic peer requests
	// across every aggregator that shares these resources.
	peerSem chan struct{}
	// aggSem bounds the TOTAL number of simultaneous diagnostic aggregations
	// across every aggregator that shares these resources.
	aggSem chan struct{}
}

// NewDiagnosticResources creates a fresh shared budget sized to the
// established documented limits (maxConcurrentPeers peer requests,
// maxConcurrentAggregations simultaneous aggregations). The channels are
// buffered and never resized.
func NewDiagnosticResources() *DiagnosticResources {
	return &DiagnosticResources{
		peerSem: make(chan struct{}, maxConcurrentPeers),
		aggSem:  make(chan struct{}, maxConcurrentAggregations),
	}
}
