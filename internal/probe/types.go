// Package probe implements the individual checks rpcprobe runs against an
// EVM JSON-RPC endpoint and the orchestration that runs them across a set of
// endpoints. Every probe is error-isolated: a failing probe records its
// failure in the result and never aborts the rest of the endpoint report.
package probe

import (
	"encoding/json"
	"strconv"
	"time"

	"github.com/meldrov/rpcprobe/internal/rpc"
)

// Duration is a time.Duration that serialises to JSON as fractional milliseconds.
type Duration time.Duration

// MarshalJSON encodes the duration as milliseconds with 3 decimals.
func (d Duration) MarshalJSON() ([]byte, error) {
	ms := float64(time.Duration(d)) / float64(time.Millisecond)
	return []byte(strconv.FormatFloat(ms, 'f', 3, 64)), nil
}

// UnmarshalJSON decodes milliseconds.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var ms float64
	if err := json.Unmarshal(b, &ms); err != nil {
		return err
	}
	*d = Duration(time.Duration(ms * float64(time.Millisecond)))
	return nil
}

// Std returns the value as a time.Duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

// String formats the duration compactly (e.g. "42ms", "1.20s").
func (d Duration) String() string { return FormatDuration(time.Duration(d)) }

// FormatDuration renders a duration for tables.
func FormatDuration(d time.Duration) string {
	switch {
	case d <= 0:
		return "-"
	case d < time.Millisecond:
		return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 2, 64) + "ms"
	case d < time.Second:
		return strconv.FormatInt(int64(d/time.Millisecond), 10) + "ms"
	default:
		return strconv.FormatFloat(d.Seconds(), 'f', 2, 64) + "s"
	}
}

// Options controls what a check run does.
type Options struct {
	// Samples is the number of sequential eth_blockNumber calls used for latency.
	Samples int
	// ConsistencyDepth is how many blocks below the max head the block hash is compared.
	ConsistencyDepth uint64
	// Burst is the number of concurrent requests used for the rate-limit probe.
	Burst int
	// Timeout is the per-call timeout.
	Timeout time.Duration
	// WSTimeout bounds the wait for the first newHeads notification.
	WSTimeout time.Duration
	// LogsRanges are the block ranges tried by the eth_getLogs probe, largest first.
	LogsRanges []uint64
	// BatchSizes are the batch sizes tried, smallest first.
	BatchSizes []int
	// UserAgent is sent with every HTTP request.
	UserAgent string
	// SkipMethods disables the method support matrix, getLogs, batch, archive and burst probes.
	SkipMethods bool
	// SkipBurst disables only the rate-limit burst probe.
	SkipBurst bool
	// SkipWS disables the WebSocket probe.
	SkipWS bool
}

// DefaultLogsRanges is the default ladder for the eth_getLogs range probe.
var DefaultLogsRanges = []uint64{10000, 5000, 2000, 1000, 500, 100, 50, 10}

// DefaultBatchSizes is the default ladder for the batch probe.
var DefaultBatchSizes = []int{2, 5, 10, 25, 50, 100}

// DefaultOptions returns the defaults documented in the CLI help.
func DefaultOptions() Options {
	return Options{
		Samples:          10,
		ConsistencyDepth: 10,
		Burst:            25,
		Timeout:          10 * time.Second,
		WSTimeout:        30 * time.Second,
		LogsRanges:       DefaultLogsRanges,
		BatchSizes:       DefaultBatchSizes,
		UserAgent:        "rpcprobe",
	}
}

func (o Options) withDefaults() Options {
	d := DefaultOptions()
	if o.Samples <= 0 {
		o.Samples = d.Samples
	}
	if o.Burst <= 0 {
		o.Burst = d.Burst
	}
	if o.Timeout <= 0 {
		o.Timeout = d.Timeout
	}
	if o.WSTimeout <= 0 {
		o.WSTimeout = d.WSTimeout
	}
	if len(o.LogsRanges) == 0 {
		o.LogsRanges = d.LogsRanges
	}
	if len(o.BatchSizes) == 0 {
		o.BatchSizes = d.BatchSizes
	}
	if o.UserAgent == "" {
		o.UserAgent = d.UserAgent
	}
	return o
}

// Result is the full report for one endpoint. Its JSON form is the documented
// machine-readable schema of `rpcprobe check --json`.
type Result struct {
	Label         string `json:"label"`
	URL           string `json:"url"`
	WSURL         string `json:"ws_url,omitempty"`
	Reachable     bool   `json:"reachable"`
	Error         string `json:"error,omitempty"`
	ChainID       uint64 `json:"chain_id"`
	ClientVersion string `json:"client_version,omitempty"`
	NetVersion    string `json:"net_version,omitempty"`
	Syncing       bool   `json:"syncing"`

	Head        uint64      `json:"head"`
	Lag         int64       `json:"lag"` // blocks behind the highest head seen; -1 if unknown
	Latency     Latency     `json:"latency"`
	Consistency Consistency `json:"consistency"`

	Methods   map[string]MethodResult `json:"methods"`
	GetLogs   GetLogsResult           `json:"get_logs"`
	Batch     BatchResult             `json:"batch"`
	RateLimit RateLimitResult         `json:"rate_limit"`
	Archive   ArchiveResult           `json:"archive"`
	WS        *WSResult               `json:"ws,omitempty"`

	ProbeDuration Duration `json:"probe_duration_ms"`
	Warnings      []string `json:"warnings,omitempty"`
}

// Latency summarises the eth_blockNumber latency samples.
type Latency struct {
	Samples int      `json:"samples"`
	Errors  int      `json:"errors"`
	Min     Duration `json:"min_ms"`
	P50     Duration `json:"p50_ms"`
	P95     Duration `json:"p95_ms"`
	Max     Duration `json:"max_ms"`
}

// Consistency is the cross-endpoint block hash comparison.
type Consistency struct {
	Block  uint64 `json:"block"`
	Hash   string `json:"hash,omitempty"`
	Status string `json:"status"` // consistent | inconsistent | behind | unknown | n/a
	Detail string `json:"detail,omitempty"`
}

// Consistency status values.
const (
	ConsistencyConsistent   = "consistent"
	ConsistencyInconsistent = "inconsistent"
	ConsistencyBehind       = "behind"
	ConsistencyUnknown      = "unknown"
	ConsistencyNA           = "n/a"
)

// MethodResult is one cell of the method support matrix.
type MethodResult struct {
	Status  rpc.Kind `json:"status"`
	Detail  string   `json:"detail,omitempty"`
	Latency Duration `json:"latency_ms"`
}

// GetLogsResult reports the largest eth_getLogs block range that succeeded.
type GetLogsResult struct {
	Status   rpc.Kind `json:"status"`
	MaxRange uint64   `json:"max_range"`           // largest tested range that succeeded (0 = none)
	FailedAt uint64   `json:"failed_at,omitempty"` // smallest tested range that failed (0 = none)
	Detail   string   `json:"detail,omitempty"`
}

// BatchResult reports the largest batch size accepted.
type BatchResult struct {
	Status   rpc.Kind `json:"status"`
	MaxSize  int      `json:"max_size"`
	FailedAt int      `json:"failed_at,omitempty"`
	Detail   string   `json:"detail,omitempty"`
}

// RateLimitResult reports the outcome of the concurrent burst.
type RateLimitResult struct {
	Burst   int    `json:"burst"`
	OK      int    `json:"ok"`
	Limited int    `json:"limited"`
	Errors  int    `json:"errors"`
	Status  string `json:"status"` // ok | rate-limited | error | skipped
	Detail  string `json:"detail,omitempty"`
}

// ArchiveCheck is one historical state lookup.
type ArchiveCheck struct {
	Name   string   `json:"name"`
	Block  uint64   `json:"block"`
	Status rpc.Kind `json:"status"`
	Detail string   `json:"detail,omitempty"`
}

// ArchiveResult classifies how much historical state the endpoint serves.
type ArchiveResult struct {
	Level  string         `json:"level"` // archive | deep | recent | full | head-only | unknown
	Checks []ArchiveCheck `json:"checks"`
}

// Archive levels.
const (
	ArchiveFull     = "archive"   // state at block 1 available
	ArchiveDeep     = "deep"      // state >= 100k blocks back
	ArchiveRecent   = "recent"    // state >= 1000 blocks back
	ArchiveNode     = "full"      // state >= 128 blocks back (geth default)
	ArchiveHeadOnly = "head-only" // none of the historical lookups worked
	ArchiveUnknown  = "unknown"
	ArchiveSkipped  = "skipped"
)

// WSResult reports the WebSocket newHeads subscription probe.
type WSResult struct {
	URL         string   `json:"url"`
	Status      string   `json:"status"` // ok | timeout | error | unsupported
	Connect     Duration `json:"connect_ms"`
	FirstHeader Duration `json:"first_header_ms"`
	Head        uint64   `json:"head,omitempty"`
	Error       string   `json:"error,omitempty"`
}

// Report is the result of a check run across several endpoints.
type Report struct {
	Version     string         `json:"version"`
	GeneratedAt time.Time      `json:"generated_at"`
	Chains      []ChainSummary `json:"chains"`
	Endpoints   []*Result      `json:"endpoints"`
	Violations  []Violation    `json:"violations"`
}

// ChainSummary holds the cross-endpoint values for one chain id. Lag and
// consistency are always computed among endpoints of the same chain.
type ChainSummary struct {
	ChainID          uint64 `json:"chain_id"`
	Endpoints        int    `json:"endpoints"`
	MaxHead          uint64 `json:"max_head"`
	ConsistencyBlock uint64 `json:"consistency_block"`
	MajorityHash     string `json:"majority_hash,omitempty"`
}

// Chain returns the summary for a chain id (nil if absent).
func (r *Report) Chain(id uint64) *ChainSummary {
	for i := range r.Chains {
		if r.Chains[i].ChainID == id {
			return &r.Chains[i]
		}
	}
	return nil
}

// Violation is a threshold breach found by Evaluate.
type Violation struct {
	Endpoint string `json:"endpoint"`
	Rule     string `json:"rule"` // max-lag | max-p95 | require | unreachable
	Message  string `json:"message"`
}

// MethodNames lists the method support matrix rows in display order.
var MethodNames = []string{
	"eth_getLogs",
	"eth_feeHistory",
	"eth_maxPriorityFeePerGas",
	"eth_getBlockReceipts",
	"eth_call(stateOverride)",
	"debug_traceCall",
	"trace_block",
	"eth_getProof",
}
