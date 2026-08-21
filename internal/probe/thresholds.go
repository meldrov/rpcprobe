package probe

import (
	"fmt"
	"strings"
	"time"

	"github.com/meldrov/rpcprobe/internal/rpc"
)

// Thresholds are the CI/alerting rules applied to a Report.
type Thresholds struct {
	// MaxLag is the maximum tolerated lag in blocks; negative disables the rule.
	MaxLag int64
	// MaxP95 is the maximum tolerated p95 latency; zero disables the rule.
	MaxP95 time.Duration
	// Require lists method matrix names (e.g. eth_getLogs, debug_traceCall) or
	// the pseudo-names batch, ws, archive, consistent that every endpoint must support.
	Require []string
	// FailUnreachable adds a violation for unreachable endpoints (default true in CLI).
	FailUnreachable bool
}

// Evaluate checks every endpoint against the thresholds and stores the
// violations in the report (rep.Violations is always non-nil afterwards).
func Evaluate(rep *Report, th Thresholds) []Violation {
	vs := []Violation{}
	for _, r := range rep.Endpoints {
		if !r.Reachable {
			if th.FailUnreachable {
				vs = append(vs, Violation{Endpoint: r.Label, Rule: "unreachable", Message: r.Error})
			}
			continue
		}
		if th.MaxLag >= 0 && r.Lag > th.MaxLag {
			vs = append(vs, Violation{Endpoint: r.Label, Rule: "max-lag",
				Message: fmt.Sprintf("lag %d blocks > %d", r.Lag, th.MaxLag)})
		}
		if th.MaxP95 > 0 {
			if r.Latency.Samples > 0 && r.Latency.Errors == r.Latency.Samples {
				vs = append(vs, Violation{Endpoint: r.Label, Rule: "max-p95", Message: "all latency samples failed"})
			} else if r.Latency.P95.Std() > th.MaxP95 {
				vs = append(vs, Violation{Endpoint: r.Label, Rule: "max-p95",
					Message: fmt.Sprintf("p95 %s > %s", r.Latency.P95, FormatDuration(th.MaxP95))})
			}
		}
		for _, req := range th.Require {
			req = strings.TrimSpace(req)
			if req == "" {
				continue
			}
			if ok, why := r.Supports(req); !ok {
				vs = append(vs, Violation{Endpoint: r.Label, Rule: "require", Message: req + ": " + why})
			}
		}
	}
	rep.Violations = vs
	return vs
}

// Supports reports whether the endpoint satisfies a --require name.
func (r *Result) Supports(name string) (bool, string) {
	switch strings.ToLower(name) {
	case "batch":
		if r.Batch.Status == rpc.OK && r.Batch.MaxSize > 0 {
			return true, ""
		}
		return false, "batch " + r.Batch.Status.String()
	case "ws", "websocket":
		if r.WS == nil {
			return false, "no websocket url"
		}
		if r.WS.Status == "ok" {
			return true, ""
		}
		return false, "ws " + r.WS.Status
	case "archive":
		if r.Archive.Level == ArchiveFull {
			return true, ""
		}
		return false, "archive level " + r.Archive.Level
	case "consistent":
		if r.Consistency.Status == ConsistencyConsistent || r.Consistency.Status == ConsistencyNA {
			return true, ""
		}
		return false, r.Consistency.Status
	}
	// Method matrix; accept a few aliases.
	key := name
	switch strings.ToLower(name) {
	case "eth_call_stateoverride", "stateoverride", "eth_call(stateoverride)":
		key = "eth_call(stateOverride)"
	case "debug_tracecall", "debug":
		key = "debug_traceCall"
	case "trace":
		key = "trace_block"
	}
	mr, ok := r.Methods[key]
	if !ok {
		for k := range r.Methods {
			if strings.EqualFold(k, key) {
				mr, ok = r.Methods[k], true
				break
			}
		}
	}
	if !ok {
		return false, "unknown method name"
	}
	if mr.Status == rpc.OK {
		return true, ""
	}
	return false, mr.Status.String()
}
