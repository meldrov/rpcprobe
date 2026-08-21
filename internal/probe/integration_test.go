package probe_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/meldrov/rpcprobe/internal/probe"
)

// TestIntegrationPublicEndpoints hits real public endpoints. Enable with
// RPCPROBE_INTEGRATION=1; it is skipped by default so `go test ./...`
// works offline. Public gateways change their policies often, so the
// assertions are deliberately loose.
func TestIntegrationPublicEndpoints(t *testing.T) {
	if os.Getenv("RPCPROBE_INTEGRATION") == "" {
		t.Skip("set RPCPROBE_INTEGRATION=1 to run")
	}
	eps := []probe.Endpoint{
		{Label: "publicnode", URL: "https://ethereum-rpc.publicnode.com", WSURL: "wss://ethereum-rpc.publicnode.com"},
		{Label: "drpc", URL: "https://eth.drpc.org"},
		{Label: "flashbots", URL: "https://rpc.flashbots.net"},
	}
	opts := probe.DefaultOptions()
	opts.Samples = 3
	opts.Burst = 5
	opts.WSTimeout = 45 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	rep := probe.Run(ctx, eps, opts)

	reachable := 0
	for _, r := range rep.Endpoints {
		t.Logf("%s: reachable=%v chain=%d head=%d lag=%d p50=%s consistency=%s logs=%+v batch=%+v burst=%s archive=%s err=%q",
			r.Label, r.Reachable, r.ChainID, r.Head, r.Lag, r.Latency.P50, r.Consistency.Status, r.GetLogs, r.Batch, r.RateLimit.Status, r.Archive.Level, r.Error)
		if r.WS != nil {
			t.Logf("%s ws: %+v", r.Label, *r.WS)
		}
		if r.Reachable {
			reachable++
			if r.ChainID != 1 {
				t.Errorf("%s: chain id %d, want 1", r.Label, r.ChainID)
			}
			if r.Head == 0 {
				t.Errorf("%s: head 0", r.Label)
			}
		}
	}
	if reachable == 0 {
		t.Fatal("no public endpoint reachable")
	}
	if cs := rep.Chain(1); cs == nil || cs.MaxHead == 0 {
		t.Fatalf("chain summary missing: %+v", rep.Chains)
	}
}
