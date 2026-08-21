package probe_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/meldrov/rpcprobe/internal/probe"
	"github.com/meldrov/rpcprobe/internal/rpc"
	"github.com/meldrov/rpcprobe/internal/rpctest"
)

func testOpts() probe.Options {
	o := probe.DefaultOptions()
	o.Samples = 3
	o.Burst = 8
	o.Timeout = 2 * time.Second
	o.WSTimeout = time.Second
	o.SkipWS = true
	return o
}

func client(url string) *rpc.Client { return rpc.New(url, rpc.WithTimeout(2*time.Second)) }

func TestPercentiles(t *testing.T) {
	ms := func(xs ...int) []time.Duration {
		out := make([]time.Duration, len(xs))
		for i, x := range xs {
			out[i] = time.Duration(x) * time.Millisecond
		}
		return out
	}
	min, p50, p95, max := probe.Percentiles(ms(50, 10, 30, 20, 40, 60, 70, 80, 90, 100))
	if min.Std() != 10*time.Millisecond || max.Std() != 100*time.Millisecond {
		t.Fatalf("min/max = %s/%s", min, max)
	}
	if p50.Std() != 50*time.Millisecond {
		t.Fatalf("p50 = %s", p50)
	}
	if p95.Std() != 100*time.Millisecond {
		t.Fatalf("p95 = %s", p95)
	}
	if a, b, c, d := probe.Percentiles(nil); a != 0 || b != 0 || c != 0 || d != 0 {
		t.Fatal("empty percentiles should be zero")
	}
	if probe.Percentile(ms(5), 0.99) != 5*time.Millisecond {
		t.Fatal("single sample")
	}
}

func TestMajority(t *testing.T) {
	if m := probe.Majority([]string{"a", "b", "a", ""}); m != "a" {
		t.Fatalf("majority = %q", m)
	}
	if m := probe.Majority([]string{"b", "a"}); m != "a" {
		t.Fatalf("tie should be lexicographic, got %q", m)
	}
	if m := probe.Majority(nil); m != "" {
		t.Fatalf("empty = %q", m)
	}
}

func TestLogsRange(t *testing.T) {
	srv := rpctest.New(rpctest.EVMNode(1, 50000, "", 0, 1000))
	defer srv.Close()
	res := probe.LogsRange(context.Background(), client(srv.URL), 50000, probe.DefaultLogsRanges)
	if res.Status != rpc.OK || res.MaxRange != 1000 || res.FailedAt != 2000 {
		t.Fatalf("got %+v", res)
	}
	if !strings.Contains(res.Detail, "max block range") {
		t.Fatalf("detail should carry the last error, got %q", res.Detail)
	}

	// Unlimited range: the largest rung succeeds immediately.
	srv2 := rpctest.New(rpctest.EVMNode(1, 50000, "", 0, 0))
	defer srv2.Close()
	res = probe.LogsRange(context.Background(), client(srv2.URL), 50000, probe.DefaultLogsRanges)
	if res.Status != rpc.OK || res.MaxRange != 10000 || res.FailedAt != 0 {
		t.Fatalf("unlimited: got %+v", res)
	}
	if srv2.MethodCalls("eth_getLogs") != 1 {
		t.Fatalf("expected a single call, got %d", srv2.MethodCalls("eth_getLogs"))
	}

	// Method missing: ladder stops immediately.
	hs := rpctest.EVMNode(1, 50000, "", 0, 0)
	delete(hs, "eth_getLogs")
	srv3 := rpctest.New(hs)
	defer srv3.Close()
	res = probe.LogsRange(context.Background(), client(srv3.URL), 50000, probe.DefaultLogsRanges)
	if res.Status != rpc.Unsupported || srv3.MethodCalls("eth_getLogs") != 1 {
		t.Fatalf("missing: got %+v (%d calls)", res, srv3.MethodCalls("eth_getLogs"))
	}

	// Plan restriction (403) on every range: all rungs are tried, status error.
	hs = rpctest.EVMNode(1, 50000, "", 0, 0)
	hs["eth_getLogs"] = rpctest.Err(-32701, "Please specify an address in your request")
	srv4 := rpctest.New(hs)
	defer srv4.Close()
	res = probe.LogsRange(context.Background(), client(srv4.URL), 50000, probe.DefaultLogsRanges)
	if res.Status != rpc.Failed || res.MaxRange != 0 || srv4.MethodCalls("eth_getLogs") != len(probe.DefaultLogsRanges) {
		t.Fatalf("restricted: got %+v (%d calls)", res, srv4.MethodCalls("eth_getLogs"))
	}

	// Short chain: ranges are clamped to the head.
	srv5 := rpctest.New(rpctest.EVMNode(1, 50, "", 0, 0))
	defer srv5.Close()
	res = probe.LogsRange(context.Background(), client(srv5.URL), 50, probe.DefaultLogsRanges)
	if res.Status != rpc.OK || res.MaxRange != 50 {
		t.Fatalf("short chain: got %+v", res)
	}
}

func TestBatchSupport(t *testing.T) {
	srv := rpctest.New(rpctest.EVMNode(1, 100, "", 0, 0))
	defer srv.Close()
	srv.MaxBatch = 10
	res := probe.BatchSupport(context.Background(), client(srv.URL), probe.DefaultBatchSizes)
	if res.Status != rpc.OK || res.MaxSize != 10 || res.FailedAt != 25 {
		t.Fatalf("got %+v", res)
	}

	srv.MaxBatch = 0
	srv.BatchItemLimit = 50
	res = probe.BatchSupport(context.Background(), client(srv.URL), probe.DefaultBatchSizes)
	if res.Status != rpc.OK || res.MaxSize != 50 || res.FailedAt != 100 {
		t.Fatalf("per-item errors: got %+v", res)
	}

	srv.BatchItemLimit = 0
	res = probe.BatchSupport(context.Background(), client(srv.URL), probe.DefaultBatchSizes)
	if res.Status != rpc.OK || res.MaxSize != 100 || res.FailedAt != 0 {
		t.Fatalf("unlimited: got %+v", res)
	}

	srv.NoBatch = true
	res = probe.BatchSupport(context.Background(), client(srv.URL), probe.DefaultBatchSizes)
	if res.MaxSize != 0 || res.Status == rpc.OK {
		t.Fatalf("no batch: got %+v", res)
	}
}

func TestBurst(t *testing.T) {
	srv := rpctest.New(rpctest.EVMNode(1, 100, "", 0, 0))
	defer srv.Close()
	res := probe.Burst(context.Background(), client(srv.URL), 10)
	if res.Status != "ok" || res.OK != 10 {
		t.Fatalf("got %+v", res)
	}

	hs := rpctest.EVMNode(1, 100, "", 0, 0)
	hs["eth_blockNumber"] = func([]json.RawMessage) (any, *rpc.Error) {
		time.Sleep(50 * time.Millisecond)
		return "0x64", nil
	}
	lim := rpctest.New(hs)
	defer lim.Close()
	lim.RateLimitAfter = 3
	res = probe.Burst(context.Background(), client(lim.URL), 12)
	if res.Status != "rate-limited" || res.Limited == 0 || res.OK == 0 {
		t.Fatalf("http 429: got %+v", res)
	}
	lim.RateLimitRPC = true
	res = probe.Burst(context.Background(), client(lim.URL), 12)
	if res.Status != "rate-limited" || res.Limited == 0 {
		t.Fatalf("rpc -32005: got %+v", res)
	}
}

func TestArchiveDepth(t *testing.T) {
	cases := []struct {
		depth uint64
		want  string
	}{
		{0, probe.ArchiveFull},
		{200000, probe.ArchiveDeep},
		{5000, probe.ArchiveRecent},
		{128, probe.ArchiveNode},
		{1, probe.ArchiveHeadOnly},
	}
	for _, tc := range cases {
		srv := rpctest.New(rpctest.EVMNode(1, 1_000_000, "", tc.depth, 0))
		res := probe.ArchiveDepth(context.Background(), client(srv.URL), 1_000_000)
		srv.Close()
		if res.Level != tc.want {
			t.Errorf("depth %d: level %q, want %q (%+v)", tc.depth, res.Level, tc.want, res.Checks)
		}
	}
	// Short chain: deep checks are skipped, block 1 still works.
	srv := rpctest.New(rpctest.EVMNode(1, 500, "", 0, 0))
	defer srv.Close()
	res := probe.ArchiveDepth(context.Background(), client(srv.URL), 500)
	if res.Level != probe.ArchiveFull || len(res.Checks) != 4 {
		t.Fatalf("short chain: %+v", res)
	}
}

func TestMethodSupport(t *testing.T) {
	hs := rpctest.EVMNode(1, 1000, "", 0, 0)
	delete(hs, "trace_block")
	hs["debug_traceCall"] = rpctest.Err(-32000, "debug_traceCall is not available on the free tier")
	hs["eth_getProof"] = rpctest.Err(-32005, "rate limit exceeded")
	srv := rpctest.New(hs)
	defer srv.Close()
	m := probe.MethodSupport(context.Background(), client(srv.URL), 1000)
	want := map[string]rpc.Kind{
		"eth_feeHistory":           rpc.OK,
		"eth_maxPriorityFeePerGas": rpc.OK,
		"eth_getBlockReceipts":     rpc.OK,
		"eth_call(stateOverride)":  rpc.OK,
		"debug_traceCall":          rpc.Unsupported,
		"trace_block":              rpc.Unsupported,
		"eth_getProof":             rpc.RateLimited,
	}
	for k, v := range want {
		if m[k].Status != v {
			t.Errorf("%s = %v (%s), want %v", k, m[k].Status, m[k].Detail, v)
		}
	}

	// A node that accepts the call but ignores the override is reported as unsupported.
	hs["eth_call"] = rpctest.Static("0x")
	srv.Handle("eth_call", hs["eth_call"])
	m = probe.MethodSupport(context.Background(), client(srv.URL), 1000)
	if m["eth_call(stateOverride)"].Status != rpc.Unsupported {
		t.Fatalf("ignored override should be unsupported, got %+v", m["eth_call(stateOverride)"])
	}
}

func TestRunLagAndConsistency(t *testing.T) {
	good1 := rpctest.New(rpctest.EVMNode(1, 1000, "", 0, 0))
	good2 := rpctest.New(rpctest.EVMNode(1, 1000, "", 0, 0))
	lagging := rpctest.New(rpctest.EVMNode(1, 995, "", 0, 0))
	forked := rpctest.New(rpctest.EVMNode(1, 1000, "fork", 0, 0))
	other := rpctest.New(rpctest.EVMNode(8453, 5_000_000, "", 0, 0))
	defer good1.Close()
	defer good2.Close()
	defer lagging.Close()
	defer forked.Close()
	defer other.Close()

	eps := []probe.Endpoint{
		{Label: "good1", URL: good1.URL},
		{Label: "good2", URL: good2.URL},
		{Label: "lagging", URL: lagging.URL},
		{Label: "forked", URL: forked.URL},
		{Label: "dead", URL: "http://127.0.0.1:1"},
		{Label: "base", URL: other.URL},
	}
	opts := testOpts()
	opts.ConsistencyDepth = 10
	rep := probe.Run(context.Background(), eps, opts)

	if len(rep.Chains) != 2 || rep.Chains[0].ChainID != 1 || rep.Chains[1].ChainID != 8453 {
		t.Fatalf("chains = %+v", rep.Chains)
	}
	if rep.Chains[0].MaxHead != 1000 || rep.Chains[0].ConsistencyBlock != 990 {
		t.Fatalf("chain 1 summary = %+v", rep.Chains[0])
	}
	byLabel := map[string]*probe.Result{}
	for _, r := range rep.Endpoints {
		byLabel[r.Label] = r
	}
	if byLabel["lagging"].Lag != 5 || byLabel["good1"].Lag != 0 {
		t.Fatalf("lag: lagging=%d good1=%d", byLabel["lagging"].Lag, byLabel["good1"].Lag)
	}
	if byLabel["base"].Lag != 0 {
		t.Fatalf("other chain must not be compared to chain 1: lag=%d", byLabel["base"].Lag)
	}
	if byLabel["forked"].Consistency.Status != probe.ConsistencyInconsistent {
		t.Fatalf("forked consistency = %+v", byLabel["forked"].Consistency)
	}
	for _, l := range []string{"good1", "good2", "lagging"} {
		if byLabel[l].Consistency.Status != probe.ConsistencyConsistent {
			t.Fatalf("%s consistency = %+v", l, byLabel[l].Consistency)
		}
	}
	if byLabel["base"].Consistency.Status != probe.ConsistencyNA {
		t.Fatalf("single endpoint on its chain should be n/a, got %+v", byLabel["base"].Consistency)
	}
	if byLabel["dead"].Reachable || byLabel["dead"].Lag != -1 || byLabel["dead"].Error == "" {
		t.Fatalf("dead = %+v", byLabel["dead"])
	}
	if byLabel["good1"].Methods["eth_getLogs"].Status != rpc.OK || byLabel["good1"].Batch.MaxSize != 100 || byLabel["good1"].RateLimit.Status != "ok" {
		t.Fatalf("good1 deep probes: %+v", byLabel["good1"])
	}
	if byLabel["good1"].Archive.Level != probe.ArchiveFull {
		t.Fatalf("archive = %s", byLabel["good1"].Archive.Level)
	}
	if byLabel["good1"].ProbeDuration == 0 || byLabel["good1"].ClientVersion != "FakeNode/v0.0.1" {
		t.Fatalf("basics: %+v", byLabel["good1"])
	}

	// Thresholds.
	vs := probe.Evaluate(rep, probe.Thresholds{MaxLag: 2, MaxP95: time.Second, Require: []string{"eth_getLogs", "trace_block", "batch"}, FailUnreachable: true})
	rules := map[string]int{}
	for _, v := range vs {
		rules[v.Endpoint+"/"+v.Rule]++
	}
	if rules["lagging/max-lag"] != 1 || rules["dead/unreachable"] != 1 {
		t.Fatalf("violations = %+v", vs)
	}
	if rules["good1/require"] != 0 || rules["forked/require"] != 0 {
		t.Fatalf("fake nodes support everything required: %+v", vs)
	}
	vs = probe.Evaluate(rep, probe.Thresholds{MaxLag: -1, Require: []string{"ws", "consistent"}})
	for _, v := range vs {
		if v.Endpoint == "forked" && v.Rule == "require" && strings.Contains(v.Message, "consistent") {
			goto ok
		}
	}
	t.Fatalf("expected consistent violation for forked, got %+v", vs)
ok:
	// The JSON form must round-trip through the documented schema.
	b, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	var back probe.Report
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if len(back.Endpoints) != len(rep.Endpoints) || back.Chains[0].MaxHead != 1000 {
		t.Fatal("json round trip lost data")
	}
}

func TestRunSkipMethodsAndDeadEndpointOnly(t *testing.T) {
	srv := rpctest.New(rpctest.EVMNode(1, 1000, "", 0, 0))
	defer srv.Close()
	opts := testOpts()
	opts.SkipMethods = true
	rep := probe.Run(context.Background(), []probe.Endpoint{{Label: "x", URL: srv.URL}}, opts)
	r := rep.Endpoints[0]
	if len(r.Methods) != 0 || r.RateLimit.Status != "skipped" {
		t.Fatalf("quick mode should skip deep probes: %+v", r)
	}
	if r.Consistency.Status != probe.ConsistencyNA {
		t.Fatalf("single endpoint consistency = %+v", r.Consistency)
	}
	rep = probe.Run(context.Background(), []probe.Endpoint{{Label: "dead", URL: "http://127.0.0.1:1"}}, opts)
	if len(rep.Chains) != 0 || rep.Endpoints[0].Reachable {
		t.Fatalf("dead-only run: %+v", rep)
	}
}

func TestParseEndpoint(t *testing.T) {
	ep, err := probe.ParseEndpoint("https://eth.example.org/v1")
	if err != nil || ep.Label != "eth.example.org" || ep.URL != "https://eth.example.org/v1" || ep.WSURL != "" {
		t.Fatalf("plain: %+v %v", ep, err)
	}
	ep, err = probe.ParseEndpoint("node=wss://eth.example.org/ws")
	if err != nil || ep.Label != "node" || ep.URL != "https://eth.example.org/ws" || ep.WSURL != "wss://eth.example.org/ws" {
		t.Fatalf("ws: %+v %v", ep, err)
	}
	ep, err = probe.ParseEndpoint("a=http://localhost:8545 ws://localhost:8546")
	if err != nil || ep.URL != "http://localhost:8545" || ep.WSURL != "ws://localhost:8546" {
		t.Fatalf("pair: %+v %v", ep, err)
	}
	for _, bad := range []string{"", "ftp://x", "nohost", "a=https://x https://notws"} {
		if _, err := probe.ParseEndpoint(bad); err == nil {
			t.Errorf("%q should fail", bad)
		}
	}
	eps, err := probe.ParseEndpointsFile(strings.NewReader(`
# comment
one=https://one.example   # trailing comment
https://two.example
https://two.example

`))
	if err != nil || len(eps) != 3 {
		t.Fatalf("file: %+v %v", eps, err)
	}
	probe.DedupeLabels(eps)
	if eps[1].Label != "two.example" || eps[2].Label != "two.example#2" {
		t.Fatalf("dedupe: %+v", eps)
	}
	if _, err := probe.ParseEndpointsFile(strings.NewReader("bogus")); err == nil || !strings.Contains(err.Error(), "line 1") {
		t.Fatalf("bad line should report line number: %v", err)
	}
}

func TestSubscribeUnreachable(t *testing.T) {
	res := probe.Subscribe(context.Background(), "ws://127.0.0.1:1", time.Second, time.Second, "test")
	if res.Status == "ok" || res.Error == "" {
		t.Fatalf("got %+v", res)
	}
}

func TestDurationJSON(t *testing.T) {
	b, _ := json.Marshal(probe.Duration(1500 * time.Microsecond))
	if string(b) != "1.500" {
		t.Fatalf("marshal = %s", b)
	}
	var d probe.Duration
	if err := json.Unmarshal([]byte("2.5"), &d); err != nil || d.Std() != 2500*time.Microsecond {
		t.Fatalf("unmarshal = %v %v", d, err)
	}
	if probe.FormatDuration(0) != "-" || probe.FormatDuration(42*time.Millisecond) != "42ms" || probe.FormatDuration(1500*time.Millisecond) != "1.50s" {
		t.Fatal("format")
	}
}
