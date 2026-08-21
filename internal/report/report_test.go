package report_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/meldrov/rpcprobe/internal/probe"
	"github.com/meldrov/rpcprobe/internal/report"
	"github.com/meldrov/rpcprobe/internal/rpctest"
)

func sampleReport(t *testing.T) *probe.Report {
	t.Helper()
	a := rpctest.New(rpctest.EVMNode(1, 2000, "", 0, 1000))
	b := rpctest.New(rpctest.EVMNode(1, 1990, "fork", 128, 0))
	t.Cleanup(a.Close)
	t.Cleanup(b.Close)
	a.MaxBatch = 10
	opts := probe.DefaultOptions()
	opts.Samples = 2
	opts.Burst = 4
	opts.Timeout = 2 * time.Second
	opts.SkipWS = true
	rep := probe.Run(context.Background(), []probe.Endpoint{
		{Label: "alpha", URL: a.URL},
		{Label: "beta", URL: b.URL, WSURL: "wss://beta.invalid"},
		{Label: "dead", URL: "http://127.0.0.1:1"},
	}, opts)
	rep.Version = "test"
	probe.Evaluate(rep, probe.Thresholds{MaxLag: 5, FailUnreachable: true})
	return rep
}

func TestJSONSchema(t *testing.T) {
	rep := sampleReport(t)
	var buf bytes.Buffer
	if err := report.JSON(&buf, rep); err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(buf.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"version", "generated_at", "chains", "endpoints", "violations"} {
		if _, ok := doc[k]; !ok {
			t.Errorf("top-level key %q missing", k)
		}
	}
	eps := doc["endpoints"].([]any)
	if len(eps) != 3 {
		t.Fatalf("endpoints = %d", len(eps))
	}
	ep := eps[0].(map[string]any)
	for _, k := range []string{"label", "url", "reachable", "chain_id", "client_version", "head", "lag", "latency",
		"consistency", "methods", "get_logs", "batch", "rate_limit", "archive", "probe_duration_ms"} {
		if _, ok := ep[k]; !ok {
			t.Errorf("endpoint key %q missing", k)
		}
	}
	lat := ep["latency"].(map[string]any)
	for _, k := range []string{"samples", "errors", "min_ms", "p50_ms", "p95_ms", "max_ms"} {
		if _, ok := lat[k]; !ok {
			t.Errorf("latency key %q missing", k)
		}
	}
	methods := ep["methods"].(map[string]any)
	for _, name := range probe.MethodNames {
		m, ok := methods[name].(map[string]any)
		if !ok {
			t.Errorf("method %q missing", name)
			continue
		}
		if _, ok := m["status"].(string); !ok {
			t.Errorf("method %q status should be a string", name)
		}
	}
	if methods["eth_feeHistory"].(map[string]any)["status"] != "ok" {
		t.Errorf("eth_feeHistory status = %v", methods["eth_feeHistory"])
	}
	gl := ep["get_logs"].(map[string]any)
	if gl["max_range"].(float64) != 1000 || gl["failed_at"].(float64) != 2000 {
		t.Errorf("get_logs = %v", gl)
	}
	if ep["batch"].(map[string]any)["max_size"].(float64) != 10 {
		t.Errorf("batch = %v", ep["batch"])
	}
	chains := doc["chains"].([]any)
	if len(chains) != 1 || chains[0].(map[string]any)["max_head"].(float64) != 2000 {
		t.Errorf("chains = %v", chains)
	}
	vs := doc["violations"].([]any)
	if len(vs) != 2 { // beta lags 10 > 5, dead unreachable
		t.Errorf("violations = %v", vs)
	}
	dead := eps[2].(map[string]any)
	if dead["reachable"].(bool) || dead["error"] == "" || dead["lag"].(float64) != -1 {
		t.Errorf("dead = %v", dead)
	}
}

func TestTextAndMarkdown(t *testing.T) {
	rep := sampleReport(t)
	var buf bytes.Buffer
	if err := report.Text(&buf, rep); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{"ENDPOINT", "alpha", "beta", "dead", "inconsistent", "eth_getLogs", "<=1000", ">=10", "unreachable", "violations:", "summary: 2/3 reachable"} {
		if !strings.Contains(out, want) {
			t.Errorf("text output missing %q:\n%s", want, out)
		}
	}
	buf.Reset()
	if err := report.Markdown(&buf, rep); err != nil {
		t.Fatal(err)
	}
	md := buf.String()
	if !strings.Contains(md, "| ENDPOINT |") || !strings.Contains(md, "| `eth_feeHistory` |") || !strings.Contains(md, "**dead**") {
		t.Errorf("markdown output:\n%s", md)
	}
	f, err := report.ParseFormat("md")
	if err != nil || f != report.FormatMarkdown {
		t.Fatal("ParseFormat md")
	}
	if _, err := report.ParseFormat("xml"); err == nil {
		t.Fatal("xml should fail")
	}
	buf.Reset()
	if err := report.Write(&buf, rep, report.FormatJSON); err != nil || !json.Valid(buf.Bytes()) {
		t.Fatal("Write json")
	}
}
