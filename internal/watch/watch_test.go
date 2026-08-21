package watch_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/meldrov/rpcprobe/internal/probe"
	"github.com/meldrov/rpcprobe/internal/rpctest"
	"github.com/meldrov/rpcprobe/internal/watch"
)

func TestOnceAndMetrics(t *testing.T) {
	a := rpctest.New(rpctest.EVMNode(1, 1000, "", 0, 0))
	b := rpctest.New(rpctest.EVMNode(1, 997, "fork", 0, 0))
	c := rpctest.New(rpctest.EVMNode(1, 1000, "", 0, 0))
	defer a.Close()
	defer b.Close()
	defer c.Close()
	w := watch.New([]probe.Endpoint{
		{Label: "a", URL: a.URL}, {Label: "b", URL: b.URL}, {Label: "c", URL: c.URL}, {Label: "dead", URL: "http://127.0.0.1:1"},
	}, watch.Options{Samples: 2, ConsistencyDepth: 10, Timeout: time.Second, Interval: time.Hour})
	rd := w.Once(context.Background())
	if rd.Round != 1 || len(rd.Chains) != 1 || rd.Chains[0].MaxHead != 1000 || rd.Chains[0].ConsistencyBlock != 990 {
		t.Fatalf("round = %+v", rd)
	}
	st := map[string]watch.EndpointStatus{}
	for _, e := range rd.Endpoints {
		st[e.Label] = e
	}
	if !st["a"].Up || st["a"].Lag != 0 || st["a"].Consistency != probe.ConsistencyConsistent || st["a"].ChainID != 1 {
		t.Fatalf("a = %+v", st["a"])
	}
	if st["b"].Lag != 3 || st["b"].Consistency != probe.ConsistencyInconsistent {
		t.Fatalf("b = %+v", st["b"])
	}
	if st["dead"].Up || st["dead"].Errors != 2 || st["dead"].ErrorsTotal != 2 || st["dead"].Consistency != probe.ConsistencyNA {
		t.Fatalf("dead = %+v", st["dead"])
	}
	rd = w.Once(context.Background())
	for _, e := range rd.Endpoints {
		if e.Label == "dead" && e.ErrorsTotal != 4 {
			t.Fatalf("errors should accumulate: %+v", e)
		}
	}

	var buf bytes.Buffer
	if err := w.Metrics().Render(&buf); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{
		"# TYPE rpcprobe_up gauge",
		`rpcprobe_up{endpoint="a",chain="1"} 1`,
		`rpcprobe_up{endpoint="dead",chain="0"} 0`,
		`rpcprobe_head_block{endpoint="a",chain="1"} 1000`,
		`rpcprobe_lag_blocks{endpoint="b",chain="1"} 3`,
		`rpcprobe_latency_seconds{endpoint="a",chain="1",quantile="0.5"} `,
		`rpcprobe_latency_seconds{endpoint="a",chain="1",quantile="0.95"} `,
		`rpcprobe_errors_total{endpoint="dead",chain="0"} 4`,
		`rpcprobe_consistent{endpoint="a",chain="1"} 1`,
		`rpcprobe_consistent{endpoint="b",chain="1"} 0`,
		`rpcprobe_max_head_block{chain="1"} 1000`,
		"rpcprobe_round 2",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, `rpcprobe_head_block{endpoint="dead"`) {
		t.Error("down endpoints must not export a head block")
	}
	// Every non-comment line must be "name{labels} value".
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		if parts := strings.Fields(line); len(parts) != 2 {
			t.Errorf("malformed exposition line %q", line)
		}
	}
	srv := httptest.NewServer(w.Metrics())
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("content-type = %q", ct)
	}
}

func TestRunJSONLinesAndRounds(t *testing.T) {
	a := rpctest.New(rpctest.EVMNode(1, 1000, "", 0, 0))
	defer a.Close()
	w := watch.New([]probe.Endpoint{{Label: "a", URL: a.URL}}, watch.Options{
		Samples: 1, Interval: 10 * time.Millisecond, Timeout: time.Second, JSONLines: true, Rounds: 3, Prometheus: "127.0.0.1:0",
	})
	var buf bytes.Buffer
	if err := w.Run(context.Background(), &buf); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("want 3 json lines, got %d:\n%s", len(lines), buf.String())
	}
	var rd watch.Round
	if err := json.Unmarshal([]byte(lines[2]), &rd); err != nil || rd.Round != 3 || len(rd.Endpoints) != 1 {
		t.Fatalf("line 3 = %s (%v)", lines[2], err)
	}

	// Table mode, no TTY.
	buf.Reset()
	w = watch.New([]probe.Endpoint{{Label: "a", URL: a.URL}}, watch.Options{Samples: 1, Interval: 10 * time.Millisecond, Timeout: time.Second, NoTTY: true, Rounds: 1})
	if err := w.Run(context.Background(), &buf); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "ENDPOINT") || !strings.Contains(buf.String(), "round 1") || strings.Contains(buf.String(), "\033[") {
		t.Fatalf("table output:\n%s", buf.String())
	}

	// Cancellation stops an endless run.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	w = watch.New([]probe.Endpoint{{Label: "a", URL: a.URL}}, watch.Options{Samples: 1, Interval: 10 * time.Millisecond, Timeout: time.Second, NoTTY: true})
	if err := w.Run(ctx, &buf); err != nil {
		t.Fatal(err)
	}
}
