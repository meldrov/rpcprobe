// Package bench implements a small open-loop load generator for a single
// JSON-RPC method. It is a convenience, not a benchmarking suite.
package bench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/meldrov/rpcprobe/internal/probe"
	"github.com/meldrov/rpcprobe/internal/rpc"
)

// Options configures a bench run.
type Options struct {
	RPS      float64
	Duration time.Duration
	Method   string
	Params   []any
	// MaxInFlight caps concurrent requests (0 = unlimited).
	MaxInFlight int
}

// Result is the bench summary.
type Result struct {
	Endpoint    string         `json:"endpoint"`
	Method      string         `json:"method"`
	TargetRPS   float64        `json:"target_rps"`
	AchievedRPS float64        `json:"achieved_rps"`
	Duration    probe.Duration `json:"duration_ms"`
	Requests    int            `json:"requests"`
	Errors      int            `json:"errors"`
	ErrorRate   float64        `json:"error_rate"`
	Dropped     int            `json:"dropped"` // ticks skipped because MaxInFlight was reached
	Min         probe.Duration `json:"min_ms"`
	P50         probe.Duration `json:"p50_ms"`
	P95         probe.Duration `json:"p95_ms"`
	P99         probe.Duration `json:"p99_ms"`
	Max         probe.Duration `json:"max_ms"`
	ErrorKinds  map[string]int `json:"error_kinds,omitempty"`
}

// Run executes the open-loop load test: a request is started every 1/RPS
// seconds regardless of whether previous ones finished.
func Run(ctx context.Context, c *rpc.Client, opts Options) Result {
	if opts.RPS <= 0 {
		opts.RPS = 10
	}
	if opts.Duration <= 0 {
		opts.Duration = 10 * time.Second
	}
	if opts.Method == "" {
		opts.Method = "eth_blockNumber"
	}
	res := Result{Endpoint: c.URL(), Method: opts.Method, TargetRPS: opts.RPS, ErrorKinds: map[string]int{}}
	interval := time.Duration(float64(time.Second) / opts.RPS)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	deadline := time.After(opts.Duration)
	start := time.Now()

	var mu sync.Mutex
	var wg sync.WaitGroup
	var durs []time.Duration
	var inflight int

	fire := func() {
		mu.Lock()
		if opts.MaxInFlight > 0 && inflight >= opts.MaxInFlight {
			res.Dropped++
			mu.Unlock()
			return
		}
		inflight++
		mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.Now()
			_, err := c.Call(ctx, opts.Method, opts.Params...)
			d := time.Since(t)
			mu.Lock()
			defer mu.Unlock()
			inflight--
			res.Requests++
			if err != nil {
				res.Errors++
				res.ErrorKinds[errKind(err)]++
				return
			}
			durs = append(durs, d)
		}()
	}

loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-deadline:
			break loop
		case <-ticker.C:
			fire()
		}
	}
	wg.Wait()
	elapsed := time.Since(start)
	res.Duration = probe.Duration(elapsed)
	if elapsed > 0 {
		res.AchievedRPS = float64(res.Requests) / elapsed.Seconds()
	}
	if res.Requests > 0 {
		res.ErrorRate = float64(res.Errors) / float64(res.Requests)
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	if len(durs) > 0 {
		res.Min = probe.Duration(durs[0])
		res.P50 = probe.Duration(probe.Percentile(durs, 0.50))
		res.P95 = probe.Duration(probe.Percentile(durs, 0.95))
		res.P99 = probe.Duration(probe.Percentile(durs, 0.99))
		res.Max = probe.Duration(durs[len(durs)-1])
	}
	return res
}

func errKind(err error) string {
	var re *rpc.Error
	var he *rpc.HTTPError
	switch {
	case rpc.IsRateLimited(err):
		return "rate-limited"
	case rpc.IsTimeout(err):
		return "timeout"
	case errors.As(err, &he):
		return fmt.Sprintf("http-%d", he.StatusCode)
	case errors.As(err, &re):
		return fmt.Sprintf("rpc-%d", re.Code)
	default:
		return "transport"
	}
}

// WriteText prints a human-readable summary.
func WriteText(w io.Writer, r Result) {
	fmt.Fprintf(w, "bench %s %s\n", r.Endpoint, r.Method)
	fmt.Fprintf(w, "  duration      %s\n", r.Duration)
	fmt.Fprintf(w, "  target rps    %.2f\n", r.TargetRPS)
	fmt.Fprintf(w, "  achieved rps  %.2f\n", r.AchievedRPS)
	fmt.Fprintf(w, "  requests      %d (errors %d, %.1f%%, dropped %d)\n", r.Requests, r.Errors, r.ErrorRate*100, r.Dropped)
	fmt.Fprintf(w, "  latency       min %s  p50 %s  p95 %s  p99 %s  max %s\n", r.Min, r.P50, r.P95, r.P99, r.Max)
	if len(r.ErrorKinds) > 0 {
		keys := make([]string, 0, len(r.ErrorKinds))
		for k := range r.ErrorKinds {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fmt.Fprint(w, "  error kinds  ")
		for _, k := range keys {
			fmt.Fprintf(w, " %s=%d", k, r.ErrorKinds[k])
		}
		fmt.Fprintln(w)
	}
}

// WriteJSON prints the result as JSON.
func WriteJSON(w io.Writer, r Result) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}
