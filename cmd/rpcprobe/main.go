// Command rpcprobe is dig/mtr for EVM JSON-RPC providers: it probes a set of
// endpoints and reports who is lagging, who is inconsistent and who does not
// support the methods you need.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/meldrov/rpcprobe/internal/bench"
	"github.com/meldrov/rpcprobe/internal/probe"
	"github.com/meldrov/rpcprobe/internal/report"
	"github.com/meldrov/rpcprobe/internal/rpc"
	"github.com/meldrov/rpcprobe/internal/watch"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const (
	exitOK    = 0
	exitFail  = 1
	exitUsage = 2
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func usage(w io.Writer) {
	fmt.Fprintf(w, `rpcprobe %s - dig/mtr for EVM JSON-RPC providers

Usage:
  rpcprobe check  [flags] <endpoint>...   one-shot probe: latency, lag, consistency, method support
  rpcprobe watch  [flags] <endpoint>...   continuous monitoring with optional Prometheus /metrics
  rpcprobe bench  [flags] <endpoint>      light open-loop load test of one method
  rpcprobe version                        print version

Endpoints are URLs (http, https, ws, wss) optionally prefixed with "label=".
Run "rpcprobe <command> -h" for the flags of each command.
`, version)
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return exitUsage
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch args[0] {
	case "check":
		return cmdCheck(ctx, args[1:], stdout, stderr)
	case "watch":
		return cmdWatch(ctx, args[1:], stdout, stderr)
	case "bench":
		return cmdBench(ctx, args[1:], stdout, stderr)
	case "version", "--version", "-v":
		fmt.Fprintf(stdout, "rpcprobe %s (%s, %s/%s)\n", version, runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return exitOK
	case "help", "-h", "--help":
		usage(stdout)
		return exitOK
	default:
		fmt.Fprintf(stderr, "rpcprobe: unknown command %q\n\n", args[0])
		usage(stderr)
		return exitUsage
	}
}

// parseInterspersed parses flags that may appear before or after positional
// arguments (the stdlib flag package stops at the first positional).
func parseInterspersed(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return positional, nil
		}
		// rest[0] is a positional argument; keep it and continue parsing.
		positional = append(positional, rest[0])
		args = rest[1:]
		if len(args) == 0 {
			return positional, nil
		}
		if args[0] == "--" {
			return append(positional, args[1:]...), nil
		}
	}
}

// stringList is a repeatable string flag.
type stringList []string

func (s *stringList) String() string     { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error { *s = append(*s, v); return nil }

// loadEndpoints merges positional endpoints and --endpoints files and applies --ws overrides.
func loadEndpoints(args []string, files []string, ws []string) ([]probe.Endpoint, error) {
	var eps []probe.Endpoint
	for _, f := range files {
		var r io.ReadCloser
		if f == "-" {
			r = io.NopCloser(os.Stdin)
		} else {
			fh, err := os.Open(f)
			if err != nil {
				return nil, err
			}
			r = fh
		}
		got, err := probe.ParseEndpointsFile(r)
		r.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		eps = append(eps, got...)
	}
	for _, a := range args {
		ep, err := probe.ParseEndpoint(a)
		if err != nil {
			return nil, err
		}
		eps = append(eps, ep)
	}
	if len(eps) == 0 {
		return nil, errors.New("no endpoints given (pass URLs as arguments or --endpoints FILE)")
	}
	probe.DedupeLabels(eps)
	// --ws values: "label=wss://..." binds to a label, a bare URL binds to the
	// next endpoint (in order) that has no WebSocket URL yet.
	next := 0
	for _, w := range ws {
		if i := strings.Index(w, "="); i > 0 && !strings.Contains(w[:i], "/") && !strings.Contains(w[:i], ":") {
			label, u := w[:i], w[i+1:]
			found := false
			for j := range eps {
				if eps[j].Label == label {
					eps[j].WSURL = u
					found = true
				}
			}
			if !found {
				return nil, fmt.Errorf("--ws %q: no endpoint labelled %q", w, label)
			}
			continue
		}
		for next < len(eps) && eps[next].WSURL != "" {
			next++
		}
		if next >= len(eps) {
			return nil, fmt.Errorf("--ws %q: more WebSocket URLs than endpoints", w)
		}
		eps[next].WSURL = w
		next++
	}
	for _, ep := range eps {
		if ep.WSURL != "" && !strings.HasPrefix(strings.ToLower(ep.WSURL), "ws") {
			return nil, fmt.Errorf("WebSocket URL %q must use ws:// or wss://", ep.WSURL)
		}
	}
	return eps, nil
}

func cmdCheck(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("check", flag.ContinueOnError)
	fs.SetOutput(stderr)
	opts := probe.DefaultOptions()
	opts.UserAgent = "rpcprobe/" + version
	var files, ws stringList
	var (
		jsonOut   = fs.Bool("json", false, "output JSON (same as --format=json)")
		format    = fs.String("format", "text", "output format: text, json, markdown")
		maxLag    = fs.Int64("max-lag", -1, "fail (exit 1) if any endpoint lags more than N blocks behind the max head")
		maxP95    = fs.Duration("max-p95", 0, "fail (exit 1) if any endpoint's p95 latency exceeds this (e.g. 500ms)")
		require   = fs.String("require", "", "comma-separated methods every endpoint must support (e.g. eth_getLogs,debug_traceCall,batch,ws,archive)")
		quick     = fs.Bool("quick", false, "skip the method matrix, getLogs, archive, batch and burst probes")
		skipBurst = fs.Bool("no-burst", false, "skip the rate-limit burst probe")
		noWS      = fs.Bool("no-ws", false, "skip the WebSocket probe")
		logsLad   = fs.String("logs-ranges", joinU64(probe.DefaultLogsRanges), "comma-separated eth_getLogs block ranges to try, largest first")
		batchLad  = fs.String("batch-sizes", joinInt(probe.DefaultBatchSizes), "comma-separated batch sizes to try, smallest first")
	)
	fs.Var(&files, "endpoints", "file with one endpoint per line (label=url [wsurl]; # comments); repeatable; - for stdin")
	fs.Var(&ws, "ws", "WebSocket URL for an endpoint, as label=wss://... or positional; repeatable")
	fs.IntVar(&opts.Samples, "samples", opts.Samples, "number of eth_blockNumber latency samples")
	fs.Uint64Var(&opts.ConsistencyDepth, "consistency-depth", opts.ConsistencyDepth, "compare block hashes at max head minus this depth")
	fs.IntVar(&opts.Burst, "burst", opts.Burst, "concurrent requests for the rate-limit probe")
	fs.DurationVar(&opts.Timeout, "timeout", opts.Timeout, "per-call timeout")
	fs.DurationVar(&opts.WSTimeout, "ws-timeout", opts.WSTimeout, "max wait for the first newHeads notification")
	fs.Usage = func() {
		fmt.Fprintf(stderr, `Usage: rpcprobe check [flags] <endpoint>...

Probes every endpoint concurrently and prints a report. Exit code is 1 when
any endpoint is unreachable or violates --max-lag / --max-p95 / --require,
2 on usage errors, 0 otherwise.

Flags:
`)
		fs.PrintDefaults()
	}
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	f, err := report.ParseFormat(*format)
	if err != nil {
		fmt.Fprintln(stderr, "rpcprobe:", err)
		return exitUsage
	}
	if *jsonOut {
		f = report.FormatJSON
	}
	eps, err := loadEndpoints(pos, files, ws)
	if err != nil {
		fmt.Fprintln(stderr, "rpcprobe:", err)
		return exitUsage
	}
	if opts.LogsRanges, err = parseU64List(*logsLad); err != nil {
		fmt.Fprintln(stderr, "rpcprobe: --logs-ranges:", err)
		return exitUsage
	}
	if opts.BatchSizes, err = parseIntList(*batchLad); err != nil {
		fmt.Fprintln(stderr, "rpcprobe: --batch-sizes:", err)
		return exitUsage
	}
	opts.SkipMethods = *quick
	opts.SkipBurst = *skipBurst
	opts.SkipWS = *noWS

	if f == report.FormatText {
		fmt.Fprintf(stderr, "probing %d endpoint(s)...\n", len(eps))
	}
	rep := probe.Run(ctx, eps, opts)
	rep.Version = version
	th := probe.Thresholds{MaxLag: *maxLag, MaxP95: *maxP95, FailUnreachable: true}
	if *require != "" {
		th.Require = strings.Split(*require, ",")
	}
	probe.Evaluate(rep, th)
	if err := report.Write(stdout, rep, f); err != nil {
		fmt.Fprintln(stderr, "rpcprobe:", err)
		return exitFail
	}
	if len(rep.Violations) > 0 {
		return exitFail
	}
	return exitOK
}

func cmdWatch(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var files stringList
	opts := watch.Options{UserAgent: "rpcprobe/" + version}
	fs.Var(&files, "endpoints", "file with one endpoint per line; repeatable")
	fs.DurationVar(&opts.Interval, "interval", 15*time.Second, "time between rounds")
	fs.IntVar(&opts.Samples, "samples", 3, "eth_blockNumber latency samples per round")
	fs.Uint64Var(&opts.ConsistencyDepth, "consistency-depth", 10, "compare block hashes at max head minus this depth")
	fs.DurationVar(&opts.Timeout, "timeout", 10*time.Second, "per-call timeout")
	fs.BoolVar(&opts.NoTTY, "no-tty", false, "print a timestamped block per round instead of redrawing the table")
	fs.BoolVar(&opts.JSONLines, "json-lines", false, "emit one JSON object per round on stdout")
	fs.StringVar(&opts.Prometheus, "prometheus", "", "serve Prometheus metrics on this address (e.g. :9090)")
	fs.IntVar(&opts.Rounds, "rounds", 0, "stop after this many rounds (0 = run until interrupted)")
	fs.Usage = func() {
		fmt.Fprintf(stderr, `Usage: rpcprobe watch [flags] <endpoint>...

Re-probes latency, head, lag, error rate and consistency every --interval
and prints a refreshing table. Stop with Ctrl-C.

Flags:
`)
		fs.PrintDefaults()
	}
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	eps, err := loadEndpoints(pos, files, nil)
	if err != nil {
		fmt.Fprintln(stderr, "rpcprobe:", err)
		return exitUsage
	}
	if !opts.NoTTY && !isTerminal(stdout) {
		opts.NoTTY = true
	}
	w := watch.New(eps, opts)
	if err := w.Run(ctx, stdout); err != nil {
		fmt.Fprintln(stderr, "rpcprobe:", err)
		return exitFail
	}
	return exitOK
}

func cmdBench(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		rps      = fs.Float64("rps", 10, "requests per second to attempt (open loop)")
		duration = fs.Duration("duration", 10*time.Second, "test duration")
		method   = fs.String("method", "eth_blockNumber", "JSON-RPC method to call")
		params   = fs.String("params", "[]", "JSON array of params")
		timeout  = fs.Duration("timeout", 10*time.Second, "per-call timeout")
		inflight = fs.Int("max-inflight", 0, "cap on concurrent requests (0 = unlimited)")
		jsonOut  = fs.Bool("json", false, "output JSON")
	)
	fs.Usage = func() {
		fmt.Fprintf(stderr, `Usage: rpcprobe bench [flags] <endpoint>

Sends --method at --rps for --duration and reports p50/p95/p99, error rate
and achieved RPS. This is a convenience check, not a load-testing suite.

Flags:
`)
		fs.PrintDefaults()
	}
	pos, err := parseInterspersed(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if len(pos) != 1 {
		fmt.Fprintln(stderr, "rpcprobe: bench takes exactly one endpoint")
		return exitUsage
	}
	ep, err := probe.ParseEndpoint(pos[0])
	if err != nil {
		fmt.Fprintln(stderr, "rpcprobe:", err)
		return exitUsage
	}
	var p []any
	if err := json.Unmarshal([]byte(*params), &p); err != nil {
		fmt.Fprintf(stderr, "rpcprobe: --params must be a JSON array: %v\n", err)
		return exitUsage
	}
	c := rpc.New(ep.URL, rpc.WithTimeout(*timeout), rpc.WithUserAgent("rpcprobe/"+version))
	if !*jsonOut {
		fmt.Fprintf(stderr, "bench %s: %s at %.1f rps for %s...\n", ep.Label, *method, *rps, *duration)
	}
	res := bench.Run(ctx, c, bench.Options{RPS: *rps, Duration: *duration, Method: *method, Params: p, MaxInFlight: *inflight})
	if *jsonOut {
		if err := bench.WriteJSON(stdout, res); err != nil {
			fmt.Fprintln(stderr, "rpcprobe:", err)
			return exitFail
		}
	} else {
		bench.WriteText(stdout, res)
	}
	if res.Requests > 0 && res.Errors == res.Requests {
		return exitFail
	}
	return exitOK
}

func joinU64(xs []uint64) string {
	parts := make([]string, len(xs))
	for i, x := range xs {
		parts[i] = strconv.FormatUint(x, 10)
	}
	return strings.Join(parts, ",")
}

func joinInt(xs []int) string {
	parts := make([]string, len(xs))
	for i, x := range xs {
		parts[i] = strconv.Itoa(x)
	}
	return strings.Join(parts, ",")
}

func parseU64List(s string) ([]uint64, error) {
	var out []uint64
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.ParseUint(p, 10, 64)
		if err != nil || n == 0 {
			return nil, fmt.Errorf("invalid value %q", p)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, errors.New("empty list")
	}
	return out, nil
}

func parseIntList(s string) ([]int, error) {
	var out []int
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid value %q", p)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, errors.New("empty list")
	}
	return out, nil
}

func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	st, err := f.Stat()
	if err != nil {
		return false
	}
	return st.Mode()&os.ModeCharDevice != 0
}
