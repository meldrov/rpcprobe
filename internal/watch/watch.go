// Package watch implements the continuous monitoring mode: periodic
// latency/head/lag/consistency rounds with a refreshing table, JSON lines
// and a hand-written Prometheus exposition endpoint.
package watch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/meldrov/rpcprobe/internal/probe"
	"github.com/meldrov/rpcprobe/internal/rpc"
)

// Options configures a watch run.
type Options struct {
	Interval         time.Duration
	Samples          int
	ConsistencyDepth uint64
	Timeout          time.Duration
	UserAgent        string
	// NoTTY prints one timestamped block per round instead of redrawing.
	NoTTY bool
	// JSONLines emits one JSON object per round to Out instead of a table.
	JSONLines bool
	// Prometheus, if non-empty, is the listen address for /metrics.
	Prometheus string
	// Rounds limits the number of rounds (0 = until ctx is cancelled).
	Rounds int
}

// EndpointStatus is one endpoint's state in a round.
type EndpointStatus struct {
	Label       string         `json:"label"`
	ChainID     uint64         `json:"chain_id"`
	Up          bool           `json:"up"`
	Head        uint64         `json:"head"`
	Lag         int64          `json:"lag"`
	P50         probe.Duration `json:"p50_ms"`
	P95         probe.Duration `json:"p95_ms"`
	Errors      int            `json:"errors"`       // errors this round
	ErrorsTotal int            `json:"errors_total"` // cumulative since start
	Consistency string         `json:"consistency"`
	Hash        string         `json:"hash,omitempty"`
	Error       string         `json:"error,omitempty"`
}

// ChainState holds the per-chain cross-endpoint values of a round.
type ChainState struct {
	ChainID          uint64 `json:"chain_id"`
	MaxHead          uint64 `json:"max_head"`
	ConsistencyBlock uint64 `json:"consistency_block"`
	MajorityHash     string `json:"majority_hash,omitempty"`
}

// Round is the result of one monitoring iteration.
type Round struct {
	Time      time.Time        `json:"time"`
	Round     int              `json:"round"`
	Chains    []ChainState     `json:"chains"`
	Endpoints []EndpointStatus `json:"endpoints"`
}

// Chain returns the state for a chain id (nil if absent).
func (r *Round) Chain(id uint64) *ChainState {
	for i := range r.Chains {
		if r.Chains[i].ChainID == id {
			return &r.Chains[i]
		}
	}
	return nil
}

// Watcher runs rounds against a fixed set of endpoints.
type Watcher struct {
	eps     []probe.Endpoint
	clients []*rpc.Client
	opts    Options
	totals  []int
	chains  []uint64 // chain id per endpoint, 0 until learned
	metrics *Metrics
	round   int
}

// New creates a Watcher.
func New(eps []probe.Endpoint, opts Options) *Watcher {
	if opts.Samples <= 0 {
		opts.Samples = 3
	}
	if opts.Interval <= 0 {
		opts.Interval = 15 * time.Second
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 10 * time.Second
	}
	if opts.UserAgent == "" {
		opts.UserAgent = "rpcprobe"
	}
	w := &Watcher{eps: eps, opts: opts, totals: make([]int, len(eps)), chains: make([]uint64, len(eps)), metrics: NewMetrics()}
	for _, ep := range eps {
		w.clients = append(w.clients, rpc.New(ep.URL, rpc.WithTimeout(opts.Timeout), rpc.WithUserAgent(opts.UserAgent)))
	}
	return w
}

// Metrics returns the Prometheus metrics registry fed by Once.
func (w *Watcher) Metrics() *Metrics { return w.metrics }

// Once runs a single round.
func (w *Watcher) Once(ctx context.Context) Round {
	w.round++
	rd := Round{Time: time.Now().UTC(), Round: w.round, Endpoints: make([]EndpointStatus, len(w.eps))}
	var wg sync.WaitGroup
	for i := range w.eps {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st := EndpointStatus{Label: w.eps[i].Label, Lag: -1}
			if w.chains[i] == 0 {
				// Learn the chain id once (retried every round until it works).
				var hex string
				if err := w.clients[i].CallInto(ctx, &hex, "eth_chainId"); err == nil {
					w.chains[i], _ = rpc.ParseUint64(hex)
				}
			}
			st.ChainID = w.chains[i]
			lat, head := probe.MeasureLatency(ctx, w.clients[i], w.opts.Samples)
			st.P50, st.P95 = lat.P50, lat.P95
			st.Errors = lat.Errors
			st.Head = head
			st.Up = lat.Errors < lat.Samples
			if !st.Up {
				var hex string
				if err := w.clients[i].CallInto(ctx, &hex, "eth_blockNumber"); err != nil {
					st.Error = strings.Join(strings.Fields(err.Error()), " ")
				}
			}
			rd.Endpoints[i] = st
		}(i)
	}
	wg.Wait()

	// Per-chain max head and lag.
	for _, st := range rd.Endpoints {
		if !st.Up {
			continue
		}
		cs := rd.Chain(st.ChainID)
		if cs == nil {
			rd.Chains = append(rd.Chains, ChainState{ChainID: st.ChainID})
			cs = &rd.Chains[len(rd.Chains)-1]
		}
		if st.Head > cs.MaxHead {
			cs.MaxHead = st.Head
		}
	}
	sort.Slice(rd.Chains, func(i, j int) bool { return rd.Chains[i].ChainID < rd.Chains[j].ChainID })
	for i := range rd.Endpoints {
		st := &rd.Endpoints[i]
		if st.Up && st.Head > 0 {
			st.Lag = int64(rd.Chain(st.ChainID).MaxHead) - int64(st.Head)
		}
	}

	// Consistency, per chain.
	hashes := make([]string, len(w.eps))
	var cwg sync.WaitGroup
	for ci := range rd.Chains {
		cs := &rd.Chains[ci]
		if cs.MaxHead <= w.opts.ConsistencyDepth {
			continue
		}
		cs.ConsistencyBlock = cs.MaxHead - w.opts.ConsistencyDepth
		for i := range w.eps {
			if !rd.Endpoints[i].Up || rd.Endpoints[i].ChainID != cs.ChainID {
				continue
			}
			cwg.Add(1)
			go func(i int, block uint64) {
				defer cwg.Done()
				h, err := probe.BlockHash(ctx, w.clients[i], block)
				if err != nil {
					rd.Endpoints[i].Errors++
					return
				}
				hashes[i] = h
			}(i, cs.ConsistencyBlock)
		}
	}
	cwg.Wait()
	for ci := range rd.Chains {
		cs := &rd.Chains[ci]
		var chainHashes []string
		for i, st := range rd.Endpoints {
			if st.Up && st.ChainID == cs.ChainID {
				chainHashes = append(chainHashes, hashes[i])
			}
		}
		cs.MajorityHash = probe.Majority(chainHashes)
		n := 0
		for _, h := range chainHashes {
			if h != "" {
				n++
			}
		}
		for i := range rd.Endpoints {
			st := &rd.Endpoints[i]
			if !st.Up || st.ChainID != cs.ChainID {
				continue
			}
			st.Hash = hashes[i]
			switch {
			case cs.ConsistencyBlock == 0:
				st.Consistency = probe.ConsistencyNA
			case hashes[i] == "":
				if st.Head > 0 && st.Head < cs.ConsistencyBlock {
					st.Consistency = probe.ConsistencyBehind
				} else {
					st.Consistency = probe.ConsistencyUnknown
				}
			case n < 2:
				st.Consistency = probe.ConsistencyNA
			case hashes[i] == cs.MajorityHash:
				st.Consistency = probe.ConsistencyConsistent
			default:
				st.Consistency = probe.ConsistencyInconsistent
			}
		}
	}
	for i := range rd.Endpoints {
		st := &rd.Endpoints[i]
		if !st.Up {
			st.Consistency = probe.ConsistencyNA
		}
		w.totals[i] += st.Errors
		st.ErrorsTotal = w.totals[i]
	}
	w.metrics.Update(rd)
	return rd
}

// Run loops until ctx is cancelled or opts.Rounds rounds have completed,
// writing output to out. If Prometheus is set, /metrics is served meanwhile.
func (w *Watcher) Run(ctx context.Context, out io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var srvErr = make(chan error, 1)
	if w.opts.Prometheus != "" {
		ln, err := net.Listen("tcp", w.opts.Prometheus)
		if err != nil {
			return fmt.Errorf("prometheus listen: %w", err)
		}
		mux := http.NewServeMux()
		mux.Handle("/metrics", w.metrics)
		mux.HandleFunc("/", func(rw http.ResponseWriter, r *http.Request) {
			rw.Header().Set("Content-Type", "text/html; charset=utf-8")
			fmt.Fprint(rw, `<html><body><a href="/metrics">/metrics</a></body></html>`)
		})
		srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				srvErr <- err
			}
		}()
		defer func() {
			sctx, c := context.WithTimeout(context.Background(), 2*time.Second)
			defer c()
			_ = srv.Shutdown(sctx)
		}()
		if !w.opts.JSONLines {
			fmt.Fprintf(out, "prometheus metrics on http://%s/metrics\n", ln.Addr())
		}
	}
	ticker := time.NewTicker(w.opts.Interval)
	defer ticker.Stop()
	for {
		rd := w.Once(ctx)
		if err := w.print(out, rd); err != nil {
			return err
		}
		if w.opts.Rounds > 0 && rd.Round >= w.opts.Rounds {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case err := <-srvErr:
			return err
		case <-ticker.C:
		}
	}
}

func (w *Watcher) print(out io.Writer, rd Round) error {
	if w.opts.JSONLines {
		b, err := json.Marshal(rd)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(b))
		return err
	}
	var sb strings.Builder
	if !w.opts.NoTTY {
		sb.WriteString("\033[H\033[2J")
	}
	fmt.Fprintf(&sb, "%s  round %d  interval %s", rd.Time.Format(time.RFC3339), rd.Round, w.opts.Interval)
	for _, cs := range rd.Chains {
		fmt.Fprintf(&sb, "  chain %d: head %d, consistency block %d", cs.ChainID, cs.MaxHead, cs.ConsistencyBlock)
	}
	sb.WriteString("\n")
	tw := tabwriter.NewWriter(&sb, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ENDPOINT\tCHAIN\tUP\tHEAD\tLAG\tP50\tP95\tERR\tERR TOTAL\tCONSISTENCY")
	for _, st := range rd.Endpoints {
		up := "up"
		if !st.Up {
			up = "DOWN"
		}
		lag := "?"
		if st.Lag >= 0 {
			lag = fmt.Sprint(st.Lag)
		}
		fmt.Fprintf(tw, "%s\t%d\t%s\t%d\t%s\t%s\t%s\t%d\t%d\t%s\n",
			st.Label, st.ChainID, up, st.Head, lag, st.P50, st.P95, st.Errors, st.ErrorsTotal, st.Consistency)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	for _, st := range rd.Endpoints {
		if st.Error != "" {
			fmt.Fprintf(&sb, "  %s: %s\n", st.Label, st.Error)
		}
	}
	if w.opts.NoTTY {
		sb.WriteString("\n")
	}
	_, err := io.WriteString(out, sb.String())
	return err
}
