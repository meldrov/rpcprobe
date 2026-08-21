package probe

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/meldrov/rpcprobe/internal/rpc"
)

// NewClient builds the rpc client used for an endpoint with the run options.
func NewClient(ep Endpoint, opts Options) *rpc.Client {
	return rpc.New(ep.URL, rpc.WithTimeout(opts.Timeout), rpc.WithUserAgent(opts.UserAgent))
}

// Run probes every endpoint concurrently in three phases:
//
//  1. identification + latency/head (cheap, fast),
//  2. cross-endpoint lag and block-hash consistency at max head - depth,
//  3. method matrix, getLogs range, archive depth, batch and rate-limit burst.
//
// The consistency check runs before the heavier probes on purpose: the
// burst probe may trip a provider's rate limiter and must not pollute the
// consistency verdict. It always returns a report; per-endpoint failures are
// recorded in the corresponding Result.
func Run(ctx context.Context, eps []Endpoint, opts Options) *Report {
	opts = opts.withDefaults()
	rep := &Report{GeneratedAt: time.Now().UTC(), Endpoints: make([]*Result, len(eps))}
	states := make([]*endpointState, len(eps))

	// Phase 1.
	var wg sync.WaitGroup
	for i, ep := range eps {
		states[i] = newEndpointState(ep, NewClient(ep, opts), opts)
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			states[i].basics(ctx)
		}(i)
	}
	wg.Wait()
	for i := range states {
		rep.Endpoints[i] = states[i].res
	}

	// Phase 2: lag + consistency, per chain.
	ComputeLag(rep)
	computeConsistency(ctx, rep, states, opts.ConsistencyDepth)

	// Phase 3: heavy probes.
	for i := range states {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			states[i].deep(ctx)
			states[i].finish()
		}(i)
	}
	wg.Wait()
	return rep
}

// ComputeLag groups reachable endpoints by chain id, fills rep.Chains with
// the max head per chain and sets every endpoint's Lag relative to its
// chain's max head.
func ComputeLag(rep *Report) {
	byChain := map[uint64]*ChainSummary{}
	for _, r := range rep.Endpoints {
		if !r.Reachable {
			r.Lag = -1
			continue
		}
		cs := byChain[r.ChainID]
		if cs == nil {
			cs = &ChainSummary{ChainID: r.ChainID}
			byChain[r.ChainID] = cs
		}
		cs.Endpoints++
		if r.Head > cs.MaxHead {
			cs.MaxHead = r.Head
		}
	}
	rep.Chains = rep.Chains[:0]
	for _, cs := range byChain {
		rep.Chains = append(rep.Chains, *cs)
	}
	sort.Slice(rep.Chains, func(i, j int) bool { return rep.Chains[i].ChainID < rep.Chains[j].ChainID })
	for _, r := range rep.Endpoints {
		if !r.Reachable || r.Head == 0 {
			r.Lag = -1
			continue
		}
		r.Lag = int64(rep.Chain(r.ChainID).MaxHead) - int64(r.Head)
	}
}

// computeConsistency fetches, per chain, the block hash at MaxHead-depth from
// every reachable endpoint and classifies each against the chain's majority.
func computeConsistency(ctx context.Context, rep *Report, states []*endpointState, depth uint64) {
	hashes := make([]string, len(states))
	errs := make([]error, len(states))
	var wg sync.WaitGroup
	for ci := range rep.Chains {
		cs := &rep.Chains[ci]
		if cs.MaxHead <= depth {
			continue
		}
		cs.ConsistencyBlock = cs.MaxHead - depth
		for i, st := range states {
			if !st.res.Reachable || st.res.ChainID != cs.ChainID {
				continue
			}
			wg.Add(1)
			go func(i int, block uint64) {
				defer wg.Done()
				hashes[i], errs[i] = BlockHash(ctx, states[i].client, block)
			}(i, cs.ConsistencyBlock)
		}
	}
	wg.Wait()
	for ci := range rep.Chains {
		cs := &rep.Chains[ci]
		var chainHashes []string
		for i, r := range rep.Endpoints {
			if r.Reachable && r.ChainID == cs.ChainID {
				chainHashes = append(chainHashes, hashes[i])
			}
		}
		cs.MajorityHash = Majority(chainHashes)
		n := 0
		for _, h := range chainHashes {
			if h != "" {
				n++
			}
		}
		for i, r := range rep.Endpoints {
			if !r.Reachable || r.ChainID != cs.ChainID {
				continue
			}
			if cs.ConsistencyBlock == 0 {
				r.Consistency = Consistency{Status: ConsistencyNA, Detail: "chain too short"}
				continue
			}
			r.Consistency = classifyConsistency(r, cs.ConsistencyBlock, hashes[i], errs[i], cs.MajorityHash, n)
		}
	}
	for _, r := range rep.Endpoints {
		if !r.Reachable {
			r.Consistency = Consistency{Status: ConsistencyNA, Detail: "unreachable"}
		}
	}
}

func classifyConsistency(r *Result, block uint64, hash string, err error, maj string, n int) Consistency {
	c := Consistency{Block: block, Hash: hash}
	switch {
	case !r.Reachable:
		c.Status = ConsistencyNA
		c.Detail = "unreachable"
	case err != nil:
		if r.Head > 0 && r.Head < block {
			c.Status = ConsistencyBehind
		} else {
			c.Status = ConsistencyUnknown
		}
		c.Detail = short(err)
	case n < 2:
		c.Status = ConsistencyNA
		c.Detail = "single endpoint"
	case hash == maj:
		c.Status = ConsistencyConsistent
	default:
		c.Status = ConsistencyInconsistent
		c.Detail = "differs from majority " + maj
	}
	return c
}

// Majority returns the most frequent non-empty string. Ties are broken by
// lexicographic order so the result is deterministic.
func Majority(ss []string) string {
	counts := map[string]int{}
	for _, s := range ss {
		if s != "" {
			counts[s]++
		}
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if counts[keys[i]] != counts[keys[j]] {
			return counts[keys[i]] > counts[keys[j]]
		}
		return keys[i] < keys[j]
	})
	if len(keys) == 0 {
		return ""
	}
	return keys[0]
}

// endpointState carries one endpoint through the phases of a run.
type endpointState struct {
	ep     Endpoint
	client *rpc.Client
	opts   Options
	res    *Result
	start  time.Time
	wsCh   chan *WSResult
}

func newEndpointState(ep Endpoint, c *rpc.Client, opts Options) *endpointState {
	r := &Result{Label: ep.Label, URL: ep.URL, WSURL: ep.WSURL, Lag: -1, Methods: map[string]MethodResult{}}
	r.Consistency.Status = ConsistencyNA
	r.Archive = ArchiveResult{Level: ArchiveSkipped, Checks: []ArchiveCheck{}}
	r.RateLimit = RateLimitResult{Burst: opts.Burst, Status: "skipped"}
	r.GetLogs = GetLogsResult{Status: rpc.Skipped}
	r.Batch = BatchResult{Status: rpc.Skipped}
	return &endpointState{ep: ep, client: c, opts: opts, res: r, start: time.Now()}
}

// basics runs identification and latency; it also kicks off the WebSocket
// probe which runs in parallel with everything else.
func (s *endpointState) basics(ctx context.Context) {
	r := s.res
	if s.ep.WSURL != "" && !s.opts.SkipWS {
		s.wsCh = make(chan *WSResult, 1)
		go func() {
			s.wsCh <- Subscribe(ctx, s.ep.WSURL, s.opts.Timeout, s.opts.WSTimeout, s.opts.UserAgent)
		}()
	}
	id := Identify(ctx, s.client)
	r.Warnings = append(r.Warnings, id.Warnings...)
	if id.Err != nil {
		r.Error = short(id.Err)
		return
	}
	r.Reachable = true
	r.ChainID = id.ChainID
	r.ClientVersion = id.ClientVersion
	r.NetVersion = id.NetVersion
	r.Syncing = id.Syncing

	r.Latency, r.Head = MeasureLatency(ctx, s.client, s.opts.Samples)
	if r.Head == 0 {
		var hex string
		if err := s.client.CallInto(ctx, &hex, "eth_blockNumber"); err == nil {
			r.Head, _ = rpc.ParseUint64(hex)
		} else {
			r.Warnings = append(r.Warnings, "eth_blockNumber: "+short(err))
		}
	}
}

// deep runs the method matrix, getLogs, archive, batch and burst probes.
func (s *endpointState) deep(ctx context.Context) {
	r := s.res
	if !r.Reachable || s.opts.SkipMethods {
		return
	}
	r.Methods = MethodSupport(ctx, s.client, r.Head)
	r.GetLogs = LogsRange(ctx, s.client, r.Head, s.opts.LogsRanges)
	r.Methods["eth_getLogs"] = MethodResult{Status: r.GetLogs.Status, Detail: r.GetLogs.Detail}
	r.Archive = ArchiveDepth(ctx, s.client, r.Head)
	r.Batch = BatchSupport(ctx, s.client, s.opts.BatchSizes)
	if !s.opts.SkipBurst {
		r.RateLimit = Burst(ctx, s.client, s.opts.Burst)
	}
}

// finish collects the WebSocket result and stamps the duration.
func (s *endpointState) finish() {
	if s.wsCh != nil {
		s.res.WS = <-s.wsCh
	}
	s.res.ProbeDuration = Duration(time.Since(s.start))
}

// ProbeEndpoint runs every single-endpoint probe (no lag/consistency) and is
// handy for callers that only look at one endpoint.
func ProbeEndpoint(ctx context.Context, ep Endpoint, opts Options) *Result {
	opts = opts.withDefaults()
	st := newEndpointState(ep, NewClient(ep, opts), opts)
	st.basics(ctx)
	st.deep(ctx)
	st.finish()
	return st.res
}
