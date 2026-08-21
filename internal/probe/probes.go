package probe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/meldrov/rpcprobe/internal/rpc"
)

// Well-known constants used by probes. They are chain-agnostic.
const (
	zeroAddress = "0x0000000000000000000000000000000000000000"
	zeroTopic   = "0x0000000000000000000000000000000000000000000000000000000000000000"
	// keccak256("Transfer(address,address,uint256)")
	transferTopic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
	// Address with no code on any sane chain; used for the state-override probe.
	overrideAddress = "0x1111111111111111111111111111111111111111"
	// PUSH1 0x2a PUSH1 0 MSTORE PUSH1 0x20 PUSH1 0 RETURN -> returns uint256(42)
	overrideCode   = "0x602a60005260206000f3"
	overrideResult = "0x000000000000000000000000000000000000000000000000000000000000002a"
)

// Identity is the result of the identification calls.
type Identity struct {
	ChainID       uint64
	ClientVersion string
	NetVersion    string
	Syncing       bool
	Warnings      []string
	Err           error // set when eth_chainId failed (endpoint considered unreachable)
}

// Identify calls eth_chainId (mandatory), web3_clientVersion and net_version
// (tolerated when unsupported) and eth_syncing.
func Identify(ctx context.Context, c *rpc.Client) Identity {
	var id Identity
	var chainHex string
	if err := c.CallInto(ctx, &chainHex, "eth_chainId"); err != nil {
		id.Err = fmt.Errorf("eth_chainId: %w", err)
		return id
	}
	n, err := rpc.ParseUint64(chainHex)
	if err != nil {
		id.Err = fmt.Errorf("eth_chainId: bad quantity %q", chainHex)
		return id
	}
	id.ChainID = n

	var cv string
	if err := c.CallInto(ctx, &cv, "web3_clientVersion"); err != nil {
		id.Warnings = append(id.Warnings, "web3_clientVersion: "+short(err))
	} else {
		id.ClientVersion = cv
	}
	var nv string
	if err := c.CallInto(ctx, &nv, "net_version"); err != nil {
		id.Warnings = append(id.Warnings, "net_version: "+short(err))
	} else {
		id.NetVersion = nv
	}
	var sync json.RawMessage
	if err := c.CallInto(ctx, &sync, "eth_syncing"); err == nil {
		s := strings.TrimSpace(string(sync))
		if s != "false" && s != "null" && s != "" {
			id.Syncing = true
			id.Warnings = append(id.Warnings, "eth_syncing reports the node is syncing")
		}
	}
	return id
}

// MeasureLatency performs n sequential eth_blockNumber calls and returns
// latency percentiles plus the highest block number observed.
func MeasureLatency(ctx context.Context, c *rpc.Client, n int) (Latency, uint64) {
	var lat Latency
	var head uint64
	durs := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		if ctx.Err() != nil {
			break
		}
		start := time.Now()
		var hex string
		err := c.CallInto(ctx, &hex, "eth_blockNumber")
		d := time.Since(start)
		lat.Samples++
		if err != nil {
			lat.Errors++
			continue
		}
		durs = append(durs, d)
		if b, err := rpc.ParseUint64(hex); err == nil && b > head {
			head = b
		}
	}
	lat.Min, lat.P50, lat.P95, lat.Max = Percentiles(durs)
	return lat, head
}

// Percentiles returns min, p50, p95, max of durs using the nearest-rank method.
func Percentiles(durs []time.Duration) (min, p50, p95, max Duration) {
	if len(durs) == 0 {
		return 0, 0, 0, 0
	}
	s := make([]time.Duration, len(durs))
	copy(s, durs)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return Duration(s[0]), Duration(Percentile(s, 0.50)), Duration(Percentile(s, 0.95)), Duration(s[len(s)-1])
}

// Percentile returns the q-quantile (0<q<=1) of an ascending-sorted slice
// using the nearest-rank method.
func Percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(float64(len(sorted))*q + 0.999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// BlockHash returns the hash of block n via eth_getBlockByNumber.
func BlockHash(ctx context.Context, c *rpc.Client, n uint64) (string, error) {
	var blk struct {
		Hash   string `json:"hash"`
		Number string `json:"number"`
	}
	raw, err := c.Call(ctx, "eth_getBlockByNumber", rpc.Hex(n), false)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(string(raw)) == "null" {
		return "", errors.New("block not found (null)")
	}
	if err := json.Unmarshal(raw, &blk); err != nil {
		return "", fmt.Errorf("decode block: %w", err)
	}
	if blk.Hash == "" {
		return "", errors.New("block without hash")
	}
	return strings.ToLower(blk.Hash), nil
}

// timed runs fn and returns its duration alongside the error.
func timed(fn func() error) (Duration, error) {
	start := time.Now()
	err := fn()
	return Duration(time.Since(start)), err
}

func methodResult(d Duration, err error) MethodResult {
	mr := MethodResult{Status: rpc.Classify(err), Latency: d}
	if err != nil {
		mr.Detail = short(err)
	}
	return mr
}

// MethodSupport runs the method support matrix (everything except
// eth_getLogs which has its own probe) and returns results keyed by name.
func MethodSupport(ctx context.Context, c *rpc.Client, head uint64) map[string]MethodResult {
	out := map[string]MethodResult{}

	d, err := timed(func() error {
		var r struct {
			BaseFee []string `json:"baseFeePerGas"`
		}
		if err := c.CallInto(ctx, &r, "eth_feeHistory", "0x4", "latest", []int{25, 75}); err != nil {
			return err
		}
		if len(r.BaseFee) == 0 {
			return errors.New("empty baseFeePerGas")
		}
		return nil
	})
	out["eth_feeHistory"] = methodResult(d, err)

	d, err = timed(func() error {
		var hex string
		return c.CallInto(ctx, &hex, "eth_maxPriorityFeePerGas")
	})
	out["eth_maxPriorityFeePerGas"] = methodResult(d, err)

	d, err = timed(func() error {
		var raw json.RawMessage
		if err := c.CallInto(ctx, &raw, "eth_getBlockReceipts", "latest"); err != nil {
			return err
		}
		if strings.TrimSpace(string(raw)) == "null" {
			return errors.New("null result")
		}
		return nil
	})
	out["eth_getBlockReceipts"] = methodResult(d, err)

	d, err = timed(func() error {
		var res string
		call := map[string]any{"to": overrideAddress, "data": "0x"}
		override := map[string]any{overrideAddress: map[string]any{"code": overrideCode}}
		if err := c.CallInto(ctx, &res, "eth_call", call, "latest", override); err != nil {
			return err
		}
		if !strings.EqualFold(res, overrideResult) {
			// Call went through but the override was ignored: the node
			// silently dropped the third parameter.
			return &rpc.Error{Code: -32601, Message: "state override not supported (ignored by node)"}
		}
		return nil
	})
	out["eth_call(stateOverride)"] = methodResult(d, err)

	d, err = timed(func() error {
		var res struct {
			Type string `json:"type"`
		}
		call := map[string]any{"to": overrideAddress, "data": "0x"}
		if err := c.CallInto(ctx, &res, "debug_traceCall", call, "latest", map[string]any{"tracer": "callTracer"}); err != nil {
			return err
		}
		if res.Type == "" {
			return errors.New("unexpected callTracer result")
		}
		return nil
	})
	out["debug_traceCall"] = methodResult(d, err)

	d, err = timed(func() error {
		var raw json.RawMessage
		if err := c.CallInto(ctx, &raw, "trace_block", rpc.Hex(head)); err != nil {
			return err
		}
		if strings.TrimSpace(string(raw)) == "null" {
			return errors.New("null result")
		}
		return nil
	})
	out["trace_block"] = methodResult(d, err)

	d, err = timed(func() error {
		var res struct {
			AccountProof []string `json:"accountProof"`
		}
		if err := c.CallInto(ctx, &res, "eth_getProof", zeroAddress, []string{}, "latest"); err != nil {
			return err
		}
		if len(res.AccountProof) == 0 {
			return errors.New("empty accountProof")
		}
		return nil
	})
	out["eth_getProof"] = methodResult(d, err)

	return out
}

// LogsRange finds the largest eth_getLogs block range (from the ladder,
// tried largest first) the endpoint serves. It uses a sparse filter (ERC-20
// Transfer events from and to the zero address) so the measurement reflects
// the range cap rather than a result-count cap. toBlock is "latest" so a
// load-balanced node slightly behind the observed head does not reject the
// query as "beyond head"; the range is therefore approximate by the lag of
// the serving node.
func LogsRange(ctx context.Context, c *rpc.Client, head uint64, ranges []uint64) GetLogsResult {
	res := GetLogsResult{Status: rpc.Failed}
	if head == 0 {
		res.Detail = "head unknown"
		return res
	}
	var lastErr error
	for _, r := range ranges {
		if ctx.Err() != nil {
			res.Detail = "cancelled"
			return res
		}
		if r == 0 {
			continue
		}
		if r > head {
			r = head
		}
		from := head - r + 1
		filter := map[string]any{
			"fromBlock": rpc.Hex(from),
			"toBlock":   "latest",
			"topics":    []any{transferTopic, zeroTopic, zeroTopic},
		}
		var raw json.RawMessage
		err := c.CallInto(ctx, &raw, "eth_getLogs", filter)
		if err == nil {
			res.Status = rpc.OK
			res.MaxRange = r
			if lastErr != nil {
				res.Detail = short(lastErr)
			}
			return res
		}
		// Only a hard "method not found" or throttling ends the ladder; any
		// other error (range cap, plan restriction, timeout) may be
		// range-dependent, so keep trying smaller ranges.
		if rpc.IsMethodMissing(err) {
			res.Status = rpc.Unsupported
			res.Detail = short(err)
			return res
		}
		if rpc.IsRateLimited(err) {
			res.Status = rpc.RateLimited
			res.Detail = short(err)
			return res
		}
		res.FailedAt = r
		lastErr = err
	}
	if lastErr != nil {
		res.Status = rpc.Classify(lastErr)
		res.Detail = short(lastErr)
	}
	return res
}

// BatchSupport finds the largest batch size accepted from the ladder
// (tried smallest first). A batch is accepted when the server returns an
// array with one non-error response per request.
func BatchSupport(ctx context.Context, c *rpc.Client, sizes []int) BatchResult {
	res := BatchResult{Status: rpc.Unsupported}
	for _, n := range sizes {
		if ctx.Err() != nil {
			res.Detail = "cancelled"
			return res
		}
		reqs := make([]rpc.Request, n)
		for i := range reqs {
			reqs[i] = c.NewRequest("eth_blockNumber")
		}
		resps, err := c.Batch(ctx, reqs)
		if err == nil {
			for _, r := range resps {
				if r == nil {
					err = errors.New("missing response in batch")
					break
				}
				if r.Error != nil {
					err = r.Error
					break
				}
			}
		}
		if err == nil {
			res.Status = rpc.OK
			res.MaxSize = n
			continue
		}
		res.FailedAt = n
		res.Detail = short(err)
		switch rpc.Classify(err) {
		case rpc.RateLimited:
			res.Status = rpc.RateLimited
		case rpc.Unsupported:
			if res.MaxSize == 0 {
				res.Status = rpc.Unsupported
			}
		default:
			if res.MaxSize == 0 {
				res.Status = rpc.Failed
			}
		}
		if res.MaxSize > 0 && res.Status == rpc.OK {
			// Previously OK, now limited: keep OK with FailedAt set.
		}
		return res
	}
	return res
}

// Burst fires n concurrent eth_blockNumber calls and counts how many were
// throttled.
func Burst(ctx context.Context, c *rpc.Client, n int) RateLimitResult {
	res := RateLimitResult{Burst: n}
	if n <= 0 {
		res.Status = "skipped"
		return res
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	var firstLimited, firstErr error
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var hex string
			err := c.CallInto(ctx, &hex, "eth_blockNumber")
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				res.OK++
			case rpc.IsRateLimited(err):
				res.Limited++
				if firstLimited == nil {
					firstLimited = err
				}
			default:
				res.Errors++
				if firstErr == nil {
					firstErr = err
				}
			}
		}()
	}
	wg.Wait()
	switch {
	case res.Limited > 0:
		res.Status = "rate-limited"
		res.Detail = short(firstLimited)
	case res.OK == 0 && res.Errors > 0:
		res.Status = "error"
		res.Detail = short(firstErr)
	default:
		res.Status = "ok"
		if firstErr != nil {
			res.Detail = short(firstErr)
		}
	}
	return res
}

// ArchiveDepth probes eth_getBalance at historical blocks and classifies the
// amount of state the endpoint serves.
func ArchiveDepth(ctx context.Context, c *rpc.Client, head uint64) ArchiveResult {
	res := ArchiveResult{Level: ArchiveUnknown, Checks: []ArchiveCheck{}}
	if head == 0 {
		return res
	}
	type tgt struct {
		name  string
		delta uint64 // 0 means absolute block 1
	}
	targets := []tgt{{"head-128", 128}, {"head-1000", 1000}, {"head-100000", 100000}, {"block-1", 0}}
	ok := map[string]bool{}
	for _, t := range targets {
		var block uint64 = 1
		if t.delta > 0 {
			if head <= t.delta {
				res.Checks = append(res.Checks, ArchiveCheck{Name: t.name, Block: 0, Status: rpc.Unsupported, Detail: "chain shorter than depth"})
				continue
			}
			block = head - t.delta
		}
		if ctx.Err() != nil {
			break
		}
		var bal string
		err := c.CallInto(ctx, &bal, "eth_getBalance", zeroAddress, rpc.Hex(block))
		chk := ArchiveCheck{Name: t.name, Block: block, Status: rpc.Classify(err)}
		if err != nil {
			chk.Detail = short(err)
			// Nodes without the state usually answer with -32000 "missing trie node"
			// or "header not found"; classify those as unsupported rather than error.
			var re *rpc.Error
			if errors.As(err, &re) && chk.Status == rpc.Failed {
				chk.Status = rpc.Unsupported
			}
		} else {
			ok[t.name] = true
		}
		res.Checks = append(res.Checks, chk)
	}
	switch {
	case ok["block-1"]:
		res.Level = ArchiveFull
	case ok["head-100000"]:
		res.Level = ArchiveDeep
	case ok["head-1000"]:
		res.Level = ArchiveRecent
	case ok["head-128"]:
		res.Level = ArchiveNode
	default:
		allUnsupported := len(res.Checks) > 0
		for _, ch := range res.Checks {
			if ch.Status != rpc.Unsupported {
				allUnsupported = false
			}
		}
		if allUnsupported {
			res.Level = ArchiveHeadOnly
		}
	}
	return res
}

// short returns a compact one-line error description.
func short(err error) string {
	if err == nil {
		return ""
	}
	s := strings.ReplaceAll(err.Error(), "\n", " ")
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 160 {
		s = s[:160] + "..."
	}
	return s
}
