// Package rpctest provides a configurable fake EVM JSON-RPC server for tests.
package rpctest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/meldrov/rpcprobe/internal/rpc"
)

// Handler answers one method. Return a result or an *rpc.Error.
type Handler func(params []json.RawMessage) (any, *rpc.Error)

// Server is a fake JSON-RPC server backed by httptest.
type Server struct {
	*httptest.Server
	mu       sync.Mutex
	handlers map[string]Handler
	// MaxBatch rejects batches larger than this with a single error object (0 = unlimited).
	MaxBatch int
	// BatchItemLimit rejects batches larger than this with per-item errors (0 = unlimited).
	BatchItemLimit int
	// NoBatch makes the server answer batches with a 400.
	NoBatch bool
	// RateLimitAfter, when >0, answers HTTP 429 once more than this many requests
	// are in flight concurrently.
	RateLimitAfter int
	// RateLimitRPC uses a JSON-RPC -32005 error instead of HTTP 429.
	RateLimitRPC bool
	inflight     atomic.Int32
	Calls        atomic.Int64
	// HTTPStatus forces a status code (0 = 200) for every response.
	HTTPStatus int
	// MethodCalls counts calls per method.
	methodCalls map[string]int
}

// New starts a server with the given handlers. Unknown methods get -32601.
func New(handlers map[string]Handler) *Server {
	s := &Server{handlers: map[string]Handler{}, methodCalls: map[string]int{}}
	for k, v := range handlers {
		s.handlers[k] = v
	}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// Handle registers or replaces a handler.
func (s *Server) Handle(method string, h Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[method] = h
}

// MethodCalls returns how many times method was called.
func (s *Server) MethodCalls(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.methodCalls[method]
}

type req struct {
	ID     json.RawMessage   `json:"id"`
	Method string            `json:"method"`
	Params []json.RawMessage `json:"params"`
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	s.Calls.Add(1)
	n := s.inflight.Add(1)
	defer s.inflight.Add(-1)
	w.Header().Set("Content-Type", "application/json")
	if s.RateLimitAfter > 0 && int(n) > s.RateLimitAfter {
		if s.RateLimitRPC {
			_ = json.NewEncoder(w).Encode(rpc.Response{JSONRPC: "2.0", ID: json.RawMessage("1"), Error: &rpc.Error{Code: -32005, Message: "rate limit exceeded"}})
			return
		}
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":null,"error":{"code":429,"message":"Too Many Requests"}}`)
		return
	}
	if s.HTTPStatus != 0 && s.HTTPStatus != 200 {
		w.WriteHeader(s.HTTPStatus)
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"forced status"}}`)
		return
	}
	var body json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(400)
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}`)
		return
	}
	trim := strings.TrimSpace(string(body))
	if strings.HasPrefix(trim, "[") {
		var reqs []req
		if err := json.Unmarshal(body, &reqs); err != nil {
			w.WriteHeader(400)
			return
		}
		if s.NoBatch {
			w.WriteHeader(400)
			fmt.Fprint(w, `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch requests not supported"}}`)
			return
		}
		if s.MaxBatch > 0 && len(reqs) > s.MaxBatch {
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch too large (max %d)"}}`, s.MaxBatch)
			return
		}
		out := make([]rpc.Response, 0, len(reqs))
		for _, rq := range reqs {
			if s.BatchItemLimit > 0 && len(reqs) > s.BatchItemLimit {
				out = append(out, rpc.Response{JSONRPC: "2.0", ID: rq.ID, Error: &rpc.Error{Code: -32600, Message: "batch limit exceeded"}})
				continue
			}
			out = append(out, s.dispatch(rq))
		}
		_ = json.NewEncoder(w).Encode(out)
		return
	}
	var rq req
	if err := json.Unmarshal(body, &rq); err != nil {
		w.WriteHeader(400)
		return
	}
	_ = json.NewEncoder(w).Encode(s.dispatch(rq))
}

func (s *Server) dispatch(rq req) rpc.Response {
	s.mu.Lock()
	h, ok := s.handlers[rq.Method]
	s.methodCalls[rq.Method]++
	s.mu.Unlock()
	resp := rpc.Response{JSONRPC: "2.0", ID: rq.ID}
	if !ok {
		resp.Error = &rpc.Error{Code: -32601, Message: "the method " + rq.Method + " does not exist/is not available"}
		return resp
	}
	res, rerr := h(rq.Params)
	if rerr != nil {
		resp.Error = rerr
		return resp
	}
	b, err := json.Marshal(res)
	if err != nil {
		resp.Error = &rpc.Error{Code: -32603, Message: err.Error()}
		return resp
	}
	resp.Result = b
	return resp
}

// Static returns a handler answering a constant value.
func Static(v any) Handler {
	return func([]json.RawMessage) (any, *rpc.Error) { return v, nil }
}

// Err returns a handler answering a constant error.
func Err(code int, msg string) Handler {
	return func([]json.RawMessage) (any, *rpc.Error) { return nil, &rpc.Error{Code: code, Message: msg} }
}

// Param decodes params[i] into v (false if absent/invalid).
func Param(params []json.RawMessage, i int, v any) bool {
	if i >= len(params) {
		return false
	}
	return json.Unmarshal(params[i], v) == nil
}

// BlockHash returns a deterministic fake hash for a block on a given "fork".
func BlockHash(n uint64, fork string) string {
	h := fmt.Sprintf("%064x", n)
	if fork != "" {
		tag := fmt.Sprintf("%x", fork)
		h = tag + h[len(tag):]
	}
	return "0x" + h
}

// EVMNode builds handlers for a well-behaved node with the given head,
// chain id and fork tag (changes block hashes). Archive state is served
// for blocks >= head-archiveDepth (0 = full archive). getLogs ranges above
// maxLogsRange are rejected with -32005.
func EVMNode(chainID, head uint64, fork string, archiveDepth uint64, maxLogsRange uint64) map[string]Handler {
	hs := map[string]Handler{
		"eth_chainId":              Static(rpc.Hex(chainID)),
		"net_version":              Static(fmt.Sprint(chainID)),
		"web3_clientVersion":       Static("FakeNode/v0.0.1"),
		"eth_syncing":              Static(false),
		"eth_blockNumber":          Static(rpc.Hex(head)),
		"eth_maxPriorityFeePerGas": Static("0x3b9aca00"),
		"eth_feeHistory":           Static(map[string]any{"oldestBlock": rpc.Hex(head - 4), "baseFeePerGas": []string{"0x1", "0x2", "0x3", "0x4", "0x5"}}),
		"eth_getBlockReceipts":     Static([]any{}),
		"eth_getProof":             Static(map[string]any{"accountProof": []string{"0xabc"}, "balance": "0x0"}),
		"debug_traceCall":          Static(map[string]any{"type": "CALL", "from": "0x0", "to": "0x0"}),
		"trace_block":              Static([]any{}),
	}
	hs["eth_getBlockByNumber"] = func(p []json.RawMessage) (any, *rpc.Error) {
		var tag string
		Param(p, 0, &tag)
		n := head
		if tag != "latest" {
			var err error
			n, err = rpc.ParseUint64(tag)
			if err != nil {
				return nil, &rpc.Error{Code: -32602, Message: "invalid block"}
			}
		}
		if n > head {
			return nil, nil
		}
		return map[string]any{"number": rpc.Hex(n), "hash": BlockHash(n, fork), "transactions": []any{}}, nil
	}
	hs["eth_getBalance"] = func(p []json.RawMessage) (any, *rpc.Error) {
		var tag string
		Param(p, 1, &tag)
		n := head
		if tag != "latest" {
			n, _ = rpc.ParseUint64(tag)
		}
		if archiveDepth > 0 && n+archiveDepth < head {
			return nil, &rpc.Error{Code: -32000, Message: "missing trie node"}
		}
		return "0x0", nil
	}
	hs["eth_getLogs"] = func(p []json.RawMessage) (any, *rpc.Error) {
		var f struct {
			From string `json:"fromBlock"`
			To   string `json:"toBlock"`
		}
		Param(p, 0, &f)
		from, _ := rpc.ParseUint64(f.From)
		to := head
		if f.To != "latest" && f.To != "" {
			to, _ = rpc.ParseUint64(f.To)
		}
		if to < from {
			return nil, &rpc.Error{Code: -32602, Message: "invalid block range"}
		}
		if maxLogsRange > 0 && to-from+1 > maxLogsRange {
			return nil, &rpc.Error{Code: -32005, Message: fmt.Sprintf("query exceeds max block range %d", maxLogsRange)}
		}
		return []any{}, nil
	}
	hs["eth_call"] = func(p []json.RawMessage) (any, *rpc.Error) {
		var override map[string]map[string]string
		if Param(p, 2, &override) && len(override) > 0 {
			for _, o := range override {
				if o["code"] != "" {
					return "0x000000000000000000000000000000000000000000000000000000000000002a", nil
				}
			}
		}
		return "0x", nil
	}
	return hs
}
