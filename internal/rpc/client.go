// Package rpc is a small, dependency-free JSON-RPC 2.0 client over HTTP
// tailored to EVM node APIs. It supports single calls, batch requests,
// per-call timeouts, HTTP keep-alive and typed errors so callers can
// classify failures (method not found, rate limited, transport error, ...).
package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// DefaultMaxResponseBytes caps the size of a response body the client will read.
const DefaultMaxResponseBytes = 64 << 20

// Request is a JSON-RPC 2.0 request object.
type Request struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

// Response is a JSON-RPC 2.0 response object.
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *Error          `json:"error,omitempty"`
}

// Error is a JSON-RPC error object returned by the server.
type Error struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *Error) Error() string {
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

// HTTPError is returned when the server answers with a non-2xx status code.
// If the body was a JSON-RPC error object (gateways often pair 4xx/5xx with
// one), RPC holds the decoded error.
type HTTPError struct {
	StatusCode int
	Body       string
	RPC        *Error
}

func (e *HTTPError) Error() string {
	if e.RPC != nil {
		return fmt.Sprintf("http %d: rpc error %d: %s", e.StatusCode, e.RPC.Code, e.RPC.Message)
	}
	b := strings.Join(strings.Fields(e.Body), " ")
	if len(b) > 120 {
		b = b[:120] + "..."
	}
	return fmt.Sprintf("http %d: %s", e.StatusCode, b)
}

// Unwrap exposes the nested JSON-RPC error to errors.As.
func (e *HTTPError) Unwrap() error {
	if e.RPC == nil {
		return nil
	}
	return e.RPC
}

// Option configures a Client.
type Option func(*Client)

// WithTimeout sets the per-call timeout (default 10s).
func WithTimeout(d time.Duration) Option { return func(c *Client) { c.timeout = d } }

// WithUserAgent sets the User-Agent header.
func WithUserAgent(ua string) Option { return func(c *Client) { c.userAgent = ua } }

// WithHTTPClient replaces the underlying *http.Client.
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// WithMaxResponseBytes caps the response size read from the server.
func WithMaxResponseBytes(n int64) Option { return func(c *Client) { c.maxBytes = n } }

// WithHeader adds a static header to every request.
func WithHeader(k, v string) Option {
	return func(c *Client) { c.headers[k] = v }
}

// Client is a JSON-RPC over HTTP client. It is safe for concurrent use.
type Client struct {
	url       string
	http      *http.Client
	timeout   time.Duration
	userAgent string
	maxBytes  int64
	headers   map[string]string
	nextID    atomic.Uint64
}

// New returns a client for url. The default transport enables keep-alive
// and allows a generous number of idle connections so burst probes reuse
// connections where possible.
func New(url string, opts ...Option) *Client {
	c := &Client{
		url:       url,
		timeout:   10 * time.Second,
		userAgent: "rpcprobe",
		maxBytes:  DefaultMaxResponseBytes,
		headers:   map[string]string{},
	}
	for _, o := range opts {
		o(c)
	}
	if c.http == nil {
		tr := &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   c.timeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   128,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   c.timeout,
			ExpectContinueTimeout: time.Second,
		}
		c.http = &http.Client{Transport: tr}
	}
	return c
}

// URL returns the endpoint URL.
func (c *Client) URL() string { return c.url }

// Timeout returns the configured per-call timeout.
func (c *Client) Timeout() time.Duration { return c.timeout }

// Call performs a single JSON-RPC call and returns the raw result.
// A JSON-RPC error is returned as *Error, a non-2xx HTTP status as *HTTPError.
func (c *Client) Call(ctx context.Context, method string, params ...any) (json.RawMessage, error) {
	if params == nil {
		params = []any{}
	}
	req := Request{JSONRPC: "2.0", ID: c.nextID.Add(1), Method: method, Params: params}
	body, err := c.post(ctx, req)
	if err != nil {
		return nil, err
	}
	var resp Response
	if err := json.Unmarshal(body, &resp); err != nil {
		// Some gateways answer batches/unknown routes with arrays or HTML.
		return nil, &ProtocolError{Body: body, Err: err}
	}
	if resp.Error != nil {
		return nil, resp.Error
	}
	return resp.Result, nil
}

// CallInto performs Call and unmarshals the result into out.
func (c *Client) CallInto(ctx context.Context, out any, method string, params ...any) error {
	raw, err := c.Call(ctx, method, params...)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return &ProtocolError{Body: raw, Err: err}
	}
	return nil
}

// Batch sends several requests in one HTTP round trip. The returned slice is
// ordered like reqs (matched by id); a missing response leaves a nil entry.
// If the server replies with a single JSON-RPC error object instead of an
// array (common for "batch too large"), that *Error is returned.
func (c *Client) Batch(ctx context.Context, reqs []Request) ([]*Response, error) {
	for i := range reqs {
		if reqs[i].JSONRPC == "" {
			reqs[i].JSONRPC = "2.0"
		}
		if reqs[i].ID == 0 {
			reqs[i].ID = c.nextID.Add(1)
		}
		if reqs[i].Params == nil {
			reqs[i].Params = []any{}
		}
	}
	body, err := c.post(ctx, reqs)
	if err != nil {
		return nil, err
	}
	trim := bytes.TrimSpace(body)
	if len(trim) > 0 && trim[0] == '{' {
		var single Response
		if err := json.Unmarshal(trim, &single); err != nil {
			return nil, &ProtocolError{Body: body, Err: err}
		}
		if single.Error != nil {
			return nil, single.Error
		}
		return nil, &ProtocolError{Body: body, Err: errors.New("expected JSON array for batch response")}
	}
	var arr []*Response
	if err := json.Unmarshal(trim, &arr); err != nil {
		return nil, &ProtocolError{Body: body, Err: err}
	}
	byID := make(map[uint64]*Response, len(arr))
	for _, r := range arr {
		if r == nil {
			continue
		}
		var id uint64
		if err := json.Unmarshal(r.ID, &id); err == nil {
			byID[id] = r
		}
	}
	out := make([]*Response, len(reqs))
	for i, rq := range reqs {
		out[i] = byID[rq.ID]
	}
	return out, nil
}

// NewRequest builds a Request with a fresh id.
func (c *Client) NewRequest(method string, params ...any) Request {
	if params == nil {
		params = []any{}
	}
	return Request{JSONRPC: "2.0", ID: c.nextID.Add(1), Method: method, Params: params}
}

// ProtocolError is returned when the body cannot be parsed as JSON-RPC.
type ProtocolError struct {
	Body []byte
	Err  error
}

func (e *ProtocolError) Error() string {
	b := string(e.Body)
	if len(b) > 120 {
		b = b[:120] + "..."
	}
	return fmt.Sprintf("invalid JSON-RPC response: %v (body: %q)", e.Err, strings.TrimSpace(b))
}

func (e *ProtocolError) Unwrap() error { return e.Err }

func (c *Client) post(ctx context.Context, payload any) ([]byte, error) {
	buf, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if c.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > c.maxBytes {
		return nil, fmt.Errorf("response larger than %d bytes", c.maxBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, &HTTPError{StatusCode: resp.StatusCode, Body: string(body), RPC: embeddedError(body)}
	}
	return body, nil
}

// embeddedError extracts a JSON-RPC error object from an HTTP error body,
// accepting both a single object and a one-element array.
func embeddedError(body []byte) *Error {
	trim := bytes.TrimSpace(body)
	if len(trim) == 0 {
		return nil
	}
	if trim[0] == '[' {
		var arr []Response
		if err := json.Unmarshal(trim, &arr); err == nil && len(arr) > 0 && arr[0].Error != nil {
			return arr[0].Error
		}
		return nil
	}
	if trim[0] == '{' {
		var r Response
		if err := json.Unmarshal(trim, &r); err == nil && r.Error != nil {
			return r.Error
		}
	}
	return nil
}
