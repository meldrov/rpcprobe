package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/meldrov/rpcprobe/internal/rpc"
	"github.com/meldrov/rpcprobe/internal/rpctest"
)

func TestCallAndErrors(t *testing.T) {
	srv := rpctest.New(map[string]rpctest.Handler{
		"eth_chainId": rpctest.Static("0x1"),
		"eth_boom":    rpctest.Err(-32000, "execution reverted"),
	})
	defer srv.Close()
	c := rpc.New(srv.URL, rpc.WithTimeout(2*time.Second))
	ctx := context.Background()

	var id string
	if err := c.CallInto(ctx, &id, "eth_chainId"); err != nil || id != "0x1" {
		t.Fatalf("eth_chainId = %q, %v", id, err)
	}
	_, err := c.Call(ctx, "eth_boom")
	var re *rpc.Error
	if !errors.As(err, &re) || re.Code != -32000 {
		t.Fatalf("want *rpc.Error -32000, got %v", err)
	}
	if rpc.Classify(err) != rpc.Failed {
		t.Fatalf("classify: want Failed, got %v", rpc.Classify(err))
	}
	_, err = c.Call(ctx, "debug_nope")
	if !rpc.IsMethodNotFound(err) || rpc.Classify(err) != rpc.Unsupported {
		t.Fatalf("want method-not-found, got %v", err)
	}
}

func TestHTTPStatusClassification(t *testing.T) {
	cases := []struct {
		status int
		body   string
		want   rpc.Kind
	}{
		{429, `rate limited`, rpc.RateLimited},
		{403, `{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"Archive requests require a personal token"}}`, rpc.Unsupported},
		{403, `{"error":"usage limit reached, slow down"}`, rpc.RateLimited},
		{404, `not found`, rpc.Unsupported},
		{500, `internal`, rpc.Failed},
		{502, `bad gateway`, rpc.Failed},
		{200, `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limit exceeded"}}`, rpc.RateLimited},
		{200, `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"query returned more than 10000 results"}}`, rpc.Failed},
		{200, `{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"You've reached the usage limit for your current plan"}}`, rpc.RateLimited},
		{200, `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}`, rpc.Unsupported},
		{200, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"debug_traceCall is not available on the free tier"}}`, rpc.Unsupported},
		{200, `{"jsonrpc":"2.0","id":1,"error":{"code":-32029,"message":"Too Many Requests"}}`, rpc.RateLimited},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%d_%s", tc.status, tc.want), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			c := rpc.New(srv.URL, rpc.WithTimeout(time.Second))
			_, err := c.Call(context.Background(), "eth_blockNumber")
			if err == nil {
				t.Fatal("expected error")
			}
			if got := rpc.Classify(err); got != tc.want {
				t.Fatalf("classify(%v) = %v, want %v", err, got, tc.want)
			}
			if tc.status != 200 {
				var he *rpc.HTTPError
				if !errors.As(err, &he) || he.StatusCode != tc.status {
					t.Fatalf("want HTTPError %d, got %v", tc.status, err)
				}
			}
		})
	}
}

func TestEmbeddedRPCErrorInHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		fmt.Fprint(w, `[{"id":1,"jsonrpc":"2.0","error":{"message":"Batch of more than 3 requests are not allowed","code":-32600}}]`)
	}))
	defer srv.Close()
	c := rpc.New(srv.URL, rpc.WithTimeout(time.Second))
	_, err := c.Batch(context.Background(), []rpc.Request{c.NewRequest("eth_blockNumber")})
	var he *rpc.HTTPError
	if !errors.As(err, &he) || he.RPC == nil || he.RPC.Code != -32600 {
		t.Fatalf("want HTTPError with embedded rpc error, got %#v", err)
	}
	var re *rpc.Error
	if !errors.As(err, &re) {
		t.Fatal("errors.As should reach the embedded *rpc.Error")
	}
}

func TestBatch(t *testing.T) {
	srv := rpctest.New(map[string]rpctest.Handler{
		"eth_chainId":     rpctest.Static("0x1"),
		"eth_blockNumber": rpctest.Static("0x10"),
	})
	defer srv.Close()
	c := rpc.New(srv.URL, rpc.WithTimeout(2*time.Second))
	reqs := []rpc.Request{
		c.NewRequest("eth_blockNumber"),
		c.NewRequest("nope"),
		c.NewRequest("eth_chainId"),
	}
	resps, err := c.Batch(context.Background(), reqs)
	if err != nil {
		t.Fatal(err)
	}
	if len(resps) != 3 {
		t.Fatalf("got %d responses", len(resps))
	}
	var s string
	if err := json.Unmarshal(resps[0].Result, &s); err != nil || s != "0x10" {
		t.Fatalf("resp[0] = %s", resps[0].Result)
	}
	if resps[1].Error == nil || resps[1].Error.Code != -32601 {
		t.Fatalf("resp[1] should be method not found: %+v", resps[1])
	}
	if err := json.Unmarshal(resps[2].Result, &s); err != nil || s != "0x1" {
		t.Fatalf("resp[2] = %s", resps[2].Result)
	}

	srv.MaxBatch = 2
	_, err = c.Batch(context.Background(), reqs)
	var re *rpc.Error
	if !errors.As(err, &re) || re.Code != -32600 {
		t.Fatalf("want single error object for oversized batch, got %v", err)
	}
}

func TestTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	c := rpc.New(srv.URL, rpc.WithTimeout(50*time.Millisecond))
	_, err := c.Call(context.Background(), "eth_blockNumber")
	if err == nil || !rpc.IsTimeout(err) || rpc.Classify(err) != rpc.Timeout {
		t.Fatalf("want timeout, got %v", err)
	}
}

func TestHex(t *testing.T) {
	n, err := rpc.ParseUint64("0x1a")
	if err != nil || n != 26 {
		t.Fatalf("ParseUint64 = %d, %v", n, err)
	}
	if _, err := rpc.ParseUint64("0x"); err == nil {
		t.Fatal("expected error for empty hex")
	}
	if n, err := rpc.ParseUint64("42"); err != nil || n != 42 {
		t.Fatalf("decimal fallback = %d, %v", n, err)
	}
	b, err := rpc.ParseBig("0xde0b6b3a7640000")
	if err != nil || b.String() != "1000000000000000000" {
		t.Fatalf("ParseBig = %v, %v", b, err)
	}
	if rpc.Hex(255) != "0xff" {
		t.Fatal("Hex")
	}
}
