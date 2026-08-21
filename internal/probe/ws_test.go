package probe_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/meldrov/rpcprobe/internal/probe"
)

// fakeWS serves a minimal eth_subscribe newHeads endpoint.
func fakeWS(t *testing.T, sendHeader bool, subscribeError bool) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer c.Close(websocket.StatusNormalClosure, "")
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		_, msg, err := c.Read(ctx)
		if err != nil {
			return
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.Unmarshal(msg, &req)
		if req.Method != "eth_subscribe" {
			return
		}
		if subscribeError {
			_ = c.Write(ctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":`+string(req.ID)+`,"error":{"code":-32601,"message":"notifications not supported"}}`))
			return
		}
		_ = c.Write(ctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":`+string(req.ID)+`,"result":"0xcd0c3e8af590364c09d0fa6a1210faf5"}`))
		if sendHeader {
			time.Sleep(20 * time.Millisecond)
			_ = c.Write(ctx, websocket.MessageText, []byte(`{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0xcd0c3e8af590364c09d0fa6a1210faf5","result":{"number":"0x1b4","hash":"0xabc"}}}`))
		}
		<-ctx.Done()
	}))
}

func wsURL(s *httptest.Server) string { return "ws" + strings.TrimPrefix(s.URL, "http") }

func TestSubscribe(t *testing.T) {
	srv := fakeWS(t, true, false)
	defer srv.Close()
	res := probe.Subscribe(context.Background(), wsURL(srv), 2*time.Second, 2*time.Second, "test")
	if res.Status != "ok" || res.Head != 436 || res.FirstHeader == 0 {
		t.Fatalf("got %+v", res)
	}

	slow := fakeWS(t, false, false)
	defer slow.Close()
	res = probe.Subscribe(context.Background(), wsURL(slow), 2*time.Second, 200*time.Millisecond, "test")
	if res.Status != "timeout" {
		t.Fatalf("timeout: got %+v", res)
	}

	bad := fakeWS(t, false, true)
	defer bad.Close()
	res = probe.Subscribe(context.Background(), wsURL(bad), 2*time.Second, time.Second, "test")
	if res.Status != "unsupported" {
		t.Fatalf("unsupported: got %+v", res)
	}
}

func TestRunWithWS(t *testing.T) {
	ws := fakeWS(t, true, false)
	defer ws.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", 500)
	}))
	defer srv.Close()
	opts := testOpts()
	opts.SkipWS = false
	rep := probe.Run(context.Background(), []probe.Endpoint{{Label: "x", URL: srv.URL, WSURL: wsURL(ws)}}, opts)
	r := rep.Endpoints[0]
	if r.Reachable {
		t.Fatal("http side should be unreachable")
	}
	if r.WS == nil || r.WS.Status != "ok" {
		t.Fatalf("ws probe must still run for unreachable http endpoints: %+v", r.WS)
	}
}
