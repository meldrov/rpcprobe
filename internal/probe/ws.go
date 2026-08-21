package probe

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/meldrov/rpcprobe/internal/rpc"
)

// Subscribe dials wsURL, subscribes to newHeads and waits for the first
// header or until timeout elapses. It never blocks longer than timeout plus
// the dial timeout.
func Subscribe(ctx context.Context, wsURL string, dialTimeout, timeout time.Duration, userAgent string) *WSResult {
	res := &WSResult{URL: wsURL, Status: "error"}
	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	start := time.Now()
	conn, _, err := websocket.Dial(dctx, wsURL, &websocket.DialOptions{
		HTTPHeader: map[string][]string{"User-Agent": {userAgent}},
	})
	if err != nil {
		res.Error = short(err)
		if rpc.IsTimeout(err) {
			res.Status = "timeout"
		}
		return res
	}
	defer conn.Close(websocket.StatusNormalClosure, "done")
	conn.SetReadLimit(32 << 20)
	res.Connect = Duration(time.Since(start))

	sctx, cancel2 := context.WithTimeout(ctx, timeout)
	defer cancel2()

	req := rpc.Request{JSONRPC: "2.0", ID: 1, Method: "eth_subscribe", Params: []any{"newHeads"}}
	buf, _ := json.Marshal(req)
	if err := conn.Write(sctx, websocket.MessageText, buf); err != nil {
		res.Error = "write: " + short(err)
		return res
	}
	subStart := time.Now()
	var subID string
	for {
		_, msg, err := conn.Read(sctx)
		if err != nil {
			if sctx.Err() != nil || rpc.IsTimeout(err) {
				res.Status = "timeout"
				if subID == "" {
					res.Error = "no response to eth_subscribe"
				} else {
					res.Error = fmt.Sprintf("no newHeads notification within %s", timeout)
				}
			} else {
				res.Error = "read: " + short(err)
			}
			return res
		}
		var frame struct {
			ID     json.RawMessage `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *rpc.Error      `json:"error"`
			Method string          `json:"method"`
			Params struct {
				Subscription string          `json:"subscription"`
				Result       json.RawMessage `json:"result"`
			} `json:"params"`
		}
		if err := json.Unmarshal(msg, &frame); err != nil {
			res.Error = "decode: " + short(err)
			return res
		}
		switch {
		case frame.Error != nil:
			res.Error = short(frame.Error)
			if rpc.IsMethodNotFound(frame.Error) {
				res.Status = "unsupported"
			}
			return res
		case frame.Method == "eth_subscription":
			var hdr struct {
				Number string `json:"number"`
			}
			_ = json.Unmarshal(frame.Params.Result, &hdr)
			if n, err := rpc.ParseUint64(hdr.Number); err == nil {
				res.Head = n
			}
			res.FirstHeader = Duration(time.Since(subStart))
			res.Status = "ok"
			return res
		case len(frame.ID) > 0 && len(frame.Result) > 0:
			_ = json.Unmarshal(frame.Result, &subID)
			if subID == "" {
				res.Error = "unexpected subscribe result: " + strings.TrimSpace(string(frame.Result))
				return res
			}
		}
	}
}
