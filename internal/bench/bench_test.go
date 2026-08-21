package bench_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/meldrov/rpcprobe/internal/bench"
	"github.com/meldrov/rpcprobe/internal/rpc"
	"github.com/meldrov/rpcprobe/internal/rpctest"
)

func TestRun(t *testing.T) {
	srv := rpctest.New(rpctest.EVMNode(1, 1000, "", 0, 0))
	defer srv.Close()
	c := rpc.New(srv.URL, rpc.WithTimeout(time.Second))
	res := bench.Run(context.Background(), c, bench.Options{RPS: 100, Duration: 300 * time.Millisecond, Method: "eth_blockNumber"})
	if res.Requests < 15 || res.Requests > 35 {
		t.Fatalf("requests = %d, want roughly 30", res.Requests)
	}
	if res.Errors != 0 || res.P50 == 0 || res.P99 < res.P50 || res.AchievedRPS <= 0 {
		t.Fatalf("result = %+v", res)
	}
	res = bench.Run(context.Background(), c, bench.Options{RPS: 100, Duration: 200 * time.Millisecond, Method: "no_such_method", Params: []any{"0x1"}})
	if res.Errors != res.Requests || res.ErrorRate != 1 || res.ErrorKinds["rpc--32601"] == 0 {
		t.Fatalf("errors = %+v", res)
	}
	var buf bytes.Buffer
	bench.WriteText(&buf, res)
	if !strings.Contains(buf.String(), "achieved rps") || !strings.Contains(buf.String(), "rpc--32601") {
		t.Fatalf("text:\n%s", buf.String())
	}
	buf.Reset()
	if err := bench.WriteJSON(&buf, res); err != nil || !strings.Contains(buf.String(), `"achieved_rps"`) {
		t.Fatalf("json: %v %s", err, buf.String())
	}
}
