package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/meldrov/rpcprobe/internal/rpctest"
)

func TestUsageAndVersion(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(nil, &out, &errb); code != exitUsage {
		t.Fatalf("no args: exit %d", code)
	}
	if code := run([]string{"bogus"}, &out, &errb); code != exitUsage {
		t.Fatalf("bogus: exit %d", code)
	}
	out.Reset()
	if code := run([]string{"version"}, &out, &errb); code != exitOK || !strings.HasPrefix(out.String(), "rpcprobe ") {
		t.Fatalf("version: %d %q", code, out.String())
	}
	for _, sub := range []string{"check", "watch", "bench"} {
		errb.Reset()
		if code := run([]string{sub, "-h"}, &out, &errb); code != exitOK || !strings.Contains(errb.String(), "Usage: rpcprobe "+sub) {
			t.Fatalf("%s -h: %d %q", sub, code, errb.String())
		}
		if code := run([]string{sub}, &out, &errb); code != exitUsage {
			t.Fatalf("%s without endpoints: exit %d", sub, code)
		}
	}
	if code := run([]string{"check", "--format=xml", "https://x.example"}, &out, &errb); code != exitUsage {
		t.Fatalf("bad format: exit %d", code)
	}
}

func TestLoadEndpoints(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "eps.txt")
	if err := os.WriteFile(f, []byte("a=https://a.example wss://a.example/ws\nhttps://b.example\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	eps, err := loadEndpoints([]string{"c=https://c.example", "https://d.example"}, []string{f}, []string{"c=wss://c.example", "wss://pos.example"})
	if err != nil {
		t.Fatal(err)
	}
	if len(eps) != 4 {
		t.Fatalf("got %d endpoints", len(eps))
	}
	if eps[0].WSURL != "wss://a.example/ws" || eps[2].WSURL != "wss://c.example" || eps[1].WSURL != "wss://pos.example" || eps[3].WSURL != "" {
		t.Fatalf("ws binding: %+v", eps)
	}
	if _, err := loadEndpoints([]string{"https://a.example"}, nil, []string{"nope=wss://x"}); err == nil {
		t.Fatal("unknown label should fail")
	}
	if _, err := loadEndpoints([]string{"https://a.example"}, nil, []string{"wss://x", "wss://y"}); err == nil {
		t.Fatal("too many ws urls should fail")
	}
	if _, err := loadEndpoints(nil, []string{filepath.Join(dir, "missing")}, nil); err == nil {
		t.Fatal("missing file should fail")
	}
}

func TestCheckEndToEnd(t *testing.T) {
	good := rpctest.New(rpctest.EVMNode(1, 1000, "", 0, 0))
	lag := rpctest.New(rpctest.EVMNode(1, 990, "", 0, 0))
	defer good.Close()
	defer lag.Close()
	var out, errb bytes.Buffer
	args := []string{"check", "--samples=2", "--burst=3", "--no-ws", "good=" + good.URL, "lag=" + lag.URL, "--json"}
	if code := run(args, &out, &errb); code != exitOK {
		t.Fatalf("exit %d, stderr %s", code, errb.String())
	}
	var doc map[string]any
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatalf("invalid json: %v\n%s", err, out.String())
	}
	out.Reset()
	args = []string{"check", "--samples=2", "--burst=3", "--no-ws", "--max-lag=5", "good=" + good.URL, "lag=" + lag.URL}
	if code := run(args, &out, &errb); code != exitFail {
		t.Fatalf("max-lag should fail: exit %d\n%s", code, out.String())
	}
	if !strings.Contains(out.String(), "lag: max-lag") {
		t.Fatalf("violation missing:\n%s", out.String())
	}
	out.Reset()
	args = []string{"check", "--samples=2", "--quick", "--no-ws", "--format", "markdown", "good=" + good.URL, "dead=http://127.0.0.1:1"}
	if code := run(args, &out, &errb); code != exitFail || !strings.Contains(out.String(), "| ENDPOINT |") {
		t.Fatalf("unreachable endpoint should fail: exit %d\n%s", code, out.String())
	}
	out.Reset()
	args = []string{"check", "--samples=2", "--burst=2", "--no-ws", "--require", "eth_getLogs,batch,trace_block", "good=" + good.URL}
	if code := run(args, &out, &errb); code != exitOK {
		t.Fatalf("require satisfied: exit %d\n%s", code, out.String())
	}
	args = []string{"check", "--samples=2", "--burst=2", "--no-ws", "--require", "ws", "good=" + good.URL}
	if code := run(args, &out, &errb); code != exitFail {
		t.Fatalf("require ws without ws url should fail: exit %d", code)
	}
}

func TestBenchAndWatchEndToEnd(t *testing.T) {
	srv := rpctest.New(rpctest.EVMNode(1, 1000, "", 0, 0))
	defer srv.Close()
	var out, errb bytes.Buffer
	if code := run([]string{"bench", "--rps", "50", "--duration", "200ms", "--json", srv.URL}, &out, &errb); code != exitOK {
		t.Fatalf("bench: exit %d %s", code, errb.String())
	}
	if !strings.Contains(out.String(), `"achieved_rps"`) {
		t.Fatalf("bench json:\n%s", out.String())
	}
	if code := run([]string{"bench", "--params", "notjson", srv.URL}, &out, &errb); code != exitUsage {
		t.Fatalf("bad params: exit %d", code)
	}
	out.Reset()
	if code := run([]string{"watch", "--rounds", "2", "--interval", "10ms", "--samples", "1", "--json-lines", srv.URL}, &out, &errb); code != exitOK {
		t.Fatalf("watch: exit %d %s", code, errb.String())
	}
	if n := len(strings.Split(strings.TrimSpace(out.String()), "\n")); n != 2 {
		t.Fatalf("watch json lines = %d:\n%s", n, out.String())
	}
}

func TestParseLists(t *testing.T) {
	if xs, err := parseU64List("10000, 500,10"); err != nil || len(xs) != 3 || xs[1] != 500 {
		t.Fatalf("u64: %v %v", xs, err)
	}
	if _, err := parseU64List("0"); err == nil {
		t.Fatal("zero should fail")
	}
	if xs, err := parseIntList("2,5"); err != nil || len(xs) != 2 {
		t.Fatalf("int: %v %v", xs, err)
	}
	if _, err := parseIntList(""); err == nil {
		t.Fatal("empty should fail")
	}
}
