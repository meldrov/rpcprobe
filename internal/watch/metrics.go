package watch

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"

	"github.com/meldrov/rpcprobe/internal/probe"
)

// Metrics holds the latest round in Prometheus-friendly form and renders the
// text exposition format by hand.
type Metrics struct {
	mu    sync.Mutex
	round *Round
}

// NewMetrics creates an empty registry.
func NewMetrics() *Metrics { return &Metrics{} }

// Update stores the latest round.
func (m *Metrics) Update(rd Round) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := rd
	cp.Endpoints = append([]EndpointStatus(nil), rd.Endpoints...)
	m.round = &cp
}

// ServeHTTP implements the /metrics handler.
func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_ = m.Render(w)
}

// Render writes the exposition text.
func (m *Metrics) Render(w io.Writer) error {
	m.mu.Lock()
	rd := m.round
	m.mu.Unlock()
	var sb strings.Builder
	sb.WriteString("# HELP rpcprobe_up 1 if the endpoint answered eth_blockNumber in the last round.\n# TYPE rpcprobe_up gauge\n")
	sb.WriteString("# HELP rpcprobe_head_block Latest block number reported by the endpoint.\n# TYPE rpcprobe_head_block gauge\n")
	sb.WriteString("# HELP rpcprobe_lag_blocks Blocks behind the highest head among watched endpoints.\n# TYPE rpcprobe_lag_blocks gauge\n")
	sb.WriteString("# HELP rpcprobe_latency_seconds eth_blockNumber latency quantiles from the last round.\n# TYPE rpcprobe_latency_seconds gauge\n")
	sb.WriteString("# HELP rpcprobe_errors_total Failed probe calls since rpcprobe started.\n# TYPE rpcprobe_errors_total counter\n")
	sb.WriteString("# HELP rpcprobe_consistent 1 if the endpoint's block hash matches the majority at the consistency block.\n# TYPE rpcprobe_consistent gauge\n")
	sb.WriteString("# HELP rpcprobe_round Number of completed rounds.\n# TYPE rpcprobe_round counter\n")
	sb.WriteString("# HELP rpcprobe_max_head_block Highest head among watched endpoints of a chain.\n# TYPE rpcprobe_max_head_block gauge\n")
	if rd != nil {
		eps := append([]EndpointStatus(nil), rd.Endpoints...)
		sort.Slice(eps, func(i, j int) bool { return eps[i].Label < eps[j].Label })
		for _, st := range eps {
			l := label(st.Label)
			ch := fmt.Sprintf(",chain=\"%d\"", st.ChainID)
			fmt.Fprintf(&sb, "rpcprobe_up{endpoint=%s%s} %d\n", l, ch, b2i(st.Up))
			if st.Up {
				fmt.Fprintf(&sb, "rpcprobe_head_block{endpoint=%s%s} %d\n", l, ch, st.Head)
				if st.Lag >= 0 {
					fmt.Fprintf(&sb, "rpcprobe_lag_blocks{endpoint=%s%s} %d\n", l, ch, st.Lag)
				}
				fmt.Fprintf(&sb, "rpcprobe_latency_seconds{endpoint=%s%s,quantile=\"0.5\"} %s\n", l, ch, secs(st.P50))
				fmt.Fprintf(&sb, "rpcprobe_latency_seconds{endpoint=%s%s,quantile=\"0.95\"} %s\n", l, ch, secs(st.P95))
			}
			fmt.Fprintf(&sb, "rpcprobe_errors_total{endpoint=%s%s} %d\n", l, ch, st.ErrorsTotal)
			switch st.Consistency {
			case "consistent", "n/a":
				fmt.Fprintf(&sb, "rpcprobe_consistent{endpoint=%s%s} 1\n", l, ch)
			case "inconsistent":
				fmt.Fprintf(&sb, "rpcprobe_consistent{endpoint=%s%s} 0\n", l, ch)
			}
		}
		fmt.Fprintf(&sb, "rpcprobe_round %d\n", rd.Round)
		for _, cs := range rd.Chains {
			fmt.Fprintf(&sb, "rpcprobe_max_head_block{chain=\"%d\"} %d\n", cs.ChainID, cs.MaxHead)
		}
	}
	_, err := io.WriteString(w, sb.String())
	return err
}

func secs(d probe.Duration) string {
	return fmt.Sprintf("%.6f", d.Std().Seconds())
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// label quotes and escapes a Prometheus label value.
func label(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	return `"` + s + `"`
}
