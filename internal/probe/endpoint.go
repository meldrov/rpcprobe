package probe

import (
	"bufio"
	"fmt"
	"io"
	"net/url"
	"strings"
)

// Endpoint is a JSON-RPC endpoint to probe.
type Endpoint struct {
	Label string
	URL   string // http(s) URL used for JSON-RPC calls
	WSURL string // optional ws(s) URL used for the subscription probe
}

// ParseEndpoint parses a single endpoint spec: "url", "label=url", optionally
// followed by a whitespace-separated ws(s) URL. A ws(s) URL given as the main
// URL is used for the WebSocket probe and converted to http(s) for JSON-RPC.
func ParseEndpoint(spec string) (Endpoint, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return Endpoint{}, fmt.Errorf("empty endpoint")
	}
	fields := strings.Fields(spec)
	main := fields[0]
	var ep Endpoint
	if i := strings.Index(main, "="); i > 0 && !strings.Contains(main[:i], "/") && !strings.Contains(main[:i], ":") {
		ep.Label = main[:i]
		main = main[i+1:]
	}
	u, err := url.Parse(main)
	if err != nil {
		return Endpoint{}, fmt.Errorf("invalid URL %q: %w", main, err)
	}
	if u.Host == "" {
		return Endpoint{}, fmt.Errorf("invalid URL %q: missing host", main)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		ep.URL = main
	case "ws", "wss":
		ep.WSURL = main
		hu := *u
		if strings.EqualFold(u.Scheme, "ws") {
			hu.Scheme = "http"
		} else {
			hu.Scheme = "https"
		}
		ep.URL = hu.String()
	default:
		return Endpoint{}, fmt.Errorf("unsupported URL scheme %q in %q", u.Scheme, main)
	}
	if len(fields) > 1 {
		ws := fields[1]
		wu, err := url.Parse(ws)
		if err != nil || wu.Host == "" || !(strings.EqualFold(wu.Scheme, "ws") || strings.EqualFold(wu.Scheme, "wss")) {
			return Endpoint{}, fmt.Errorf("invalid WebSocket URL %q for endpoint %q", ws, main)
		}
		ep.WSURL = ws
	}
	if ep.Label == "" {
		ep.Label = DefaultLabel(ep.URL)
	}
	return ep, nil
}

// ParseEndpointsFile reads one endpoint per line. Blank lines and lines
// starting with '#' are ignored; trailing "# comments" are stripped.
func ParseEndpointsFile(r io.Reader) ([]Endpoint, error) {
	var eps []Endpoint
	sc := bufio.NewScanner(r)
	line := 0
	for sc.Scan() {
		line++
		s := sc.Text()
		if i := strings.Index(s, "#"); i >= 0 {
			s = s[:i]
		}
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		ep, err := ParseEndpoint(s)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		eps = append(eps, ep)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return eps, nil
}

// DefaultLabel derives a short label from a URL (its hostname).
func DefaultLabel(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return raw
	}
	return u.Hostname()
}

// DedupeLabels makes labels unique by appending #2, #3, ... to repeats.
func DedupeLabels(eps []Endpoint) {
	seen := map[string]int{}
	for i := range eps {
		l := eps[i].Label
		seen[l]++
		if n := seen[l]; n > 1 {
			eps[i].Label = fmt.Sprintf("%s#%d", l, n)
		}
	}
}
