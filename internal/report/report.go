// Package report renders probe results as text tables, Markdown or JSON.
package report

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"

	"github.com/meldrov/rpcprobe/internal/probe"
	"github.com/meldrov/rpcprobe/internal/rpc"
)

// Format is an output format name.
type Format string

// Supported formats.
const (
	FormatText     Format = "text"
	FormatJSON     Format = "json"
	FormatMarkdown Format = "markdown"
)

// ParseFormat validates a format name.
func ParseFormat(s string) (Format, error) {
	switch strings.ToLower(s) {
	case "", "text", "table":
		return FormatText, nil
	case "json":
		return FormatJSON, nil
	case "md", "markdown":
		return FormatMarkdown, nil
	}
	return "", fmt.Errorf("unknown format %q (want text, json or markdown)", s)
}

// Write renders rep in the given format.
func Write(w io.Writer, rep *probe.Report, f Format) error {
	switch f {
	case FormatJSON:
		return JSON(w, rep)
	case FormatMarkdown:
		return Markdown(w, rep)
	default:
		return Text(w, rep)
	}
}

// JSON writes the report as indented JSON. The schema is documented in the README.
func JSON(w io.Writer, rep *probe.Report) error {
	if rep.Violations == nil {
		rep.Violations = []probe.Violation{}
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(rep)
}

// overview row cells
func overviewHeader() []string {
	return []string{"ENDPOINT", "CHAIN", "HEAD", "LAG", "P50", "P95", "MAX", "ERR", "CONSISTENCY", "BURST", "BATCH", "LOGS RANGE", "ARCHIVE", "WS"}
}

func overviewRow(r *probe.Result) []string {
	if !r.Reachable {
		return []string{r.Label, "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", wsCell(r)}
	}
	return []string{
		r.Label,
		fmt.Sprint(r.ChainID),
		fmt.Sprint(r.Head),
		lagCell(r),
		r.Latency.P50.String(),
		r.Latency.P95.String(),
		r.Latency.Max.String(),
		fmt.Sprintf("%d/%d", r.Latency.Errors, r.Latency.Samples),
		r.Consistency.Status,
		burstCell(r),
		batchCell(r),
		logsCell(r),
		archiveCell(r),
		wsCell(r),
	}
}

func lagCell(r *probe.Result) string {
	if r.Lag < 0 {
		return "?"
	}
	return fmt.Sprint(r.Lag)
}

func burstCell(r *probe.Result) string {
	rl := r.RateLimit
	switch rl.Status {
	case "ok":
		if rl.Errors > 0 {
			return fmt.Sprintf("ok (%d err)", rl.Errors)
		}
		return fmt.Sprintf("ok %d/%d", rl.OK, rl.Burst)
	case "rate-limited":
		return fmt.Sprintf("limited %d/%d", rl.Limited, rl.Burst)
	case "skipped":
		return "-"
	default:
		return rl.Status
	}
}

func batchCell(r *probe.Result) string {
	b := r.Batch
	switch {
	case b.Status == rpc.Skipped:
		return "-"
	case b.Status == rpc.OK && b.FailedAt == 0:
		return fmt.Sprintf(">=%d", b.MaxSize)
	case b.Status == rpc.OK || (b.MaxSize > 0 && b.Status == rpc.RateLimited):
		return fmt.Sprintf("%d", b.MaxSize)
	default:
		return b.Status.String()
	}
}

func logsCell(r *probe.Result) string {
	g := r.GetLogs
	switch {
	case g.Status == rpc.Skipped:
		return "-"
	case g.Status == rpc.OK && g.FailedAt == 0:
		return fmt.Sprintf(">=%d", g.MaxRange)
	case g.Status == rpc.OK:
		return fmt.Sprintf("<=%d", g.MaxRange)
	default:
		return g.Status.String()
	}
}

func archiveCell(r *probe.Result) string {
	if r.Archive.Level == probe.ArchiveSkipped {
		return "-"
	}
	return r.Archive.Level
}

func wsCell(r *probe.Result) string {
	if r.WS == nil {
		return "-"
	}
	switch r.WS.Status {
	case "ok":
		return "ok " + r.WS.FirstHeader.String()
	default:
		return r.WS.Status
	}
}

func methodNames(rep *probe.Report) []string {
	names := append([]string(nil), probe.MethodNames...)
	seen := map[string]bool{}
	for _, n := range names {
		seen[n] = true
	}
	var extra []string
	for _, r := range rep.Endpoints {
		for k := range r.Methods {
			if !seen[k] {
				seen[k] = true
				extra = append(extra, k)
			}
		}
	}
	sort.Strings(extra)
	return append(names, extra...)
}

func methodCell(r *probe.Result, name string) string {
	if !r.Reachable {
		return "-"
	}
	mr, ok := r.Methods[name]
	if !ok {
		return "-"
	}
	if name == "eth_getLogs" && mr.Status == rpc.OK {
		return logsCell(r)
	}
	return mr.Status.String()
}

// Text writes the human-readable report.
func Text(w io.Writer, rep *probe.Report) error {
	fmt.Fprintf(w, "rpcprobe check: %d endpoint(s)%s\n\n", len(rep.Endpoints), chainsLine(rep))

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, strings.Join(overviewHeader(), "\t"))
	for _, r := range rep.Endpoints {
		fmt.Fprintln(tw, strings.Join(overviewRow(r), "\t"))
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	// Method matrix (only if at least one reachable endpoint has results).
	if anyMethods(rep) {
		fmt.Fprintln(w)
		tw = tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		hdr := []string{"METHOD"}
		for _, r := range rep.Endpoints {
			hdr = append(hdr, r.Label)
		}
		fmt.Fprintln(tw, strings.Join(hdr, "\t"))
		for _, name := range methodNames(rep) {
			row := []string{name}
			for _, r := range rep.Endpoints {
				row = append(row, methodCell(r, name))
			}
			fmt.Fprintln(tw, strings.Join(row, "\t"))
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}

	// Notes.
	fmt.Fprintln(w)
	for _, r := range rep.Endpoints {
		notes := notesFor(r)
		if len(notes) == 0 {
			continue
		}
		fmt.Fprintf(w, "%s:\n", r.Label)
		for _, n := range notes {
			fmt.Fprintf(w, "  - %s\n", n)
		}
	}

	// Summary.
	fmt.Fprintln(w, summaryLine(rep))
	if len(rep.Violations) > 0 {
		fmt.Fprintln(w, "violations:")
		for _, v := range rep.Violations {
			fmt.Fprintf(w, "  - %s: %s: %s\n", v.Endpoint, v.Rule, v.Message)
		}
	}
	return nil
}

// chainsLine renders ", chain 1: max head N (consistency block M)" for every chain.
func chainsLine(rep *probe.Report) string {
	var sb strings.Builder
	for _, cs := range rep.Chains {
		fmt.Fprintf(&sb, ", chain %d: max head %d, consistency block %d", cs.ChainID, cs.MaxHead, cs.ConsistencyBlock)
	}
	return sb.String()
}

func anyMethods(rep *probe.Report) bool {
	for _, r := range rep.Endpoints {
		if r.Reachable && len(r.Methods) > 0 {
			return true
		}
	}
	return false
}

func notesFor(r *probe.Result) []string {
	var notes []string
	if !r.Reachable {
		notes = append(notes, "unreachable: "+r.Error)
	} else {
		if r.ClientVersion != "" {
			notes = append(notes, "client: "+r.ClientVersion)
		}
		if r.Consistency.Status == probe.ConsistencyInconsistent {
			notes = append(notes, fmt.Sprintf("INCONSISTENT block %d hash %s (%s)", r.Consistency.Block, r.Consistency.Hash, r.Consistency.Detail))
		}
		if r.Consistency.Status == probe.ConsistencyUnknown || r.Consistency.Status == probe.ConsistencyBehind {
			notes = append(notes, fmt.Sprintf("consistency %s: %s", r.Consistency.Status, r.Consistency.Detail))
		}
		if r.GetLogs.Status == rpc.OK && r.GetLogs.FailedAt > 0 {
			notes = append(notes, fmt.Sprintf("eth_getLogs: %d-block range ok, %d-block range failed: %s", r.GetLogs.MaxRange, r.GetLogs.FailedAt, r.GetLogs.Detail))
		} else if r.GetLogs.Status != rpc.OK && r.GetLogs.Detail != "" {
			notes = append(notes, "eth_getLogs: "+r.GetLogs.Status.String()+": "+r.GetLogs.Detail)
		}
		if r.Batch.FailedAt > 0 {
			notes = append(notes, fmt.Sprintf("batch: size %d failed: %s", r.Batch.FailedAt, r.Batch.Detail))
		}
		if r.RateLimit.Status == "rate-limited" || r.RateLimit.Status == "error" {
			notes = append(notes, fmt.Sprintf("burst: %s (%d ok, %d limited, %d errors): %s", r.RateLimit.Status, r.RateLimit.OK, r.RateLimit.Limited, r.RateLimit.Errors, r.RateLimit.Detail))
		}
		// Method failures, grouped by identical status+detail so a provider
		// that throttles everything produces one line, not eight.
		type key struct{ status, detail string }
		groups := map[key][]string{}
		var order []key
		for _, name := range probe.MethodNames {
			mr, ok := r.Methods[name]
			if !ok || name == "eth_getLogs" || mr.Status == rpc.OK || mr.Status == rpc.Unsupported || mr.Detail == "" {
				continue
			}
			k := key{mr.Status.String(), mr.Detail}
			if _, seen := groups[k]; !seen {
				order = append(order, k)
			}
			groups[k] = append(groups[k], name)
		}
		for _, k := range order {
			notes = append(notes, fmt.Sprintf("%s: %s: %s", strings.Join(groups[k], ", "), k.status, k.detail))
		}
	}
	if r.WS != nil && r.WS.Status != "ok" {
		notes = append(notes, fmt.Sprintf("ws %s: %s (%s)", r.WS.Status, r.WS.Error, r.WS.URL))
	}
	for _, wn := range r.Warnings {
		notes = append(notes, "warning: "+wn)
	}
	return notes
}

func summaryLine(rep *probe.Report) string {
	var up, lagging, inconsistent, limited int
	for _, r := range rep.Endpoints {
		if !r.Reachable {
			continue
		}
		up++
		if r.Lag > 0 {
			lagging++
		}
		if r.Consistency.Status == probe.ConsistencyInconsistent {
			inconsistent++
		}
		if r.RateLimit.Status == "rate-limited" {
			limited++
		}
	}
	return fmt.Sprintf("summary: %d/%d reachable, %d lagging, %d inconsistent, %d rate-limited, %d violation(s)",
		up, len(rep.Endpoints), lagging, inconsistent, limited, len(rep.Violations))
}

// Markdown writes the report as GitHub-flavoured Markdown tables.
func Markdown(w io.Writer, rep *probe.Report) error {
	fmt.Fprintf(w, "### rpcprobe check\n\n%d endpoint(s)%s\n\n", len(rep.Endpoints), chainsLine(rep))
	mdTable(w, overviewHeader(), func(yield func([]string)) {
		for _, r := range rep.Endpoints {
			yield(overviewRow(r))
		}
	})
	if anyMethods(rep) {
		fmt.Fprintln(w)
		hdr := []string{"METHOD"}
		for _, r := range rep.Endpoints {
			hdr = append(hdr, r.Label)
		}
		mdTable(w, hdr, func(yield func([]string)) {
			for _, name := range methodNames(rep) {
				row := []string{"`" + name + "`"}
				for _, r := range rep.Endpoints {
					row = append(row, methodCell(r, name))
				}
				yield(row)
			}
		})
	}
	fmt.Fprintln(w)
	for _, r := range rep.Endpoints {
		notes := notesFor(r)
		if len(notes) == 0 {
			continue
		}
		fmt.Fprintf(w, "**%s**\n\n", r.Label)
		for _, n := range notes {
			fmt.Fprintf(w, "- %s\n", mdEscape(n))
		}
		fmt.Fprintln(w)
	}
	fmt.Fprintln(w, mdEscape(summaryLine(rep)))
	if len(rep.Violations) > 0 {
		fmt.Fprintln(w, "\nViolations:")
		for _, v := range rep.Violations {
			fmt.Fprintf(w, "- %s: %s: %s\n", v.Endpoint, v.Rule, mdEscape(v.Message))
		}
	}
	return nil
}

func mdTable(w io.Writer, hdr []string, rows func(yield func([]string))) {
	fmt.Fprintln(w, "| "+strings.Join(hdr, " | ")+" |")
	seps := make([]string, len(hdr))
	for i := range seps {
		seps[i] = "---"
	}
	fmt.Fprintln(w, "| "+strings.Join(seps, " | ")+" |")
	rows(func(cells []string) {
		for i := range cells {
			cells[i] = mdEscape(cells[i])
		}
		fmt.Fprintln(w, "| "+strings.Join(cells, " | ")+" |")
	})
}

func mdEscape(s string) string {
	return strings.ReplaceAll(s, "|", "\\|")
}
