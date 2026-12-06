package main

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"github.com/Olian04/foray/core"
	"github.com/Olian04/foray/plan"
)

// renderer prints events with a per-target prefix. Script output (logs) goes
// to stdout so it can be piped; everything foray itself says goes to stderr.
type renderer struct {
	out, err io.Writer
	width    int
}

func newRenderer(out, err io.Writer, p *plan.Plan) *renderer {
	w := 0
	for _, r := range p.Runs {
		if len(r.Target) > w {
			w = len(r.Target)
		}
	}
	return &renderer{out: out, err: err, width: w}
}

func (r *renderer) prefix(ev core.Event) string {
	return fmt.Sprintf("[%-*s] ", r.width, ev.Target)
}

func (r *renderer) render(ev core.Event) {
	switch ev.Kind {
	case core.RunCreated:
		fmt.Fprintf(r.err, "%screated run %s\n", r.prefix(ev), ev.RunID)
	case core.RunStarted:
		fmt.Fprintf(r.err, "%sstarted\n", r.prefix(ev))
	case core.RunProgress:
		fmt.Fprintf(r.err, "%s%s\n", r.prefix(ev), ev.Message)
	case core.RunLog:
		fmt.Fprintf(r.out, "%s%s\n", r.prefix(ev), ev.Log.Line)
	case core.RunCleanup:
		fmt.Fprintf(r.err, "%sdeleted %s %s\n", r.prefix(ev), ev.Cleanup.Kind, ev.Cleanup.Name)
	case core.RunWarning:
		fmt.Fprintf(r.err, "%swarning: %s\n", r.prefix(ev), ev.Message)
	case core.RunFinished:
		f := ev.Finished
		line := string(f.Phase)
		if f.ExitCode != nil {
			line += fmt.Sprintf(" (exit %d)", *f.ExitCode)
		}
		if f.Reason != "" {
			line += ": " + f.Reason
		}
		fmt.Fprintf(r.err, "%s%s\n", r.prefix(ev), line)
		if f.Result != "" {
			fmt.Fprintf(r.err, "%sresult: %s\n", r.prefix(ev), strings.TrimSpace(f.Result))
		}
	}
}

func (r *renderer) summary(s core.LaunchSummary) {
	fmt.Fprintln(r.err)
	tw := tabwriter.NewWriter(r.err, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "TARGET\tRESULT\tEXIT\tRUN")
	for _, run := range s.Runs {
		exit := "-"
		if run.ExitCode != nil {
			exit = fmt.Sprint(*run.ExitCode)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", run.Target, run.Phase, exit, run.RunID)
	}
	tw.Flush()
}
