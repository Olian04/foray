package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Olian04/foray/core"
	"github.com/Olian04/foray/duration"
	"github.com/Olian04/foray/kube"
)

// ageString renders a duration compactly: 45s, 12m, 3h, 2d.
func ageString(d time.Duration) string {
	switch {
	case d < 0:
		return "0s"
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dd", int(d.Hours()/24))
}

func (a *app) cmdLs(args []string) int {
	fs := a.flagSet("ls")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "targets")
	launch := fs.String("launch", "", "only this launch id")
	mine := fs.Bool("mine", false, "only runs you deployed")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 0, ""); code >= 0 {
		return code
	}
	c, code := a.load(*cfgPath)
	if code >= 0 {
		return code
	}
	res, err := c.List(background(), core.Filter{Targets: splitList(*on), LaunchID: *launch, Mine: *mine})
	if err != nil {
		return a.errf("%v", err)
	}
	tw := tabwriter.NewWriter(a.stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "TARGET\tRUN\tLAUNCH\tSCRIPT\tDEPLOYER\tSTATE\tAGE")
	stale := 0
	for _, r := range res.Runs {
		age := a.now().Sub(r.CreatedAt)
		state := string(r.State)
		if r.State == kube.StateSuspended && age > core.DefaultGCGrace {
			state = "stale" // never started; nothing will ever expire it
			stale++
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", r.Target, r.RunID, r.LaunchID, r.Script, r.Deployer, state, ageString(age))
	}
	tw.Flush()
	if stale > 0 {
		fmt.Fprintf(a.stderr, "foray: %d stale run(s) were created but never started; `foray gc` removes them\n", stale)
	}
	for _, e := range res.Errors {
		fmt.Fprintf(a.stderr, "foray: warning: %v\n", e)
	}
	if len(res.Errors) > 0 {
		return 1
	}
	return 0
}

func (a *app) cmdLogs(args []string) int {
	fs := a.flagSet("logs")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "target")
	follow := fs.Bool("f", false, "follow")
	since := fs.String("since", "", "only logs newer than this duration, e.g. 10m")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 1, "a run id"); code >= 0 {
		return code
	}
	if *on == "" {
		return a.errf("--on is required (one target)")
	}
	opts := core.LogOptions{Follow: *follow}
	if *since != "" {
		d, err := duration.Parse(*since)
		if err != nil {
			return a.errf("--since: %v", err)
		}
		opts.Since = d
	}
	c, code := a.loadWithHistory(*cfgPath)
	if code >= 0 {
		return code
	}
	ctx, stop := signal.NotifyContext(background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	rc, err := c.Logs(ctx, core.RunRef{Target: *on, RunID: pos[0]}, opts)
	if errors.Is(err, core.ErrRunNotFound) {
		// The Job has expired. If this machine launched it, its log was kept.
		if stored, serr := c.StoredLogs(ctx, pos[0]); serr == nil {
			fmt.Fprintln(a.stderr, "foray: the run is no longer on the cluster; showing the log kept in local history")
			rc, err = stored, nil
		}
	}
	if err != nil {
		return a.failf("%v", err)
	}
	defer func() { _ = rc.Close() }()
	if _, err := io.Copy(a.stdout, rc); err != nil && ctx.Err() == nil {
		return a.failf("reading logs: %v", err)
	}
	return 0
}

func (a *app) cmdWatch(args []string) int {
	fs := a.flagSet("watch")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "target")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 1, "a run id"); code >= 0 {
		return code
	}
	if *on == "" {
		return a.errf("--on is required (one target)")
	}
	c, code := a.load(*cfgPath)
	if code >= 0 {
		return code
	}
	// Interrupting only stops watching; the run keeps going.
	ctx, stop := signal.NotifyContext(background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	events, err := c.Watch(ctx, core.RunRef{Target: *on, RunID: pos[0]})
	if err != nil {
		return a.failf("%v", err)
	}
	r := newRenderer(a.stdout, a.stderr, len(*on))
	var finished *core.Finished
	for ev := range events {
		r.render(ev)
		if ev.Kind == core.RunFinished {
			finished = ev.Finished
		}
	}
	switch {
	case ctx.Err() != nil:
		fmt.Fprintln(a.stderr, "foray: stopped watching; the run is still going")
		return 130
	case finished != nil && finished.Phase == core.PhaseSucceeded:
		return 0
	}
	return 1
}

func (a *app) cmdRm(args []string) int {
	fs := a.flagSet("rm")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "target")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 1, "a run id"); code >= 0 {
		return code
	}
	if *on == "" {
		return a.errf("--on is required (one target)")
	}
	c, code := a.load(*cfgPath)
	if code >= 0 {
		return code
	}
	if err := c.Cancel(background(), core.RunRef{Target: *on, RunID: pos[0]}); err != nil {
		return a.failf("%v", err)
	}
	fmt.Fprintf(a.stderr, "foray: removed run %s on %s\n", pos[0], *on)
	return 0
}

func (a *app) cmdGC(args []string) int {
	fs := a.flagSet("gc")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "targets")
	grace := fs.String("grace", "", "only runs older than this (default 5m, minimum 1m)")
	dry := fs.Bool("dry-run", false, "list what would be removed")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 0, ""); code >= 0 {
		return code
	}
	opts := core.GCOptions{Targets: splitList(*on), DryRun: *dry}
	if *grace != "" {
		d, err := duration.Parse(*grace)
		if err != nil {
			return a.errf("--grace: %v", err)
		}
		opts.Grace = d
	}
	c, code := a.load(*cfgPath)
	if code >= 0 {
		return code
	}
	res, err := c.GC(background(), opts)
	if err != nil {
		return a.errf("%v", err)
	}
	verb := "removed"
	if *dry {
		verb = "would remove"
	}
	for _, r := range res.Removed {
		fmt.Fprintf(a.stdout, "%s %s on %s (script %s, created %s ago)\n", verb, r.RunID, r.Target, r.Script, ageString(a.now().Sub(r.CreatedAt)))
	}
	if len(res.Removed) == 0 && len(res.Errors) == 0 {
		fmt.Fprintln(a.stderr, "foray: nothing to remove")
	}
	for _, e := range res.Errors {
		fmt.Fprintf(a.stderr, "foray: %v\n", e)
	}
	if len(res.Errors) > 0 {
		return 1
	}
	return 0
}
