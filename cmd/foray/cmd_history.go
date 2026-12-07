package main

import (
	"errors"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/core"
	"github.com/Olian04/foray/store"
)

// openHistory opens the SQLite history configured by cfg and applies its
// retention. It is the production value of app.openStore.
func openHistory(cfg *config.Config) (core.Store, io.Closer, error) {
	path, err := cfg.History.DBPath()
	if err != nil {
		return nil, nil, err
	}
	s, err := store.Open(path, store.WithMaxLogBytes(cfg.History.LogCap()))
	if err != nil {
		return nil, nil, err
	}
	if keep := cfg.History.KeepFor(); keep > 0 {
		if _, err := s.Prune(background(), time.Now().Add(-keep)); err != nil {
			_ = s.Close()
			return nil, nil, err
		}
	}
	return s, s, nil
}

// noHistory explains a missing store in terms of what the user can change.
func (a *app) noHistory() int {
	return a.failf("local history is disabled (history.enabled is false in the config)")
}

func (a *app) cmdHistory(args []string) int {
	fs := a.flagSet("history")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "only this target")
	script := fs.String("script", "", "only this script file name")
	launch := fs.String("launch", "", "only this launch id")
	phase := fs.String("phase", "", "only runs that ended this way: succeeded, failed, deadline_exceeded, cancelled, error")
	limit := fs.Int("n", 20, "how many runs to show")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 0, ""); code >= 0 {
		return code
	}
	if *limit <= 0 {
		return a.errf("-n must be positive")
	}
	c, code := a.loadWithHistory(*cfgPath)
	if code >= 0 {
		return code
	}
	runs, err := c.HistoryRuns(background(), core.HistoryFilter{
		Target: *on, Script: *script, LaunchID: *launch, Phase: core.Phase(*phase), Limit: *limit,
	})
	if errors.Is(err, core.ErrNoHistory) {
		return a.noHistory()
	}
	if err != nil {
		return a.failf("%v", err)
	}
	tw := tabwriter.NewWriter(a.stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "RUN\tTARGET\tSCRIPT\tRESULT\tEXIT\tAGE")
	for _, r := range runs {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", r.RunID, r.Target, r.Script, phaseString(r), exitString(r.ExitCode), ageString(a.now().Sub(r.CreatedAt)))
	}
	tw.Flush()
	return 0
}

// phaseString names an outcome; a run whose client died before it reported one
// is "unknown", not "running": the cluster, not the history, knows that.
func phaseString(r core.HistoryRun) string {
	if r.Phase == "" {
		return "unknown"
	}
	return string(r.Phase)
}

func exitString(c *int32) string {
	if c == nil {
		return "-"
	}
	return fmt.Sprint(*c)
}

func (a *app) cmdShow(args []string) int {
	fs := a.flagSet("show")
	cfgPath := configFlag(fs)
	logs := fs.Bool("logs", false, "print only the recorded log")
	script := fs.Bool("script", false, "print only the recorded script")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 1, "a run id"); code >= 0 {
		return code
	}
	if *logs && *script {
		return a.errf("--logs and --script are mutually exclusive")
	}
	c, code := a.loadWithHistory(*cfgPath)
	if code >= 0 {
		return code
	}
	ctx := background()
	if *logs {
		rc, err := c.StoredLogs(ctx, pos[0])
		if err != nil {
			return a.historyErr(err)
		}
		defer func() { _ = rc.Close() }()
		if _, err := io.Copy(a.stdout, rc); err != nil {
			return a.failf("reading logs: %v", err)
		}
		return 0
	}
	d, err := c.Show(ctx, pos[0])
	if err != nil {
		return a.historyErr(err)
	}
	if *script {
		_, _ = a.stdout.Write(d.Source)
		return 0
	}
	w := a.stdout
	fmt.Fprintf(w, "run:        %s\n", d.RunID)
	fmt.Fprintf(w, "launch:     %s\n", d.LaunchID)
	fmt.Fprintf(w, "target:     %s (context %s, namespace %s)\n", d.Target, d.Context, d.Namespace)
	fmt.Fprintf(w, "script:     %s (sha256 %s)\n", d.Script, d.SHA256)
	fmt.Fprintf(w, "runtime:    %s (%s)\n", d.Runtime, d.Image)
	fmt.Fprintf(w, "deployer:   %s\n", d.Deployer)
	fmt.Fprintf(w, "launched:   %s\n", d.CreatedAt.Local().Format(time.RFC3339))
	if !d.FinishedAt.IsZero() {
		fmt.Fprintf(w, "finished:   %s (%s)\n", d.FinishedAt.Local().Format(time.RFC3339), d.FinishedAt.Sub(d.CreatedAt).Round(time.Second))
	}
	fmt.Fprintf(w, "result:     %s\n", phaseString(d.HistoryRun))
	if d.ExitCode != nil {
		fmt.Fprintf(w, "exit code:  %d\n", *d.ExitCode)
	}
	if d.Reason != "" {
		fmt.Fprintf(w, "reason:     %s\n", d.Reason)
	}
	if d.Result != "" {
		fmt.Fprintf(w, "message:    %s\n", d.Result)
	}
	log := fmt.Sprintf("%d bytes", d.LogBytes)
	if d.Truncated {
		log += ", truncated at the size cap"
	}
	fmt.Fprintf(w, "log:        %s (foray show %s --logs)\n", log, d.RunID)
	return 0
}

func (a *app) historyErr(err error) int {
	if errors.Is(err, core.ErrNoHistory) {
		return a.noHistory()
	}
	return a.failf("%v", err)
}
