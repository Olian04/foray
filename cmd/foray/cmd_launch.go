package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/Olian04/foray/core"
	"github.com/Olian04/foray/plan"
)

func (a *app) cmdPlan(args []string) int {
	fs := a.flagSet("plan")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "targets")
	output := fs.String("o", "", "yaml or json")
	params := paramFlag{}
	fs.Var(params, "param", "k=v")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 1, "a script path"); code >= 0 {
		return code
	}
	switch {
	case *on == "":
		return a.errf("--on is required (target or group names, comma-separated)")
	case *output != "" && *output != "yaml" && *output != "json":
		return a.errf("-o must be yaml or json")
	}
	c, code := a.load(*cfgPath)
	if code >= 0 {
		return code
	}
	p, err := c.Plan(background(), core.Request{ScriptPath: pos[0], Targets: splitList(*on), Params: params})
	if err != nil {
		return a.errf("%v", err)
	}
	if *output != "" {
		return a.printManifests(p, *output)
	}
	printPlan(a.stdout, p)
	return 0
}

func (a *app) cmdRun(args []string) int {
	fs := a.flagSet("run")
	cfgPath := configFlag(fs)
	on := fs.String("on", "", "targets")
	dryRun := fs.Bool("dry-run", false, "print the plan and manifests, change nothing")
	server := fs.Bool("server", false, "with --dry-run: also ask each cluster to validate the manifests")
	yes := fs.Bool("yes", false, "confirm protected targets without prompting")
	params := paramFlag{}
	fs.Var(params, "param", "k=v")
	pos, exit := a.parse(fs, args)
	if exit >= 0 {
		return exit
	}
	if code := a.exactly(pos, 1, "a script path"); code >= 0 {
		return code
	}
	switch {
	case *on == "":
		return a.errf("--on is required (target or group names, comma-separated)")
	case *server && !*dryRun:
		return a.errf("--server only applies to --dry-run")
	}
	c, code := a.loadWithHistory(*cfgPath)
	if code >= 0 {
		return code
	}
	ctx := background()
	p, err := c.Plan(ctx, core.Request{ScriptPath: pos[0], Targets: splitList(*on), Params: params})
	if err != nil {
		return a.errf("%v", err)
	}
	if *dryRun {
		printPlan(a.stdout, p)
		fmt.Fprintln(a.stdout)
		if code := a.printManifests(p, "yaml"); code != 0 {
			return code
		}
		if *server {
			if err := c.Validate(ctx, p); err != nil {
				return a.failf("%v", err)
			}
			fmt.Fprintln(a.stderr, "foray: every cluster accepted the manifests (server-side dry run)")
		}
		return 0
	}
	confirmed, err := a.confirm(p, *yes)
	if err != nil {
		return a.errf("%v", err)
	}
	l, err := c.Launch(ctx, p, core.LaunchOptions{Confirmed: confirmed})
	if err != nil {
		return a.errf("%v", err)
	}
	return a.watchLaunch(l, p)
}

// confirm returns the protected targets the user confirmed. The prompt is a
// convenience: core refuses to launch protected targets that are not listed.
func (a *app) confirm(p *plan.Plan, yes bool) ([]string, error) {
	var protected []string
	for _, r := range p.Runs {
		if r.RequiresConfirmation {
			protected = append(protected, r.Target)
		}
	}
	if len(protected) == 0 {
		return nil, nil
	}
	if yes {
		return protected, nil
	}
	if !a.interactive {
		return nil, fmt.Errorf("protected targets (%s) need confirmation: run interactively or pass --yes", strings.Join(protected, ", "))
	}
	printPlan(a.stderr, p)
	fmt.Fprintf(a.stderr, "\nProtected target(s): %s\nType their names, comma-separated, to continue: ", strings.Join(protected, ", "))
	line, _ := bufio.NewReader(a.stdin).ReadString('\n')
	got := splitList(line)
	sort.Strings(got)
	want := append([]string(nil), protected...)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		return nil, fmt.Errorf("confirmation did not match; nothing was launched")
	}
	return protected, nil
}

// watchLaunch renders a launch's events until it ends. Ctrl-C cancels the runs
// (deleting their Jobs); a second Ctrl-C exits immediately.
func (a *app) watchLaunch(l *core.Launch, p *plan.Plan) int {
	sig := make(chan os.Signal, 2)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sig)
	go func() {
		<-sig
		fmt.Fprintln(a.stderr, "\nforay: cancelling runs (Ctrl-C again to exit without waiting)")
		go func() { <-sig; os.Exit(130) }()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := l.Cancel(ctx); err != nil {
			fmt.Fprintf(a.stderr, "foray: cancel: %v\n", err)
		}
	}()

	width := 0
	for _, r := range p.Runs {
		width = max(width, len(r.Target))
	}
	r := newRenderer(a.stdout, a.stderr, width)
	for ev := range l.Events() {
		r.render(ev)
	}
	sum := l.Wait()
	if len(sum.Runs) > 1 {
		r.summary(sum)
	}
	if sum.Succeeded() {
		return 0
	}
	return 1
}

func printPlan(w io.Writer, p *plan.Plan) {
	short := p.Script.SHA256
	if len(short) > 12 {
		short = short[:12]
	}
	fmt.Fprintf(w, "Script  %s (%d bytes, sha256 %s)\nLaunch  %s\n\n", p.Script.Name, p.Script.Size, short, p.LaunchID)
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "TARGET\tCONTEXT\tNAMESPACE\tRUNTIME\tIMAGE\tDEADLINE\tTTL\tPROTECTED")
	for _, r := range p.Runs {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%v\n", r.Target, r.Context, r.Namespace, r.Runtime, r.Image, r.Deadline, r.TTL, r.RequiresConfirmation)
	}
	tw.Flush()
	first := p.Runs[0]
	if len(first.Params) > 0 {
		fmt.Fprintf(w, "\nParams:  %s\n", joinKV(first.Params))
	}
	if len(first.Secrets) > 0 {
		var s []string
		for _, x := range first.Secrets {
			s = append(s, x.Env+" <- "+x.Source)
		}
		fmt.Fprintf(w, "Secrets: %s (values are read at launch and deleted when the run ends)\n", strings.Join(s, ", "))
	}
	if len(first.Permissions) > 0 {
		fmt.Fprintln(w, "Permissions (a per-run ServiceAccount, Role and RoleBinding are created):")
		b, _ := yaml.Marshal(first.Permissions)
		for _, line := range strings.Split(strings.TrimRight(string(b), "\n"), "\n") {
			fmt.Fprintln(w, "  "+line)
		}
	} else {
		fmt.Fprintln(w, "Permissions: none (no API token is mounted)")
	}
}

func joinKV(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, k+"="+m[k])
	}
	return strings.Join(parts, ", ")
}

func (a *app) printManifests(p *plan.Plan, format string) int {
	if format == "json" {
		b, err := json.MarshalIndent(p, "", "  ")
		if err != nil {
			return a.errf("%v", err)
		}
		fmt.Fprintln(a.stdout, string(b))
		return 0
	}
	for i, r := range p.Runs {
		m := r.Manifests
		objs := []any{m.Job, m.ConfigMap}
		if m.Secret != nil {
			objs = append(objs, m.Secret)
		}
		if m.ServiceAccount != nil {
			objs = append(objs, m.ServiceAccount, m.Role, m.RoleBinding)
		}
		fmt.Fprintf(a.stdout, "# run %s on %s\n", r.RunID, r.Target)
		for _, o := range objs {
			b, err := cleanYAML(o)
			if err != nil {
				return a.errf("%v", err)
			}
			fmt.Fprintf(a.stdout, "---\n%s", b)
		}
		if i < len(p.Runs)-1 {
			fmt.Fprintln(a.stdout)
		}
	}
	return 0
}

// cleanYAML marshals a typed Kubernetes object without the "status" and
// "creationTimestamp: null" noise typed objects serialize.
func cleanYAML(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	delete(m, "status")
	dropNullTimestamps(m)
	return yaml.Marshal(m)
}

func dropNullTimestamps(v any) {
	switch x := v.(type) {
	case map[string]any:
		if ts, ok := x["creationTimestamp"]; ok && ts == nil {
			delete(x, "creationTimestamp")
		}
		for _, child := range x {
			dropNullTimestamps(child)
		}
	case []any:
		for _, child := range x {
			dropNullTimestamps(child)
		}
	}
}
