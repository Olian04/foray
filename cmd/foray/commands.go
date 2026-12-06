package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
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

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/core"
	"github.com/Olian04/foray/plan"
)

type commonArgs struct {
	script string
	on     string
	params paramFlag
	config string
	output string
	dryRun bool
	yes    bool
}

// parse handles flags before and after the script path.
func (a *app) parse(name string, args []string, withRun bool) (*commonArgs, int) {
	ca := &commonArgs{params: paramFlag{}}
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	fs.StringVar(&ca.on, "on", "", "")
	fs.Var(ca.params, "param", "")
	fs.StringVar(&ca.config, "config", "", "")
	if withRun {
		fs.BoolVar(&ca.dryRun, "dry-run", false, "")
		fs.BoolVar(&ca.yes, "yes", false, "")
	} else {
		fs.StringVar(&ca.output, "o", "", "")
	}
	if err := fs.Parse(args); err != nil {
		return nil, 2
	}
	if fs.NArg() > 0 {
		ca.script = fs.Arg(0)
		if err := fs.Parse(fs.Args()[1:]); err != nil {
			return nil, 2
		}
	}
	switch {
	case ca.script == "":
		return nil, a.errf("a script path is required")
	case fs.NArg() > 0:
		return nil, a.errf("unexpected argument %q", fs.Arg(0))
	case ca.on == "":
		return nil, a.errf("--on is required (target or group names, comma-separated)")
	case ca.output != "" && ca.output != "yaml" && ca.output != "json":
		return nil, a.errf("-o must be yaml or json")
	}
	return ca, 0
}

func (a *app) client(ca *commonArgs) (*core.Client, int) {
	path := ca.config
	if path == "" {
		p, err := config.DefaultPath()
		if err != nil {
			return nil, a.errf("%v", err)
		}
		path = p
	}
	cfg, err := config.Load(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, a.errf("no config at %s (see examples/config.yaml)", path)
		}
		return nil, a.errf("%v", err)
	}
	var opts []core.Option
	if a.provider != nil {
		opts = append(opts, core.WithProvider(a.provider))
	}
	c, err := core.New(cfg, opts...)
	if err != nil {
		return nil, a.errf("%v", err)
	}
	return c, 0
}

func (a *app) buildPlan(ca *commonArgs) (*core.Client, *plan.Plan, int) {
	c, code := a.client(ca)
	if code != 0 {
		return nil, nil, code
	}
	p, err := c.Plan(context.Background(), core.Request{
		ScriptPath: ca.script,
		Targets:    splitList(ca.on),
		Params:     ca.params,
	})
	if err != nil {
		return nil, nil, a.errf("%v", err)
	}
	return c, p, 0
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func (a *app) cmdPlan(args []string) int {
	ca, code := a.parse("plan", args, false)
	if code != 0 {
		return code
	}
	_, p, code := a.buildPlan(ca)
	if code != 0 {
		return code
	}
	if ca.output != "" {
		return a.printManifests(p, ca.output)
	}
	printPlan(a.stdout, p)
	return 0
}

func (a *app) cmdRun(args []string) int {
	ca, code := a.parse("run", args, true)
	if code != 0 {
		return code
	}
	if !ca.dryRun && a.provider == nil {
		return a.errf("this build has no cluster adapter yet; use --dry-run to see what would run")
	}
	c, p, code := a.buildPlan(ca)
	if code != 0 {
		return code
	}
	if ca.dryRun {
		printPlan(a.stdout, p)
		fmt.Fprintln(a.stdout)
		return a.printManifests(p, "yaml")
	}
	confirmed, err := a.confirm(p, ca.yes)
	if err != nil {
		return a.errf("%v", err)
	}
	l, err := c.Launch(context.Background(), p, core.LaunchOptions{Confirmed: confirmed})
	if err != nil {
		return a.errf("%v", err)
	}
	return a.watch(l, p)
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

// watch renders a launch's events until it ends. Ctrl-C cancels the runs
// (deleting their Jobs); a second Ctrl-C exits immediately.
func (a *app) watch(l *core.Launch, p *plan.Plan) int {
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

	r := newRenderer(a.stdout, a.stderr, p)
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
	enc := func(v any) ([]byte, error) {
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
		if format == "json" {
			return json.MarshalIndent(m, "", "  ")
		}
		return yaml.Marshal(m)
	}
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
			b, err := enc(o)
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

// dropNullTimestamps removes the "creationTimestamp: null" that typed
// Kubernetes objects serialize everywhere, which is noise in a dry run.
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
