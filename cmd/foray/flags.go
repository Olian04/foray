package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/core"
)

// paramFlag collects repeated --param k=v flags.
type paramFlag map[string]string

func (p paramFlag) String() string { return fmt.Sprint(map[string]string(p)) }

func (p paramFlag) Set(s string) error {
	k, v, ok := strings.Cut(s, "=")
	if !ok || k == "" {
		return fmt.Errorf("want k=v, got %q", s)
	}
	if _, dup := p[k]; dup {
		return fmt.Errorf("parameter %q given twice", k)
	}
	p[k] = v
	return nil
}

// flagSet returns a FlagSet that reports to stderr and does not exit.
func (a *app) flagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet("foray "+name, flag.ContinueOnError)
	fs.SetOutput(a.stderr)
	fs.Usage = func() { fmt.Fprintf(a.stderr, "see `foray help` for the usage of %q\n", name) }
	return fs
}

// parse parses args allowing flags before and after positional arguments. It
// returns the positionals, and an exit code that is non-negative when the
// caller should stop (0 for -h, 2 for a usage error).
func (a *app) parse(fs *flag.FlagSet, args []string) (pos []string, exit int) {
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, 0
			}
			return nil, 2
		}
		if fs.NArg() == 0 {
			return pos, -1
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
}

// exactly checks the number of positional arguments.
func (a *app) exactly(pos []string, n int, what string) int {
	switch {
	case len(pos) < n:
		return a.errf("%s is required", what)
	case len(pos) > n:
		return a.errf("unexpected argument %q", pos[n])
	}
	return -1
}

// configFlag registers --config.
func configFlag(fs *flag.FlagSet) *string {
	return fs.String("config", "", "config file")
}

// load reads the config and builds a core.Client. Image support is attached
// only when asked for, since building it can fail on a bad platform.
func (a *app) load(path string, opts ...core.Option) (*core.Client, int) {
	return a.loadWith(path, false, opts...)
}

// loadWithHistory is load plus the local run history, for the commands that
// record or read it. A history that cannot be opened is reported and skipped:
// it must never stop a run.
func (a *app) loadWithHistory(path string, opts ...core.Option) (*core.Client, int) {
	return a.loadWith(path, true, opts...)
}

func (a *app) loadWith(path string, history bool, opts ...core.Option) (*core.Client, int) {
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
	if a.newProvider != nil {
		opts = append([]core.Option{core.WithProvider(a.newProvider(cfg))}, opts...)
	}
	if history && a.openStore != nil && cfg.History.On() {
		st, closer, err := a.openStore(cfg)
		if err != nil {
			fmt.Fprintf(a.stderr, "foray: warning: local history is unavailable (%v); continuing without it\n", err)
		} else {
			a.closers = append(a.closers, closer)
			opts = append(opts, core.WithStore(st))
		}
	}
	if a.now != nil {
		opts = append([]core.Option{core.WithClock(a.now)}, opts...)
	}
	c, err := core.New(cfg, opts...)
	if err != nil {
		return nil, a.errf("%v", err)
	}
	return c, -1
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

// background is the context for commands that are not interruptible beyond
// the process being killed.
func background() context.Context { return context.Background() }
