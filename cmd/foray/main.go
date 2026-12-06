// Command foray runs short-lived scripts on Kubernetes clusters.
package main

import (
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/Olian04/foray/kube"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `foray: run short-lived scripts on Kubernetes, leave nothing behind

Usage:
  foray plan <script> --on <targets> [--param k=v]... [-o yaml|json]
  foray run  <script> --on <targets> [--param k=v]... [--dry-run] [--yes]
  foray version

Flags (plan, run):
  --on        comma-separated target and group names (required)
  --param     script parameter k=v, repeatable
  --config    config file (default: $XDG_CONFIG_HOME/foray/config.yaml)
  -o          plan only: print manifests as yaml or json instead of a summary

Flags (run):
  --dry-run   print the plan and manifests, change nothing
  --yes       confirm protected targets without prompting (required when
              stdin is not a terminal)

Exit codes: 0 all runs succeeded, 1 a run did not succeed, 2 usage or plan error.
`

type app struct {
	stdin       io.Reader
	stdout      io.Writer
	stderr      io.Writer
	interactive bool
	// provider reaches clusters. Nil means this build has no cluster adapter.
	provider kube.Provider
}

func main() {
	a := &app{stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr}
	if fi, err := os.Stdin.Stat(); err == nil {
		a.interactive = fi.Mode()&os.ModeCharDevice != 0
	}
	os.Exit(a.run(os.Args[1:]))
}

func (a *app) run(args []string) int {
	if len(args) == 0 {
		fmt.Fprint(a.stderr, usage)
		return 2
	}
	switch args[0] {
	case "plan":
		return a.cmdPlan(args[1:])
	case "run":
		return a.cmdRun(args[1:])
	case "version", "--version":
		fmt.Fprintln(a.stdout, "foray", version)
		return 0
	case "help", "-h", "--help":
		fmt.Fprint(a.stdout, usage)
		return 0
	default:
		fmt.Fprintf(a.stderr, "foray: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
}

func (a *app) errf(format string, args ...any) int {
	fmt.Fprintf(a.stderr, "foray: "+format+"\n", args...)
	return 2
}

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
