// Command foray runs short-lived scripts on Kubernetes clusters.
package main

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/core"
	"github.com/Olian04/foray/images"
	"github.com/Olian04/foray/kube"
	"github.com/Olian04/foray/kube/k8s"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `foray: run short-lived scripts on Kubernetes, leave nothing behind

Launch a script:
  foray plan <script> --on <targets> [--param k=v]... [-o yaml|json]
  foray run  <script> --on <targets> [--param k=v]... [--dry-run [--server]] [--yes]

Manage runs:
  foray ls    [--on <targets>] [--launch <id>] [--mine]
  foray logs  <run-id> --on <target> [-f] [--since <duration>]
  foray watch <run-id> --on <target>
  foray rm    <run-id> --on <target>        stop and delete a run
  foray gc    [--on <targets>] [--grace <duration>] [--dry-run]

Local history (runs this machine launched, kept after the cluster forgets them):
  foray history [--on <target>] [--script <name>] [--launch <id>] [--phase <p>] [-n <count>]
  foray show    <run-id> [--logs | --script]

Prepare and check targets:
  foray init   <target> [--create-namespace]
  foray doctor [--on <targets>]
  foray images sync [--on <targets>] [--platform <os/arch>]

  foray version

Common flag:
  --config   config file (default: $XDG_CONFIG_HOME/foray/config.yaml)

Targets are names or groups from the config, comma-separated. Commands that
take no --on use every configured target.

Exit codes: 0 success, 1 a run or check did not succeed, 2 usage or plan error,
130 interrupted while watching.
`

// app holds the front-end's dependencies so tests can replace them.
type app struct {
	stdin       io.Reader
	stdout      io.Writer
	stderr      io.Writer
	interactive bool
	now         func() time.Time

	// newProvider builds the cluster provider for a loaded config.
	newProvider func(*config.Config) kube.Provider
	// newSyncer builds an image syncer, optionally for one platform.
	newSyncer func(platform string) (core.ImageSyncer, error)
	// checker verifies images for doctor.
	checker core.ImageChecker
	// openStore opens the local history; nil disables it.
	openStore func(*config.Config) (core.Store, io.Closer, error)
	// closers are released when the command ends.
	closers []io.Closer
}

func main() {
	a := &app{
		stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr, now: time.Now,
		newProvider: func(cfg *config.Config) kube.Provider { return k8s.NewProvider(cfg.Kubeconfig) },
		openStore:   openHistory,
		newSyncer: func(platform string) (core.ImageSyncer, error) {
			var opts []images.Option
			if platform != "" {
				opts = append(opts, images.WithPlatform(platform))
			}
			return images.New(opts...)
		},
	}
	if reg, err := images.New(); err == nil {
		a.checker = reg
	}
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
	defer a.close()
	rest := args[1:]
	switch args[0] {
	case "plan":
		return a.cmdPlan(rest)
	case "run":
		return a.cmdRun(rest)
	case "ls":
		return a.cmdLs(rest)
	case "logs":
		return a.cmdLogs(rest)
	case "watch":
		return a.cmdWatch(rest)
	case "rm":
		return a.cmdRm(rest)
	case "gc":
		return a.cmdGC(rest)
	case "history":
		return a.cmdHistory(rest)
	case "show":
		return a.cmdShow(rest)
	case "init":
		return a.cmdInit(rest)
	case "doctor":
		return a.cmdDoctor(rest)
	case "images":
		return a.cmdImages(rest)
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

// close releases what commands opened, reporting but not failing on errors:
// the command's outcome is already decided.
func (a *app) close() {
	for _, c := range a.closers {
		if err := c.Close(); err != nil {
			fmt.Fprintf(a.stderr, "foray: warning: closing local history: %v\n", err)
		}
	}
	a.closers = nil
}

func (a *app) errf(format string, args ...any) int {
	fmt.Fprintf(a.stderr, "foray: "+format+"\n", args...)
	return 2
}

// failf reports an operational failure (not a usage error).
func (a *app) failf(format string, args ...any) int {
	fmt.Fprintf(a.stderr, "foray: "+format+"\n", args...)
	return 1
}
