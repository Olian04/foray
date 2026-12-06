// Package plan turns a script, the client config and a launch request into a
// Plan: the exact set of Kubernetes objects each run would create, plus the
// facts a front-end needs to ask for confirmation. Building a plan reads no
// cluster state and writes nothing. Secret values are never part of a plan.
package plan

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	rbacv1 "k8s.io/api/rbac/v1"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/duration"
	"github.com/Olian04/foray/header"
)

// Version of the plan format.
const Version = 1

// Defaults applied when the header does not set them.
const (
	DefaultDeadline = duration.Duration(10 * time.Minute)
	DefaultTTL      = duration.Duration(time.Hour)
)

// MaxScriptBytes keeps the code ConfigMap safely below the 1 MiB object limit.
const MaxScriptBytes = 900 * 1024

// Request is the input to Build. Source is the script's content; reading the
// file is the caller's job, which keeps Build pure.
type Request struct {
	ScriptName string // file name, e.g. "check_pods.py"
	Source     []byte
	Targets    []string // target or group names
	Params     map[string]string
}

// Options are injection points. Zero values give production behaviour.
type Options struct {
	NewID     func() string
	Deployer  string
	LookupEnv func(string) (string, bool)
	Stat      func(string) error
}

// Plan is a pure, JSON-serializable description of a launch.
type Plan struct {
	Version  int        `json:"version"`
	LaunchID string     `json:"launchId"`
	Deployer string     `json:"deployer,omitempty"`
	Script   ScriptInfo `json:"script"`
	Runs     []RunPlan  `json:"runs"`
}

// ScriptInfo identifies the script a plan was built from.
type ScriptInfo struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
	Size   int    `json:"size"`
}

// RunPlan is one run on one target.
type RunPlan struct {
	RunID                string              `json:"runId"`
	Target               string              `json:"target"`
	Context              string              `json:"context"`
	Namespace            string              `json:"namespace"`
	Runtime              string              `json:"runtime"`
	Image                string              `json:"image"`
	Deadline             duration.Duration   `json:"deadline"`
	TTL                  duration.Duration   `json:"ttl"`
	RequiresConfirmation bool                `json:"requiresConfirmation"`
	Params               map[string]string   `json:"params,omitempty"`
	Secrets              []SecretRef         `json:"secrets,omitempty"`
	Permissions          []rbacv1.PolicyRule `json:"permissions,omitempty"`
	Manifests            Manifests           `json:"manifests"`
}

// SecretRef names a secret by environment variable and local source. The
// value is read only at launch.
type SecretRef struct {
	Env    string `json:"env"`
	Source string `json:"source"`
}

// Problem is one thing wrong with a request, optionally tied to a target.
type Problem struct {
	Target string
	Msg    string
}

// Error collects every problem found, so one run of `foray plan` shows all of
// them rather than one at a time.
type Error struct{ Problems []Problem }

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("cannot plan launch:")
	for _, p := range e.Problems {
		if p.Target != "" {
			fmt.Fprintf(&b, "\n  - [%s] %s", p.Target, p.Msg)
		} else {
			fmt.Fprintf(&b, "\n  - %s", p.Msg)
		}
	}
	return b.String()
}

var (
	envNameRe   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	badKeyChars = regexp.MustCompile(`[^A-Za-z0-9._-]`)
)

// Build validates the request against the config and produces a Plan.
func Build(cfg *config.Config, req Request, opts Options) (*Plan, error) {
	opts = opts.withDefaults()
	var problems []Problem
	fail := func(target, format string, a ...any) {
		problems = append(problems, Problem{Target: target, Msg: fmt.Sprintf(format, a...)})
	}

	if req.ScriptName == "" {
		fail("", "script name is required")
	}
	if len(req.Source) > MaxScriptBytes {
		fail("", "script is %d bytes; the limit is %d", len(req.Source), MaxScriptBytes)
	}
	hdr, _, err := header.Parse(req.Source)
	if err != nil {
		fail("", "%v", err)
	}

	targets, err := cfg.ResolveTargets(req.Targets)
	if err != nil {
		fail("", "%v", err)
	}

	runtimeName := hdr.Runtime
	if runtimeName == "" && req.ScriptName != "" {
		runtimeName, err = cfg.RuntimeForSuffix(filepath.Ext(req.ScriptName))
		if err != nil {
			fail("", "%v", err)
		}
	}
	if runtimeName != "" {
		if _, ok := cfg.Runtimes[runtimeName]; !ok {
			fail("", "unknown runtime %q", runtimeName)
		}
	}

	params := resolveParams(hdr.Params, req.Params, func(m string) { fail("", "%s", m) })
	secrets := resolveSecrets(hdr.Secrets, opts, func(m string) { fail("", "%s", m) })
	for _, r := range hdr.Permissions {
		if len(r.NonResourceURLs) > 0 {
			fail("", "permissions: nonResourceURLs cannot be granted by a namespaced Role")
		}
		if len(r.Verbs) == 0 {
			fail("", "permissions: every rule needs at least one verb")
		}
	}

	deadline, ttl := hdr.Deadline, hdr.TTL
	if deadline == 0 {
		deadline = DefaultDeadline
	}
	if ttl == 0 {
		ttl = DefaultTTL
	}

	sum := sha256.Sum256(req.Source)
	info := ScriptInfo{Name: req.ScriptName, SHA256: hex.EncodeToString(sum[:]), Size: len(req.Source)}
	p := &Plan{Version: Version, LaunchID: opts.NewID(), Deployer: opts.Deployer, Script: info}

	for _, t := range targets {
		if total, limit := deadline.Std()+ttl.Std(), cfg.LifetimeCap(t); total > limit {
			fail(t.Name, "deadline %s + ttl %s = %s exceeds the lifetime cap of %s", deadline, ttl, total, limit)
		}
	}
	if len(problems) > 0 {
		return nil, &Error{Problems: problems}
	}

	rt := cfg.Runtimes[runtimeName]
	for _, t := range targets {
		image, _ := cfg.ImageFor(t, runtimeName)
		rp := RunPlan{
			RunID:                opts.NewID(),
			Target:               t.Name,
			Context:              t.Context,
			Namespace:            t.Namespace,
			Runtime:              runtimeName,
			Image:                image,
			Deadline:             deadline,
			TTL:                  ttl,
			RequiresConfirmation: t.Protected,
			Params:               params,
			Secrets:              secrets,
			Permissions:          hdr.Permissions,
		}
		rp.Manifests = buildManifests(manifestInput{
			launchID: p.LaunchID, deployer: opts.Deployer, script: info, source: req.Source,
			run: rp, runtime: rt, resources: hdr.Resources,
		})
		p.Runs = append(p.Runs, rp)
	}
	return p, nil
}

func (o Options) withDefaults() Options {
	if o.NewID == nil {
		o.NewID = randomID
	}
	if o.LookupEnv == nil {
		o.LookupEnv = os.LookupEnv
	}
	if o.Stat == nil {
		o.Stat = func(p string) error { _, err := os.Stat(p); return err }
	}
	return o
}

func randomID() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		panic(err) // the system CSPRNG failing is not recoverable
	}
	return hex.EncodeToString(b)
}

func resolveParams(declared map[string]header.Param, given map[string]string, fail func(string)) map[string]string {
	out := map[string]string{}
	for name := range given {
		if _, ok := declared[name]; !ok {
			fail(fmt.Sprintf("parameter %q is not declared in the script header", name))
		}
	}
	names := make([]string, 0, len(declared))
	for n := range declared {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if !envNameRe.MatchString(n) {
			fail(fmt.Sprintf("parameter name %q must match %s", n, envNameRe))
			continue
		}
		switch v, ok := given[n]; {
		case ok:
			out[n] = v
		case declared[n].Default != nil:
			out[n] = *declared[n].Default
		default:
			fail(fmt.Sprintf("parameter %q is required; pass --param %s=<value>", n, n))
		}
	}
	return out
}

func resolveSecrets(declared map[string]string, opts Options, fail func(string)) []SecretRef {
	names := make([]string, 0, len(declared))
	for n := range declared {
		names = append(names, n)
	}
	sort.Strings(names)
	var out []SecretRef
	for _, n := range names {
		src := declared[n]
		if !envNameRe.MatchString(n) || strings.HasPrefix(n, "FORAY_") {
			fail(fmt.Sprintf("secret name %q must be a valid environment variable name not starting with FORAY_", n))
			continue
		}
		kind, ref, ok := strings.Cut(src, ":")
		switch {
		case !ok || ref == "":
			fail(fmt.Sprintf("secret %s: source %q must look like env:NAME or file:path", n, src))
		case kind == "env":
			if _, found := opts.LookupEnv(ref); !found {
				fail(fmt.Sprintf("secret %s: environment variable %s is not set locally", n, ref))
			}
		case kind == "file":
			if err := opts.Stat(ref); err != nil {
				fail(fmt.Sprintf("secret %s: file %s is not readable: %v", n, ref, err))
			}
		default:
			fail(fmt.Sprintf("secret %s: unknown source kind %q (use env: or file:)", n, kind))
		}
		out = append(out, SecretRef{Env: n, Source: src})
	}
	return out
}

// ObjectName is the name shared by every object of a run.
func ObjectName(runID string) string { return "foray-" + runID }
