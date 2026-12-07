// Package config defines the client configuration: runtimes, targets and
// groups. The config holds no secrets.
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/Olian04/foray/duration"
)

// CurrentVersion is the only config version this client understands.
const CurrentVersion = 1

// Ceiling is the hard upper bound on a run's total lifetime (deadline + ttl).
// Config may lower it but never raise it.
const Ceiling = 7 * duration.Day

// ScriptPlaceholder is replaced in a runtime's command by the script's path
// inside the container.
const ScriptPlaceholder = "{script}"

// Config is the client configuration. See docs/DESIGN.md for the schema.
type Config struct {
	Version int `json:"version"`
	// Kubeconfig optionally overrides the standard kubeconfig loading rules.
	Kubeconfig string `json:"kubeconfig,omitempty"`
	// MaxLifetime lowers the lifetime ceiling for every target.
	MaxLifetime duration.Duration  `json:"max_lifetime,omitempty"`
	Runtimes    map[string]Runtime `json:"runtimes"`
	Targets     map[string]Target  `json:"targets"`
	// Groups are shorthand for several targets: --on prod.
	Groups map[string][]string `json:"groups,omitempty"`
	// History configures the local record of past runs.
	History History `json:"history,omitempty"`
}

// History configures the local run history: what foray keeps on this machine
// about runs it launched, after their Jobs have expired from the cluster.
type History struct {
	// Enabled defaults to true.
	Enabled *bool `json:"enabled,omitempty"`
	// Path of the database; default $XDG_STATE_HOME/foray/history.db.
	Path string `json:"path,omitempty"`
	// Retention is how long runs are kept; default 30d, 0 keeps them forever.
	Retention *duration.Duration `json:"retention,omitempty"`
	// MaxLogBytes caps the stored log of one run; default 10 MiB.
	MaxLogBytes int64 `json:"max_log_bytes,omitempty"`
}

// Defaults for History.
const (
	DefaultRetention   = 30 * duration.Day
	DefaultMaxLogBytes = 10 << 20
)

// On reports whether history is enabled.
func (h History) On() bool { return h.Enabled == nil || *h.Enabled }

// KeepFor returns the retention period; zero means forever.
func (h History) KeepFor() time.Duration {
	if h.Retention == nil {
		return DefaultRetention
	}
	return h.Retention.Std()
}

// LogCap returns the per-run log byte cap.
func (h History) LogCap() int64 {
	if h.MaxLogBytes <= 0 {
		return DefaultMaxLogBytes
	}
	return h.MaxLogBytes
}

// DBPath returns the database path, defaulting under the XDG state directory.
func (h History) DBPath() (string, error) {
	if h.Path != "" {
		return h.Path, nil
	}
	return DefaultHistoryPath()
}

// DefaultHistoryPath returns $XDG_STATE_HOME/foray/history.db, falling back to
// ~/.local/state/foray/history.db.
func DefaultHistoryPath() (string, error) {
	if x := os.Getenv("XDG_STATE_HOME"); x != "" {
		return filepath.Join(x, "foray", "history.db"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".local", "state", "foray", "history.db"), nil
}

// Runtime describes how to execute a script. Images are runner configuration,
// not part of a script.
type Runtime struct {
	Suffixes []string `json:"suffixes,omitempty"`
	Image    string   `json:"image"`
	Command  []string `json:"command"`
}

// Target is a kubeconfig context plus a namespace and policy.
type Target struct {
	// Name is the key in Config.Targets; set by Parse.
	Name      string `json:"-"`
	Context   string `json:"context"`
	Namespace string `json:"namespace"`
	// Protected targets require explicit confirmation before launch.
	Protected   bool              `json:"protected,omitempty"`
	MaxLifetime duration.Duration `json:"max_lifetime,omitempty"`
	// Registry, if set, mirrors runtime images; see ImageFor.
	Registry string `json:"registry,omitempty"`
	// Images overrides the image per runtime for this target.
	Images map[string]string `json:"images,omitempty"`
}

// DefaultPath returns $XDG_CONFIG_HOME/foray/config.yaml, falling back to
// ~/.config/foray/config.yaml.
func DefaultPath() (string, error) {
	if x := os.Getenv("XDG_CONFIG_HOME"); x != "" {
		return filepath.Join(x, "foray", "config.yaml"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".config", "foray", "config.yaml"), nil
}

// Load reads and validates the config file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Parse decodes and validates config YAML. Unknown fields are an error.
func Parse(data []byte) (*Config, error) {
	var c Config
	if err := yaml.UnmarshalStrict(data, &c); err != nil {
		return nil, err
	}
	for name, t := range c.Targets {
		t.Name = name
		c.Targets[name] = t
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// Validate checks the config for internal consistency. It does not look at
// kubeconfig; that is the cluster adapter's job (and `foray doctor`).
func (c *Config) Validate() error {
	var problems []string
	add := func(format string, a ...any) { problems = append(problems, fmt.Sprintf(format, a...)) }

	if c.Version != CurrentVersion {
		add("version must be %d, got %d", CurrentVersion, c.Version)
	}
	if c.MaxLifetime.Std() > Ceiling {
		add("max_lifetime %s exceeds the built-in ceiling of 7d", c.MaxLifetime)
	}
	if c.History.MaxLogBytes < 0 {
		add("history.max_log_bytes must not be negative")
	}
	for name, r := range c.Runtimes {
		if r.Image == "" {
			add("runtime %q: image is required", name)
		}
		if len(r.Command) == 0 {
			add("runtime %q: command is required", name)
		} else if !containsPlaceholder(r.Command) {
			add("runtime %q: command must contain %s", name, ScriptPlaceholder)
		}
		for _, s := range r.Suffixes {
			if !strings.HasPrefix(s, ".") {
				add("runtime %q: suffix %q must start with a dot", name, s)
			}
		}
	}
	for name, t := range c.Targets {
		if t.Context == "" {
			add("target %q: context is required", name)
		}
		if t.Namespace == "" {
			add("target %q: namespace is required", name)
		}
		if t.MaxLifetime.Std() > Ceiling {
			add("target %q: max_lifetime %s exceeds the built-in ceiling of 7d", name, t.MaxLifetime)
		}
		for rt := range t.Images {
			if _, ok := c.Runtimes[rt]; !ok {
				add("target %q: images refers to unknown runtime %q", name, rt)
			}
		}
	}
	for g, members := range c.Groups {
		if _, clash := c.Targets[g]; clash {
			add("group %q has the same name as a target", g)
		}
		if len(members) == 0 {
			add("group %q is empty", g)
		}
		for _, m := range members {
			if _, ok := c.Targets[m]; !ok {
				add("group %q: unknown target %q", g, m)
			}
		}
	}
	if len(problems) == 0 {
		return nil
	}
	sort.Strings(problems)
	return fmt.Errorf("invalid config:\n  - %s", strings.Join(problems, "\n  - "))
}

func containsPlaceholder(cmd []string) bool {
	for _, a := range cmd {
		if strings.Contains(a, ScriptPlaceholder) {
			return true
		}
	}
	return false
}

// ResolveTargets expands target and group names (in order, duplicates
// collapsed) into targets.
func (c *Config) ResolveTargets(names []string) ([]Target, error) {
	var out []Target
	seen := map[string]bool{}
	add := func(t Target) {
		if !seen[t.Name] {
			seen[t.Name] = true
			out = append(out, t)
		}
	}
	for _, n := range names {
		if t, ok := c.Targets[n]; ok {
			add(t)
			continue
		}
		if members, ok := c.Groups[n]; ok {
			for _, m := range members {
				add(c.Targets[m])
			}
			continue
		}
		return nil, fmt.Errorf("unknown target or group %q", n)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no targets given")
	}
	return out, nil
}

// RuntimeForSuffix returns the runtime that claims the file suffix. It is an
// error if no runtime claims it or if several do; the script must then name
// its runtime in the header.
func (c *Config) RuntimeForSuffix(suffix string) (string, error) {
	var matches []string
	for name, r := range c.Runtimes {
		for _, s := range r.Suffixes {
			if s == suffix {
				matches = append(matches, name)
			}
		}
	}
	sort.Strings(matches)
	switch len(matches) {
	case 0:
		if suffix == "" {
			return "", fmt.Errorf("script has no file suffix; set runtime in its header")
		}
		return "", fmt.Errorf("no runtime claims suffix %q; set runtime in the script header", suffix)
	case 1:
		return matches[0], nil
	default:
		return "", fmt.Errorf("suffix %q is claimed by several runtimes (%s); set runtime in the script header", suffix, strings.Join(matches, ", "))
	}
}

// ImageFor resolves the image for a runtime on a target:
//  1. the target's explicit override, else
//  2. the runtime image rewritten onto the target's registry mirror, else
//  3. the runtime image unchanged.
func (c *Config) ImageFor(t Target, runtime string) (string, error) {
	r, ok := c.Runtimes[runtime]
	if !ok {
		return "", fmt.Errorf("unknown runtime %q", runtime)
	}
	if img, ok := t.Images[runtime]; ok {
		return img, nil
	}
	if t.Registry != "" {
		return MirrorImage(t.Registry, r.Image), nil
	}
	return r.Image, nil
}

// MirrorImage rewrites ref onto registry, keeping the repository path, tag and
// digest: docker.io/library/python:3.12 -> <registry>/library/python:3.12.
// A reference without a registry host (python:3.12) is treated as Docker Hub
// and gets the implicit "library/" namespace.
func MirrorImage(registry, ref string) string {
	registry = strings.TrimRight(registry, "/")
	first, rest, hasSlash := strings.Cut(ref, "/")
	if hasSlash && (strings.ContainsAny(first, ".:") || first == "localhost") {
		return registry + "/" + rest
	}
	if !hasSlash {
		return registry + "/library/" + ref
	}
	return registry + "/" + ref
}

// LifetimeCap is the largest deadline+ttl allowed on t.
func (c *Config) LifetimeCap(t Target) time.Duration {
	limit := Ceiling
	for _, d := range []duration.Duration{c.MaxLifetime, t.MaxLifetime} {
		if d > 0 && d.Std() < limit {
			limit = d.Std()
		}
	}
	return limit
}
