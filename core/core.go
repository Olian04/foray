// Package core is the foray library. Front-ends (CLI, TUI, GUI) use only this
// package: they call Plan, show the Plan, confirm, call Launch, and render the
// stream of Events. Core does no terminal I/O: no prompts, no printing, no
// os.Exit.
package core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/user"
	"sort"
	"strings"
	"time"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/kube"
	"github.com/Olian04/foray/plan"
)

// Sentinel errors, matched with errors.Is.
var (
	// ErrNoProvider is returned by operations that need a cluster when the
	// Client was built without WithProvider.
	ErrNoProvider = errors.New("core: no cluster provider configured")
	// ErrRunNotFound means no foray run with that ID exists on the target.
	ErrRunNotFound = errors.New("run not found")
)

// ImageSyncer copies a container image between registries.
type ImageSyncer interface {
	// Sync makes dst identical to src. It reports copied=false when dst
	// already held the same content and nothing was transferred.
	Sync(ctx context.Context, src, dst string) (copied bool, err error)
}

// ImageChecker tests whether an image reference resolves in its registry, as
// seen from this machine (not necessarily from the cluster's nodes).
type ImageChecker interface {
	Exists(ctx context.Context, ref string) (bool, error)
}

// Client is the entry point. It is safe for concurrent use.
type Client struct {
	cfg      *config.Config
	provider kube.Provider
	planOpts plan.Options
	readFile func(string) ([]byte, error)
	now      func() time.Time
	syncer   ImageSyncer
	checker  ImageChecker
	store    Store
}

// Option configures a Client.
type Option func(*Client)

// WithProvider sets how clusters are reached. Plan works without one; Launch
// does not.
func WithProvider(p kube.Provider) Option { return func(c *Client) { c.provider = p } }

// WithPlanOptions overrides plan defaults (IDs, deployer, secret lookup).
func WithPlanOptions(o plan.Options) Option { return func(c *Client) { c.planOpts = o } }

// WithClock overrides the clock used for age calculations (gc).
func WithClock(now func() time.Time) Option { return func(c *Client) { c.now = now } }

// WithImageSyncer enables SyncImages.
func WithImageSyncer(s ImageSyncer) Option { return func(c *Client) { c.syncer = s } }

// WithImageChecker enables the image checks in Doctor.
func WithImageChecker(ic ImageChecker) Option { return func(c *Client) { c.checker = ic } }

// WithReadFile overrides how script and secret files are read.
func WithReadFile(f func(string) ([]byte, error)) Option { return func(c *Client) { c.readFile = f } }

// New returns a Client for cfg.
func New(cfg *config.Config, opts ...Option) (*Client, error) {
	if cfg == nil {
		return nil, errors.New("core: config is required")
	}
	c := &Client{cfg: cfg, readFile: os.ReadFile, now: time.Now}
	for _, o := range opts {
		o(c)
	}
	if c.planOpts.Deployer == "" {
		if u, err := user.Current(); err == nil {
			c.planOpts.Deployer = u.Username
		}
	}
	if c.planOpts.LookupEnv == nil {
		c.planOpts.LookupEnv = os.LookupEnv
	}
	return c, nil
}

// Request is what a front-end asks for.
type Request struct {
	ScriptPath string
	Targets    []string // target or group names
	Params     map[string]string
}

// Plan reads the script and builds a Plan. It reads local files and config
// only and writes nothing to any cluster.
func (c *Client) Plan(_ context.Context, req Request) (*plan.Plan, error) {
	src, err := c.readFile(req.ScriptPath)
	if err != nil {
		return nil, fmt.Errorf("reading script: %w", err)
	}
	return plan.Build(c.cfg, plan.Request{
		ScriptName: baseName(req.ScriptPath),
		Source:     src,
		Targets:    req.Targets,
		Params:     req.Params,
	}, c.planOpts)
}

func baseName(p string) string {
	if i := strings.LastIndexAny(p, `/\`); i >= 0 {
		return p[i+1:]
	}
	return p
}

// NotConfirmedError is returned by Launch when the plan includes protected
// targets that the caller did not confirm. The check lives here, not in the
// front-end, so no front-end can forget it.
type NotConfirmedError struct{ Targets []string }

func (e *NotConfirmedError) Error() string {
	return "launch needs confirmation for protected targets: " + strings.Join(e.Targets, ", ")
}

func unconfirmed(p *plan.Plan, confirmed []string) []string {
	ok := map[string]bool{}
	for _, t := range confirmed {
		ok[t] = true
	}
	var missing []string
	for _, r := range p.Runs {
		if r.RequiresConfirmation && !ok[r.Target] {
			missing = append(missing, r.Target)
		}
	}
	sort.Strings(missing)
	return missing
}
