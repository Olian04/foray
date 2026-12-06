package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/kube"
)

// RunRef identifies an existing run: its target and run ID.
type RunRef struct {
	Target string
	RunID  string
}

// Run is a run found on a cluster.
type Run struct {
	Target string
	kube.RunInfo
}

// TargetError is a failure scoped to one target. Operations that span several
// targets report these instead of failing as a whole.
type TargetError struct {
	Target string
	Err    error
}

func (e TargetError) Error() string { return fmt.Sprintf("[%s] %v", e.Target, e.Err) }
func (e TargetError) Unwrap() error { return e.Err }

// openTarget returns the cluster for one target.
func (c *Client) openTarget(ctx context.Context, t config.Target) (kube.Cluster, error) {
	if c.provider == nil {
		return nil, ErrNoProvider
	}
	return c.provider.Cluster(ctx, t)
}

// singleTarget resolves a name that must be one target, not a group.
func (c *Client) singleTarget(name string) (config.Target, error) {
	t, ok := c.cfg.Targets[name]
	if !ok {
		return config.Target{}, fmt.Errorf("unknown target %q", name)
	}
	return t, nil
}

// targetsOrAll resolves names, or every configured target (sorted) if none.
func (c *Client) targetsOrAll(names []string) ([]config.Target, error) {
	if len(names) > 0 {
		return c.cfg.ResolveTargets(names)
	}
	all := make([]config.Target, 0, len(c.cfg.Targets))
	for _, t := range c.cfg.Targets {
		all = append(all, t)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Name < all[j].Name })
	if len(all) == 0 {
		return nil, errors.New("no targets configured")
	}
	return all, nil
}

// Filter narrows List. The zero value lists every run on every target.
type Filter struct {
	Targets  []string // target or group names; empty means all targets
	LaunchID string
	RunID    string
	Mine     bool // only runs deployed by the current user
}

// ListResult is what List found. Errors holds one entry per target that could
// not be queried; the other targets' runs are still returned.
type ListResult struct {
	Runs   []Run
	Errors []TargetError
}

// List finds foray runs across targets in parallel, oldest first. It returns
// an error only for invalid input or a missing provider.
func (c *Client) List(ctx context.Context, f Filter) (ListResult, error) {
	if c.provider == nil {
		return ListResult{}, ErrNoProvider
	}
	targets, err := c.targetsOrAll(f.Targets)
	if err != nil {
		return ListResult{}, err
	}
	type result struct {
		runs []Run
		err  *TargetError
	}
	results := parallel(targets, 0, func(t config.Target) result {
		cl, err := c.openTarget(ctx, t)
		if err != nil {
			return result{err: &TargetError{t.Name, err}}
		}
		infos, err := cl.List(ctx, kube.Selector{LaunchID: f.LaunchID, RunID: f.RunID})
		if err != nil {
			return result{err: &TargetError{t.Name, err}}
		}
		var runs []Run
		for _, in := range infos {
			if f.Mine && in.Deployer != c.planOpts.Deployer {
				continue
			}
			runs = append(runs, Run{Target: t.Name, RunInfo: in})
		}
		return result{runs: runs}
	})
	var out ListResult
	for _, r := range results {
		out.Runs = append(out.Runs, r.runs...)
		if r.err != nil {
			out.Errors = append(out.Errors, *r.err)
		}
	}
	sort.SliceStable(out.Runs, func(i, j int) bool {
		a, b := out.Runs[i], out.Runs[j]
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.Target+a.Name < b.Target+b.Name
	})
	return out, nil
}

// find locates one run and returns its cluster.
func (c *Client) find(ctx context.Context, ref RunRef) (kube.Cluster, kube.RunInfo, error) {
	t, err := c.singleTarget(ref.Target)
	if err != nil {
		return nil, kube.RunInfo{}, err
	}
	cl, err := c.openTarget(ctx, t)
	if err != nil {
		return nil, kube.RunInfo{}, err
	}
	infos, err := cl.List(ctx, kube.Selector{RunID: ref.RunID})
	if err != nil {
		return nil, kube.RunInfo{}, fmt.Errorf("looking up run %q on %q: %w", ref.RunID, ref.Target, err)
	}
	if len(infos) == 0 {
		return nil, kube.RunInfo{}, fmt.Errorf("run %q on target %q: %w", ref.RunID, ref.Target, ErrRunNotFound)
	}
	return cl, infos[0], nil
}

// Watch reattaches to an existing run and streams its events: progress, logs
// and, if the run finishes, a terminal run.finished. The stream is rebuilt from
// cluster state, so it works from any machine, including for a run that has
// already finished and not yet been cleaned up by its TTL. The channel closes
// when the stream ends; cancelling ctx stops watching and never touches the
// run.
func (c *Client) Watch(ctx context.Context, ref RunRef) (<-chan Event, error) {
	cl, info, err := c.find(ctx, ref)
	if err != nil {
		return nil, err
	}
	octx, stopObserving := context.WithCancel(ctx)
	obs, err := cl.Observe(octx, info.Name)
	if err != nil {
		stopObserving()
		return nil, fmt.Errorf("watching run %q: %w", ref.RunID, err)
	}
	out := make(chan Event, 16)
	go func() {
		defer close(out)
		defer stopObserving() // release the observer however the stream ends
		var seq uint64
		emit := func(ev Event) bool {
			seq++
			ev.Time = time.Now()
			ev.LaunchID, ev.RunID, ev.Target, ev.Seq = info.LaunchID, info.RunID, ref.Target, seq
			select {
			case out <- ev:
				return true
			case <-ctx.Done():
				return false
			}
		}
		for o := range obs {
			if o.Kind == kube.ObsDone {
				emit(Event{Kind: RunFinished, Finished: &Finished{Phase: o.Phase, ExitCode: o.ExitCode, Result: o.Result, Reason: o.Reason}})
				return
			}
			if ev, ok := observationEvent(o); ok && !emit(ev) {
				return
			}
		}
		if ctx.Err() == nil {
			emit(Event{Kind: RunFinished, Finished: &Finished{Phase: PhaseError, Reason: "the run was deleted or the cluster became unreachable"}})
		}
	}()
	return out, nil
}

// LogOptions control Logs.
type LogOptions struct {
	Follow bool
	// Since limits output to this long ago; zero means everything retained.
	Since time.Duration
}

// Logs streams a run's logs. The caller closes the reader.
func (c *Client) Logs(ctx context.Context, ref RunRef, o LogOptions) (io.ReadCloser, error) {
	cl, info, err := c.find(ctx, ref)
	if err != nil {
		return nil, err
	}
	return cl.Logs(ctx, info.Name, kube.LogOptions{Follow: o.Follow, Since: o.Since})
}

// Cancel ends a run by deleting its Job; everything it owns goes with it. It
// works on running, finished and never-started runs alike.
func (c *Client) Cancel(ctx context.Context, ref RunRef) error {
	cl, info, err := c.find(ctx, ref)
	if err != nil {
		return err
	}
	if err := cl.Delete(ctx, kube.KindJob, info.Name); err != nil && !errors.Is(err, kube.ErrNotFound) {
		return fmt.Errorf("cancelling run %q: %w", ref.RunID, err)
	}
	return nil
}

// MinGCGrace is the shortest grace period GC accepts. A launch creates its
// objects in seconds; the floor keeps GC from deleting one that is still
// being assembled.
const MinGCGrace = time.Minute

// DefaultGCGrace is used when GCOptions.Grace is zero.
const DefaultGCGrace = 5 * time.Minute

// GCOptions control GC.
type GCOptions struct {
	Targets []string      // empty means all targets
	Grace   time.Duration // zero means DefaultGCGrace; below MinGCGrace is an error
	DryRun  bool
}

// GCResult lists the stale runs GC removed (or would remove, for a dry run).
type GCResult struct {
	Removed []Run
	Errors  []TargetError
}

// GC deletes foray Jobs that were created but never started and are older than
// the grace period. Such a Job is suspended, so neither its deadline nor its
// TTL ever begins: nothing else will ever clean it up. It typically means a
// client died mid-launch. GC removes them whoever created them.
func (c *Client) GC(ctx context.Context, o GCOptions) (GCResult, error) {
	if c.provider == nil {
		return GCResult{}, ErrNoProvider
	}
	if o.Grace == 0 {
		o.Grace = DefaultGCGrace
	}
	if o.Grace < MinGCGrace {
		return GCResult{}, fmt.Errorf("grace period %s is below the minimum of %s", o.Grace, MinGCGrace)
	}
	targets, err := c.targetsOrAll(o.Targets)
	if err != nil {
		return GCResult{}, err
	}
	cutoff := c.now().Add(-o.Grace)
	type result struct {
		removed []Run
		errs    []TargetError
	}
	results := parallel(targets, 0, func(t config.Target) result {
		var r result
		cl, err := c.openTarget(ctx, t)
		if err != nil {
			r.errs = append(r.errs, TargetError{t.Name, err})
			return r
		}
		infos, err := cl.List(ctx, kube.Selector{})
		if err != nil {
			r.errs = append(r.errs, TargetError{t.Name, err})
			return r
		}
		for _, in := range infos {
			if in.State != kube.StateSuspended || !in.CreatedAt.Before(cutoff) {
				continue
			}
			if !o.DryRun {
				if err := cl.Delete(ctx, kube.KindJob, in.Name); err != nil && !errors.Is(err, kube.ErrNotFound) {
					r.errs = append(r.errs, TargetError{t.Name, fmt.Errorf("deleting %s: %w", in.Name, err)})
					continue
				}
			}
			r.removed = append(r.removed, Run{Target: t.Name, RunInfo: in})
		}
		return r
	})
	var out GCResult
	for _, r := range results {
		out.Removed = append(out.Removed, r.removed...)
		out.Errors = append(out.Errors, r.errs...)
	}
	return out, nil
}
