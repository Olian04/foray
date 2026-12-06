package core

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/kube"
	"github.com/Olian04/foray/plan"
)

// InitOptions control Init.
type InitOptions struct {
	// CreateNamespace creates the target's namespace if it is missing.
	CreateNamespace bool
}

// InitReport is the outcome of Init: what was found and what is still wrong.
type InitReport struct {
	Target           string
	ServerVersion    string
	NamespaceCreated bool
	Checks           []kube.Check
	// Problems are the reasons the target is not ready. Empty means ready.
	Problems []string
	// Warnings are optional capabilities that are missing.
	Warnings []string
}

// OK reports whether the target is ready for foray.
func (r InitReport) OK() bool { return len(r.Problems) == 0 }

// Init checks that a target is ready for foray: reachable, namespace present
// (creating it on request) and the needed permissions granted. It returns an
// error only when the cluster cannot be queried at all; a target that is
// reachable but not ready is reported through InitReport.Problems.
func (c *Client) Init(ctx context.Context, target string, o InitOptions) (InitReport, error) {
	t, err := c.singleTarget(target)
	if err != nil {
		return InitReport{}, err
	}
	cl, err := c.openTarget(ctx, t)
	if err != nil {
		return InitReport{}, err
	}
	rep := InitReport{Target: t.Name}
	p, err := cl.Probe(ctx)
	if err != nil {
		return rep, err
	}
	if !p.NamespaceExists && o.CreateNamespace {
		created, err := cl.EnsureNamespace(ctx)
		if err != nil {
			return rep, err
		}
		rep.NamespaceCreated = created
		if p, err = cl.Probe(ctx); err != nil {
			return rep, err
		}
	}
	rep.ServerVersion = p.ServerVersion
	rep.Checks = p.Checks
	rep.Problems, rep.Warnings = assess(t, p)
	return rep, nil
}

// assess turns a probe into problems (required things missing) and warnings
// (optional things missing).
func assess(t config.Target, p kube.Probe) (problems, warnings []string) {
	if !p.NamespaceExists {
		problems = append(problems, fmt.Sprintf("namespace %q does not exist (run `foray init %s --create-namespace` if you may create it)", t.Namespace, t.Name))
	}
	for _, ck := range p.Checks {
		if ck.Allowed {
			continue
		}
		msg := fmt.Sprintf("cannot %s %s in %q", ck.Verb, ck.Resource, t.Namespace)
		if ck.Reason != "" {
			msg += " (" + ck.Reason + ")"
		}
		if ck.Optional {
			warnings = append(warnings, msg+": scripts that declare permissions will not work here")
		} else {
			problems = append(problems, msg)
		}
	}
	return problems, warnings
}

// ImageStatus is whether one runtime's image resolves for a target.
type ImageStatus struct {
	Runtime string
	Image   string
	// Checked is false when no ImageChecker is configured.
	Checked bool
	Present bool
	Err     error
}

// DoctorReport describes one target's readiness.
type DoctorReport struct {
	Target      string
	Context     string
	Namespace   string
	Protected   bool
	LifetimeCap time.Duration
	// Reachable is false when the cluster could not be queried; see Err.
	Reachable     bool
	Err           error
	ServerVersion string
	Images        []ImageStatus
	Problems      []string
	Warnings      []string
}

// OK reports whether the target is ready.
func (r DoctorReport) OK() bool { return len(r.Problems) == 0 }

// Doctor inspects targets in parallel (all of them if none are named) and
// reports cluster access, lifetime caps and, if an ImageChecker is configured,
// whether each runtime's image resolves in its registry from this machine. It
// returns an error only for invalid input.
func (c *Client) Doctor(ctx context.Context, names []string) ([]DoctorReport, error) {
	if c.provider == nil {
		return nil, ErrNoProvider
	}
	targets, err := c.targetsOrAll(names)
	if err != nil {
		return nil, err
	}
	return parallel(targets, 0, func(t config.Target) DoctorReport {
		return c.doctorOne(ctx, t)
	}), nil
}

func (c *Client) doctorOne(ctx context.Context, t config.Target) DoctorReport {
	rep := DoctorReport{
		Target: t.Name, Context: t.Context, Namespace: t.Namespace,
		Protected: t.Protected, LifetimeCap: c.cfg.LifetimeCap(t),
	}
	if cl, err := c.openTarget(ctx, t); err != nil {
		rep.Err = err
		rep.Problems = append(rep.Problems, fmt.Sprintf("cannot open target: %v", err))
	} else if p, err := cl.Probe(ctx); err != nil {
		rep.Err = err
		rep.Problems = append(rep.Problems, fmt.Sprintf("cannot reach the cluster: %v", err))
	} else {
		rep.Reachable = true
		rep.ServerVersion = p.ServerVersion
		rep.Problems, rep.Warnings = assess(t, p)
	}

	names := make([]string, 0, len(c.cfg.Runtimes))
	for n := range c.cfg.Runtimes {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		img, _ := c.cfg.ImageFor(t, n)
		st := ImageStatus{Runtime: n, Image: img}
		if c.checker != nil {
			st.Checked = true
			st.Present, st.Err = c.checker.Exists(ctx, img)
			switch {
			case st.Err != nil:
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("could not check image %s: %v", img, st.Err))
			case !st.Present:
				rep.Problems = append(rep.Problems, fmt.Sprintf("image %s (runtime %s) was not found in its registry; `foray images sync` may fix it", img, n))
			}
		}
		rep.Images = append(rep.Images, st)
	}
	return rep
}

// ValidationError lists the problems a server-side dry run found.
type ValidationError struct {
	Problems []TargetError
}

func (e *ValidationError) Error() string {
	var b strings.Builder
	b.WriteString("the cluster rejected the launch:")
	for _, p := range e.Problems {
		fmt.Fprintf(&b, "\n  - %s", p.Error())
	}
	return b.String()
}

// Unwrap exposes each problem to errors.Is and errors.As.
func (e *ValidationError) Unwrap() []error {
	out := make([]error, len(e.Problems))
	for i, p := range e.Problems {
		out[i] = p
	}
	return out
}

// Validate asks each target's API server to dry-run every object of the plan,
// so admission control, Pod Security and policy engines can reject it before
// anything is created. It returns a *ValidationError listing every rejection.
// A dry run does not check what only happens at run time (image pulls,
// scheduling, quota).
func (c *Client) Validate(ctx context.Context, p *plan.Plan) error {
	if p == nil || len(p.Runs) == 0 {
		return errors.New("core: nothing to validate")
	}
	if c.provider == nil {
		return ErrNoProvider
	}
	results := parallel(p.Runs, 0, func(rp plan.RunPlan) []TargetError {
		cl, err := c.openTarget(ctx, config.Target{Name: rp.Target, Context: rp.Context, Namespace: rp.Namespace})
		if err != nil {
			return []TargetError{{rp.Target, err}}
		}
		var errs []TargetError
		for _, obj := range manifestObjects(rp.Manifests) {
			if err := cl.DryRun(ctx, obj); err != nil {
				errs = append(errs, TargetError{rp.Target, err})
			}
		}
		return errs
	})
	var ve ValidationError
	for _, errs := range results {
		ve.Problems = append(ve.Problems, errs...)
	}
	if len(ve.Problems) > 0 {
		return &ve
	}
	return nil
}

// manifestObjects lists a run's objects in creation order.
func manifestObjects(m plan.Manifests) []kube.Object {
	objs := []kube.Object{m.Job.DeepCopy(), m.ConfigMap.DeepCopy()}
	if m.ServiceAccount != nil {
		objs = append(objs, m.ServiceAccount.DeepCopy(), m.Role.DeepCopy(), m.RoleBinding.DeepCopy())
	}
	if m.Secret != nil {
		objs = append(objs, m.Secret.DeepCopy())
	}
	return objs
}

// SyncRequest selects what SyncImages copies.
type SyncRequest struct {
	Targets []string // empty means all targets
	// Progress, if set, is called once per image after it is processed. It is
	// called from a single goroutine.
	Progress func(SyncResult)
}

// SyncResult is the outcome for one source-to-destination image pair.
type SyncResult struct {
	Source  string
	Dest    string
	Targets []string // the targets that use Dest
	Copied  bool     // false with a nil Err: Dest was already up to date
	Err     error
}

// SyncImages copies each runtime image to the reference a target resolves it
// to, for targets whose registry mirror or per-runtime override differs from
// the runtime's own image. Identical pairs are copied once. Images are copied
// one at a time. The returned results are valid even when the error is
// non-nil; the error joins every individual failure.
func (c *Client) SyncImages(ctx context.Context, req SyncRequest) ([]SyncResult, error) {
	if c.syncer == nil {
		return nil, errors.New("core: no image syncer configured")
	}
	targets, err := c.targetsOrAll(req.Targets)
	if err != nil {
		return nil, err
	}
	type pair struct{ src, dst string }
	index := map[pair]int{}
	var results []SyncResult
	runtimes := make([]string, 0, len(c.cfg.Runtimes))
	for n := range c.cfg.Runtimes {
		runtimes = append(runtimes, n)
	}
	sort.Strings(runtimes)
	for _, t := range targets {
		for _, rtName := range runtimes {
			dst, _ := c.cfg.ImageFor(t, rtName)
			src := c.cfg.Runtimes[rtName].Image
			if dst == src {
				continue // nodes pull this one directly
			}
			k := pair{src, dst}
			i, seen := index[k]
			if !seen {
				i = len(results)
				index[k] = i
				results = append(results, SyncResult{Source: src, Dest: dst})
			}
			results[i].Targets = append(results[i].Targets, t.Name)
		}
	}

	var errs []error
	for i := range results {
		r := &results[i]
		if err := ctx.Err(); err != nil {
			r.Err = err
		} else {
			r.Copied, r.Err = c.syncer.Sync(ctx, r.Source, r.Dest)
		}
		if r.Err != nil {
			errs = append(errs, fmt.Errorf("%s -> %s: %w", r.Source, r.Dest, r.Err))
		}
		if req.Progress != nil {
			req.Progress(*r)
		}
	}
	return results, errors.Join(errs...)
}
