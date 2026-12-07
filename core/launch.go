package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/kube"
	"github.com/Olian04/foray/plan"
)

// LaunchOptions control one launch.
type LaunchOptions struct {
	// Confirmed lists protected targets the user has confirmed.
	Confirmed []string
	// MaxParallel bounds concurrent runs. Default 8.
	MaxParallel int
}

// Launch is a running launch: one run per target in the plan.
type Launch struct {
	c      *Client
	plan   *plan.Plan
	ctx    context.Context
	events chan Event
	done   chan struct{}

	mu          sync.Mutex
	recordErr   bool // a recorder error has been reported
	pendingWarn string
	cancelled   bool
	handles     []handle
	results     []RunResult
	summary     LaunchSummary
}

type handle struct {
	cluster kube.Launcher
	job     string
}

// Launch starts one run per target in p and returns immediately. Consume
// Events until it is closed. Cancelling ctx only stops watching; to end the
// runs call Cancel.
//
// Per run the order is: read secret values locally; create the Job suspended;
// create every other object owned by it; unsuspend; observe; delete the
// Secret; emit the terminal event. Nothing runs until every object exists.
func (c *Client) Launch(ctx context.Context, p *plan.Plan, o LaunchOptions) (*Launch, error) {
	if p == nil || len(p.Runs) == 0 {
		return nil, errors.New("core: nothing to launch")
	}
	if p.Version != plan.Version {
		return nil, fmt.Errorf("core: plan version %d is not supported (want %d)", p.Version, plan.Version)
	}
	if c.provider == nil {
		return nil, ErrNoProvider
	}
	if missing := unconfirmed(p, o.Confirmed); len(missing) > 0 {
		return nil, &NotConfirmedError{Targets: missing}
	}
	if o.MaxParallel <= 0 {
		o.MaxParallel = 8
	}
	l := &Launch{
		c: c, plan: p, ctx: ctx,
		events:  make(chan Event, 64),
		done:    make(chan struct{}),
		results: make([]RunResult, len(p.Runs)),
	}
	if c.store != nil {
		// History must never block or fail a launch; see Recorder.
		src, err := scriptSource(p)
		if err == nil {
			err = c.store.RecordLaunch(context.WithoutCancel(ctx), p, src)
		}
		if err != nil {
			l.recordFailed(err)
		}
	}
	go l.run(o.MaxParallel)
	return l, nil
}

// Events delivers events until the launch ends, then closes. The channel is
// bounded: a consumer that stops reading stalls log delivery rather than
// losing lines.
func (l *Launch) Events() <-chan Event { return l.events }

// Wait blocks until every run has ended and returns the summary. Events must
// be consumed concurrently, or use Collect.
func (l *Launch) Wait() LaunchSummary {
	<-l.done
	return l.summary
}

// Collect discards events and returns the summary.
func (l *Launch) Collect() LaunchSummary {
	for range l.events {
	}
	return l.Wait()
}

// Cancel ends the launch: it deletes every run's Job (owned objects cascade).
// It is safe to call more than once and from any goroutine. Runs that have not
// created their Job yet will not.
func (l *Launch) Cancel(ctx context.Context) error {
	l.mu.Lock()
	l.cancelled = true
	hs := append([]handle(nil), l.handles...)
	l.mu.Unlock()
	var errs []error
	for _, h := range hs {
		if err := h.cluster.Delete(ctx, kube.KindJob, h.job); err != nil && !errors.Is(err, kube.ErrNotFound) {
			errs = append(errs, fmt.Errorf("deleting Job %s: %w", h.job, err))
		}
	}
	return errors.Join(errs...)
}

func (l *Launch) isCancelled() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.cancelled
}

// register records a created Job for Cancel. It reports false if the launch
// was already cancelled, in which case the caller must delete the Job.
func (l *Launch) register(h handle) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.handles = append(l.handles, h)
	return !l.cancelled
}

func (l *Launch) run(maxParallel int) {
	sem := make(chan struct{}, maxParallel)
	var wg sync.WaitGroup
	for i, rp := range l.plan.Runs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			l.runOne(i, rp)
		}()
	}
	wg.Wait()
	l.summary = LaunchSummary{Runs: l.results}
	l.send(Event{Time: time.Now(), LaunchID: l.plan.LaunchID, Kind: LaunchFinished, Summary: &l.summary})
	close(l.events)
	close(l.done)
}

func (l *Launch) send(ev Event) {
	select {
	case l.events <- ev:
	case <-l.ctx.Done(): // consumer gone; do not leak the goroutine
	}
}

type runner struct {
	l   *Launch
	rp  plan.RunPlan
	seq uint64
}

func (r *runner) emit(ev Event) {
	r.seq++
	ev.Time = time.Now()
	ev.LaunchID = r.l.plan.LaunchID
	ev.RunID = r.rp.RunID
	ev.Target = r.rp.Target
	ev.Seq = r.seq
	r.l.record(ev)
	r.l.send(ev)
	if msg := r.l.takeWarning(); msg != "" {
		r.seq++
		w := Event{Time: time.Now(), LaunchID: ev.LaunchID, RunID: ev.RunID, Target: ev.Target, Seq: r.seq, Kind: RunWarning, Message: msg}
		r.l.record(w)
		r.l.send(w)
	}
}

// record hands ev to the store. It outlives a cancelled launch context so a
// cancelled run's outcome is still kept.
func (l *Launch) record(ev Event) {
	if l.c.store == nil {
		return
	}
	if err := l.c.store.RecordEvent(context.WithoutCancel(l.ctx), ev); err != nil {
		l.recordFailed(err)
	}
}

// recordFailed arranges for the first recorder error of the launch to be
// reported once, as a warning on the next event.
func (l *Launch) recordFailed(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.recordErr {
		return
	}
	l.recordErr = true
	l.pendingWarn = fmt.Sprintf("local history is not being recorded (%v); the run itself is unaffected", err)
}

func (l *Launch) takeWarning() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := l.pendingWarn
	l.pendingWarn = ""
	return w
}

func (l *Launch) runOne(idx int, rp plan.RunPlan) {
	r := &runner{l: l, rp: rp}
	fin := r.execute()
	l.results[idx] = RunResult{RunID: rp.RunID, Target: rp.Target, Phase: fin.Phase, ExitCode: fin.ExitCode, Result: fin.Result, Reason: fin.Reason}
	r.emit(Event{Kind: RunFinished, Finished: &fin})
}

func errorFinish(format string, a ...any) Finished {
	return Finished{Phase: PhaseError, Reason: fmt.Sprintf(format, a...)}
}

func (r *runner) execute() Finished {
	l, rp, ctx := r.l, r.rp, r.l.ctx
	m := rp.Manifests

	// Read secret values before touching the cluster so a missing secret can
	// never leave anything behind.
	secrets, err := l.c.secretValues(rp.Secrets)
	if err != nil {
		return errorFinish("reading secrets: %v", err)
	}
	if l.isCancelled() {
		return Finished{Phase: PhaseCancelled, Reason: "cancelled before start"}
	}
	cl, err := l.c.provider.Cluster(ctx, config.Target{Name: rp.Target, Context: rp.Context, Namespace: rp.Namespace})
	if err != nil {
		return errorFinish("connecting to target: %v", err)
	}

	job := m.Job.DeepCopy()
	created, err := cl.Create(ctx, job)
	if err != nil {
		return errorFinish("creating Job: %v", err)
	}
	if !l.register(handle{cluster: cl, job: job.Name}) {
		reason := "cancelled during launch"
		if err := r.deleteJob(cl, job.Name); err != nil {
			reason += fmt.Sprintf("; ALSO could not delete the Job %s (%v). It is suspended and will not expire by itself: delete it manually or run `foray gc`", job.Name, err)
		}
		return Finished{Phase: PhaseCancelled, Reason: reason}
	}

	owner := metav1.OwnerReference{
		APIVersion:         "batch/v1",
		Kind:               "Job",
		Name:               job.Name,
		UID:                created.GetUID(),
		BlockOwnerDeletion: ptr(true),
	}
	var children []kube.Object
	children = append(children, m.ConfigMap.DeepCopy())
	if m.ServiceAccount != nil {
		children = append(children, m.ServiceAccount.DeepCopy(), m.Role.DeepCopy(), m.RoleBinding.DeepCopy())
	}
	if m.Secret != nil {
		s := m.Secret.DeepCopy()
		s.Data = secrets
		children = append(children, s)
	}
	for _, obj := range children {
		obj.SetOwnerReferences([]metav1.OwnerReference{owner})
		if _, err := cl.Create(ctx, obj); err != nil {
			return r.abort(cl, job.Name, "creating %T: %v", obj, err)
		}
	}
	r.emit(Event{Kind: RunCreated})

	if err := cl.Unsuspend(ctx, job.Name); err != nil {
		return r.abort(cl, job.Name, "starting Job: %v", err)
	}
	r.emit(Event{Kind: RunStarted})

	octx, stopObserving := context.WithCancel(ctx)
	defer stopObserving()
	obs, err := cl.Observe(octx, job.Name)
	if err != nil {
		return errorFinish("run started but cannot be observed (%v); it will end by itself within its lease (%s + %s)", err, rp.Deadline, rp.TTL)
	}
	var done *kube.Observation
	for o := range obs {
		if ev, ok := observationEvent(o); ok {
			r.emit(ev)
		}
		if o.Kind == kube.ObsDone {
			o := o
			done = &o
			break
		}
	}
	if done == nil {
		switch {
		case l.isCancelled():
			return Finished{Phase: PhaseCancelled, Reason: "cancelled"}
		case ctx.Err() != nil:
			return errorFinish("stopped watching; the run may still be active until its lease expires (%s + %s)", rp.Deadline, rp.TTL)
		default:
			return errorFinish("lost the connection to the cluster; the run may still be active until its lease expires (%s + %s)", rp.Deadline, rp.TTL)
		}
	}

	// Delete the Secret as soon as the run is over. The Job's ownerReference
	// and TTL remain as the backstop.
	if m.Secret != nil && !l.isCancelled() {
		if err := cl.Delete(ctx, kube.KindSecret, m.Secret.Name); err != nil {
			r.emit(Event{Kind: RunWarning, Message: fmt.Sprintf("could not delete Secret %s: %v (it is owned by the Job and goes with it after %s)", m.Secret.Name, err, rp.TTL)})
		} else {
			r.emit(Event{Kind: RunCleanup, Cleanup: &Cleanup{Kind: kube.KindSecret, Name: m.Secret.Name}})
		}
	}
	return Finished{Phase: done.Phase, ExitCode: done.ExitCode, Result: done.Result, Reason: done.Reason}
}

// abort undoes a half-built launch. A Job that never started has no lease: it
// is suspended, so neither its deadline nor its TTL ever begins. If the Job
// cannot be deleted here, say so loudly.
func (r *runner) abort(cl kube.Launcher, job, format string, a ...any) Finished {
	cause := fmt.Sprintf(format, a...)
	if err := r.deleteJob(cl, job); err != nil {
		cause += fmt.Sprintf("; ALSO could not delete the half-built Job %s (%v). It is suspended and will not expire by itself: delete it manually", job, err)
	}
	return Finished{Phase: PhaseError, Reason: cause}
}

func (r *runner) deleteJob(cl kube.Launcher, job string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.l.ctx), 15*time.Second)
	defer cancel()
	if err := cl.Delete(ctx, kube.KindJob, job); err != nil && !errors.Is(err, kube.ErrNotFound) {
		return err
	}
	return nil
}

// secretValues reads the local value of each secret. Values live only in
// memory, and only until the run's Secret object is created.
func (c *Client) secretValues(refs []plan.SecretRef) (map[string][]byte, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	out := make(map[string][]byte, len(refs))
	for _, s := range refs {
		kind, ref, _ := strings.Cut(s.Source, ":")
		switch kind {
		case "env":
			v, ok := c.planOpts.LookupEnv(ref)
			if !ok {
				return nil, fmt.Errorf("%s: environment variable %s is not set", s.Env, ref)
			}
			out[s.Env] = []byte(v)
		case "file":
			b, err := c.readFile(ref)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", s.Env, err)
			}
			out[s.Env] = b
		default:
			return nil, fmt.Errorf("%s: unknown source %q", s.Env, s.Source)
		}
	}
	return out, nil
}

func ptr[T any](v T) *T { return &v }
