package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/kube"
	"github.com/Olian04/foray/kube/kubetest"
	"github.com/Olian04/foray/plan"
)

const opsCfg = `
version: 1
runtimes:
  python:
    suffixes: [.py]
    image: docker.io/library/python:3.12-slim
    command: [python3, "{script}"]
  bash:
    suffixes: [.sh]
    image: docker.io/library/bash:5
    command: [bash, "{script}"]
targets:
  dev: {context: kind-dev, namespace: foray}
  east: {context: gke-east, namespace: foray, protected: true, registry: reg.example/m}
  west: {context: gke-west, namespace: foray, max_lifetime: 2h, images: {python: reg.example/tools/python:3.12}}
groups:
  prod: [east, west]
`

var t0 = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

func opsClient(t *testing.T, opts ...Option) (*Client, *kubetest.Provider) {
	t.Helper()
	cfg, err := config.Parse([]byte(opsCfg))
	if err != nil {
		t.Fatal(err)
	}
	prov := &kubetest.Provider{Clusters: map[string]*kubetest.Cluster{
		"dev": {}, "east": {}, "west": {},
	}}
	all := append([]Option{
		WithProvider(prov),
		WithClock(func() time.Time { return t0 }),
		WithPlanOptions(plan.Options{Deployer: "alice"}),
	}, opts...)
	c, err := New(cfg, all...)
	if err != nil {
		t.Fatal(err)
	}
	return c, prov
}

func run(id string, age time.Duration, state kube.RunState, deployer string) kube.RunInfo {
	return kube.RunInfo{Name: "foray-" + id, RunID: id, LaunchID: "l-" + id, Deployer: deployer, CreatedAt: t0.Add(-age), State: state}
}

// ---- List -----------------------------------------------------------------

func TestListAcrossTargets(t *testing.T) {
	c, prov := opsClient(t)
	prov.Clusters["dev"].Runs = []kube.RunInfo{run("a", 3*time.Hour, kube.StateSucceeded, "alice"), run("b", time.Hour, kube.StateRunning, "bob")}
	prov.Clusters["east"].Runs = []kube.RunInfo{run("c", 2*time.Hour, kube.StateFailed, "alice")}
	prov.Err = map[string]error{"west": errors.New("unreachable")}

	res, err := c.List(context.Background(), Filter{})
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, r := range res.Runs {
		ids = append(ids, r.RunID+"@"+r.Target)
	}
	if got := strings.Join(ids, ","); got != "a@dev,c@east,b@dev" {
		t.Errorf("runs (oldest first): %s", got)
	}
	if len(res.Errors) != 1 || res.Errors[0].Target != "west" || res.Errors[0].Err.Error() != "unreachable" {
		t.Errorf("one unreachable target must be reported, not fatal: %+v", res.Errors)
	}

	mine, _ := c.List(context.Background(), Filter{Mine: true, Targets: []string{"dev", "east"}})
	if len(mine.Runs) != 2 || mine.Runs[0].Deployer != "alice" || mine.Runs[1].Deployer != "alice" {
		t.Errorf("mine: %+v", mine.Runs)
	}
	one, _ := c.List(context.Background(), Filter{Targets: []string{"prod"}, RunID: "c"})
	if len(one.Runs) != 1 || one.Runs[0].Target != "east" {
		t.Errorf("group + run id: %+v", one)
	}
}

func TestListErrors(t *testing.T) {
	c, prov := opsClient(t)
	if _, err := c.List(context.Background(), Filter{Targets: []string{"nope"}}); err == nil {
		t.Error("unknown target")
	}
	prov.Clusters["dev"].FailList = errors.New("api down")
	res, err := c.List(context.Background(), Filter{Targets: []string{"dev"}})
	if err != nil || len(res.Errors) != 1 || !strings.Contains(res.Errors[0].Error(), "[dev] api down") {
		t.Errorf("%v %+v", err, res.Errors)
	}
	cfg, _ := config.Parse([]byte(opsCfg))
	noProv, _ := New(cfg)
	if _, err := noProv.List(context.Background(), Filter{}); !errors.Is(err, ErrNoProvider) {
		t.Errorf("err = %v", err)
	}
	empty, _ := config.Parse([]byte("version: 1\n"))
	ce, _ := New(empty, WithProvider(prov))
	if _, err := ce.List(context.Background(), Filter{}); err == nil {
		t.Error("no targets configured should fail")
	}
}

func TestTargetErrorUnwraps(t *testing.T) {
	te := TargetError{"dev", kube.ErrForbidden}
	if !errors.Is(te, kube.ErrForbidden) {
		t.Error("TargetError must unwrap")
	}
}

// ---- Watch / Logs / Cancel ---------------------------------------------------

func TestWatchStreamsEventsWithEnvelope(t *testing.T) {
	c, prov := opsClient(t)
	cl := prov.Clusters["dev"]
	cl.Runs = []kube.RunInfo{run("r1", time.Minute, kube.StateRunning, "alice")}
	cl.Script = okScript()
	ch, err := c.Watch(context.Background(), RunRef{Target: "dev", RunID: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	var evs []Event
	for ev := range ch {
		evs = append(evs, ev)
	}
	want := []Kind{RunProgress, RunLog, RunFinished}
	if len(evs) != len(want) {
		t.Fatalf("events: %+v", evs)
	}
	for i, ev := range evs {
		if ev.Kind != want[i] || ev.Seq != uint64(i+1) || ev.RunID != "r1" || ev.LaunchID != "l-r1" || ev.Target != "dev" {
			t.Errorf("event %d: %+v", i, ev)
		}
	}
	if f := evs[2].Finished; f.Phase != PhaseSucceeded || f.Result != `{"n":1}` {
		t.Errorf("finished: %+v", f)
	}
	if calls := strings.Join(cl.CallLog(), "|"); !strings.Contains(calls, "observe Job foray-r1") {
		t.Errorf("calls: %s", calls)
	}
}

func TestWatchWithoutTerminalState(t *testing.T) {
	c, prov := opsClient(t)
	cl := prov.Clusters["dev"]
	cl.Runs = []kube.RunInfo{run("r1", time.Minute, kube.StateRunning, "alice")}
	cl.Script = []kube.Observation{{Kind: kube.ObsProgress, Message: "Running"}}
	ch, err := c.Watch(context.Background(), RunRef{Target: "dev", RunID: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	for ev := range ch {
		if ev.Kind == RunProgress {
			// Deleting the Job ends the fake's stream without a terminal state.
			if err := cl.Delete(context.Background(), kube.KindJob, "foray-r1"); err != nil {
				t.Fatal(err)
			}
		}
		if ev.Kind == RunFinished {
			if ev.Finished.Phase != PhaseError || !strings.Contains(ev.Finished.Reason, "deleted") {
				t.Errorf("finished: %+v", ev.Finished)
			}
			return
		}
	}
	t.Error("a stream that ends without a terminal state must report run.finished with phase error")
}

func TestWatchContextCancelStopsQuietly(t *testing.T) {
	c, prov := opsClient(t)
	cl := prov.Clusters["dev"]
	cl.Runs = []kube.RunInfo{run("r1", time.Minute, kube.StateRunning, "alice")}
	cl.Script = []kube.Observation{{Kind: kube.ObsProgress, Message: "Running"}}
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := c.Watch(ctx, RunRef{Target: "dev", RunID: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	<-ch
	cancel()
	for ev := range ch {
		if ev.Kind == RunFinished {
			t.Error("cancelling the context must not fabricate a terminal event")
		}
	}
	for _, call := range cl.CallLog() {
		if strings.HasPrefix(call, "delete") {
			t.Error("watching must never delete anything")
		}
	}
}

func TestRunLookupErrors(t *testing.T) {
	c, prov := opsClient(t)
	ctx := context.Background()
	if _, err := c.Watch(ctx, RunRef{Target: "dev", RunID: "ghost"}); !errors.Is(err, ErrRunNotFound) {
		t.Errorf("watch: %v", err)
	}
	if _, err := c.Logs(ctx, RunRef{Target: "dev", RunID: "ghost"}, LogOptions{}); !errors.Is(err, ErrRunNotFound) {
		t.Errorf("logs: %v", err)
	}
	if err := c.Cancel(ctx, RunRef{Target: "dev", RunID: "ghost"}); !errors.Is(err, ErrRunNotFound) {
		t.Errorf("cancel: %v", err)
	}
	if _, err := c.Watch(ctx, RunRef{Target: "prod", RunID: "x"}); err == nil || errors.Is(err, ErrRunNotFound) {
		t.Errorf("a group is not a target: %v", err)
	}
	prov.Err = map[string]error{"dev": errors.New("no route")}
	if _, err := c.Watch(ctx, RunRef{Target: "dev", RunID: "x"}); err == nil {
		t.Error("open failure must surface")
	}
	prov.Err = nil
	prov.Clusters["dev"].FailList = errors.New("api down")
	if _, err := c.Watch(ctx, RunRef{Target: "dev", RunID: "x"}); err == nil || errors.Is(err, ErrRunNotFound) {
		t.Errorf("list failure is not 'not found': %v", err)
	}
	prov.Clusters["dev"].FailList = nil
	prov.Clusters["dev"].Runs = []kube.RunInfo{run("r1", time.Minute, kube.StateRunning, "alice")}
	prov.Clusters["dev"].FailObserve = errors.New("watch refused")
	if _, err := c.Watch(ctx, RunRef{Target: "dev", RunID: "r1"}); err == nil || !strings.Contains(err.Error(), "watch refused") {
		t.Errorf("observe failure: %v", err)
	}
}

func TestLogsAndCancel(t *testing.T) {
	c, prov := opsClient(t)
	cl := prov.Clusters["dev"]
	cl.Runs = []kube.RunInfo{run("r1", time.Minute, kube.StateRunning, "alice")}
	cl.LogText = "line one\n"
	rc, err := c.Logs(context.Background(), RunRef{Target: "dev", RunID: "r1"}, LogOptions{Follow: true})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(b) != "line one\n" {
		t.Errorf("logs: %q", b)
	}
	if err := c.Cancel(context.Background(), RunRef{Target: "dev", RunID: "r1"}); err != nil {
		t.Fatal(err)
	}
	if got := cl.CallLog(); got[len(got)-1] != "delete Job foray-r1" {
		t.Errorf("calls: %v", got)
	}
	// Already gone is fine; any other failure is not.
	cl.FailDelete = map[kube.Kind]error{kube.KindJob: fmt.Errorf("gone: %w", kube.ErrNotFound)}
	if err := c.Cancel(context.Background(), RunRef{Target: "dev", RunID: "r1"}); err != nil {
		t.Errorf("a vanished Job counts as cancelled: %v", err)
	}
	cl.FailDelete = map[kube.Kind]error{kube.KindJob: kube.ErrForbidden}
	if err := c.Cancel(context.Background(), RunRef{Target: "dev", RunID: "r1"}); !errors.Is(err, kube.ErrForbidden) {
		t.Errorf("cancel: %v", err)
	}
	cl.FailLogs = errors.New("no logs")
	if _, err := c.Logs(context.Background(), RunRef{Target: "dev", RunID: "r1"}, LogOptions{}); err == nil {
		t.Error("log failure must surface")
	}
}

// ---- GC ---------------------------------------------------------------------

func TestGCDeletesOnlyStaleSuspendedJobs(t *testing.T) {
	c, prov := opsClient(t)
	prov.Clusters["dev"].Runs = []kube.RunInfo{
		run("stale", 10*time.Minute, kube.StateSuspended, "alice"),
		run("fresh", 30*time.Second, kube.StateSuspended, "alice"), // maybe still launching
		run("old-running", 10*time.Hour, kube.StateRunning, "alice"),
		run("old-done", 10*time.Hour, kube.StateSucceeded, "alice"),
	}
	prov.Clusters["east"].Runs = []kube.RunInfo{run("stale2", time.Hour, kube.StateSuspended, "bob")}

	dry, err := c.GC(context.Background(), GCOptions{DryRun: true})
	if err != nil || len(dry.Removed) != 2 {
		t.Fatalf("dry run: %+v %v", dry, err)
	}
	for _, call := range prov.Clusters["dev"].CallLog() {
		if strings.HasPrefix(call, "delete") {
			t.Fatal("a dry run must not delete")
		}
	}

	res, err := c.GC(context.Background(), GCOptions{})
	if err != nil || len(res.Errors) != 0 {
		t.Fatalf("%v %+v", err, res.Errors)
	}
	var got []string
	for _, r := range res.Removed {
		got = append(got, r.Target+"/"+r.RunID)
	}
	if strings.Join(got, ",") != "dev/stale,east/stale2" {
		t.Errorf("removed: %v", got)
	}
	var deleted []string
	for _, call := range prov.Clusters["dev"].CallLog() {
		if strings.HasPrefix(call, "delete") {
			deleted = append(deleted, call)
		}
	}
	if len(deleted) != 1 || deleted[0] != "delete Job foray-stale" {
		t.Errorf("dev deletions: %v", deleted)
	}
}

func TestGCGraceAndErrors(t *testing.T) {
	c, prov := opsClient(t)
	if _, err := c.GC(context.Background(), GCOptions{Grace: 10 * time.Second}); err == nil || !strings.Contains(err.Error(), "minimum") {
		t.Errorf("a tiny grace could delete a launch in flight: %v", err)
	}
	prov.Clusters["dev"].Runs = []kube.RunInfo{run("stale", time.Hour, kube.StateSuspended, "alice")}
	prov.Clusters["dev"].FailDelete = map[kube.Kind]error{kube.KindJob: kube.ErrForbidden}
	prov.Clusters["east"].FailList = errors.New("api down")
	prov.Err = map[string]error{"west": errors.New("no route")}
	res, err := c.GC(context.Background(), GCOptions{Grace: 30 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Removed) != 0 || len(res.Errors) != 3 {
		t.Errorf("removed=%v errors=%v", res.Removed, res.Errors)
	}
	prov.Clusters["dev"].FailDelete = map[kube.Kind]error{kube.KindJob: fmt.Errorf("x: %w", kube.ErrNotFound)}
	res, _ = c.GC(context.Background(), GCOptions{Targets: []string{"dev"}, Grace: 30 * time.Minute})
	if len(res.Removed) != 1 || len(res.Errors) != 0 {
		t.Errorf("a Job that vanished meanwhile is fine: %+v", res)
	}
	if _, err := c.GC(context.Background(), GCOptions{Targets: []string{"nope"}}); err == nil {
		t.Error("unknown target")
	}
	cfg, _ := config.Parse([]byte(opsCfg))
	np, _ := New(cfg)
	if _, err := np.GC(context.Background(), GCOptions{}); !errors.Is(err, ErrNoProvider) {
		t.Errorf("err = %v", err)
	}
}

// ---- Init / Doctor ------------------------------------------------------------

func allAllowed() kube.Probe {
	return kube.Probe{ServerVersion: "v1.30.0", NamespaceExists: true, Checks: []kube.Check{
		{Resource: "jobs", Verb: "create", Allowed: true},
		{Resource: "roles", Verb: "create", Allowed: true, Optional: true},
	}}
}

func TestInit(t *testing.T) {
	c, prov := opsClient(t)
	cl := prov.Clusters["dev"]
	cl.ProbeResult = allAllowed()
	rep, err := c.Init(context.Background(), "dev", InitOptions{})
	if err != nil || !rep.OK() || rep.ServerVersion != "v1.30.0" || rep.NamespaceCreated {
		t.Fatalf("%+v %v", rep, err)
	}

	// Missing namespace: reported, then fixed on request.
	cl.ProbeResult = kube.Probe{NamespaceExists: false}
	rep, _ = c.Init(context.Background(), "dev", InitOptions{})
	if rep.OK() || !strings.Contains(rep.Problems[0], "--create-namespace") {
		t.Errorf("problems: %v", rep.Problems)
	}
	cl.Calls = nil
	cl.NamespaceCreated = true
	probes := 0
	cl.ProbeResult = kube.Probe{NamespaceExists: false}
	rep, err = c.Init(context.Background(), "dev", InitOptions{CreateNamespace: true})
	if err != nil || !rep.NamespaceCreated {
		t.Fatalf("%+v %v", rep, err)
	}
	for _, call := range cl.CallLog() {
		if call == "probe" {
			probes++
		}
	}
	if probes != 2 || cl.CallLog()[1] != "ensure-namespace" {
		t.Errorf("must probe, create the namespace, then probe again: %v", cl.CallLog())
	}
}

func TestInitReportsPermissions(t *testing.T) {
	c, prov := opsClient(t)
	p := allAllowed()
	p.Checks = append(p.Checks,
		kube.Check{Resource: "secrets", Verb: "create", Allowed: false, Reason: "RBAC: no rule"},
		kube.Check{Resource: "rolebindings", Verb: "create", Allowed: false, Optional: true},
	)
	prov.Clusters["dev"].ProbeResult = p
	rep, err := c.Init(context.Background(), "dev", InitOptions{})
	if err != nil || rep.OK() {
		t.Fatalf("%+v %v", rep, err)
	}
	if len(rep.Problems) != 1 || !strings.Contains(rep.Problems[0], "create secrets") || !strings.Contains(rep.Problems[0], "RBAC: no rule") {
		t.Errorf("problems: %v", rep.Problems)
	}
	if len(rep.Warnings) != 1 || !strings.Contains(rep.Warnings[0], "declare permissions") {
		t.Errorf("optional permissions are warnings: %v", rep.Warnings)
	}
}

func TestInitErrors(t *testing.T) {
	c, prov := opsClient(t)
	ctx := context.Background()
	if _, err := c.Init(ctx, "prod", InitOptions{}); err == nil {
		t.Error("a group is not a target")
	}
	prov.Err = map[string]error{"dev": errors.New("no route")}
	if _, err := c.Init(ctx, "dev", InitOptions{}); err == nil {
		t.Error("open failure")
	}
	prov.Err = nil
	prov.Clusters["dev"].ProbeErr = errors.New("unreachable")
	if _, err := c.Init(ctx, "dev", InitOptions{}); err == nil {
		t.Error("probe failure")
	}
	prov.Clusters["dev"].ProbeErr = nil
	prov.Clusters["dev"].NamespaceErr = kube.ErrForbidden
	if _, err := c.Init(ctx, "dev", InitOptions{CreateNamespace: true}); !errors.Is(err, kube.ErrForbidden) {
		t.Errorf("namespace create failure: %v", err)
	}
}

type fakeChecker map[string]error // ref -> error; missing refs are absent

func (f fakeChecker) Exists(_ context.Context, ref string) (bool, error) {
	if err, ok := f[ref]; ok {
		return err == nil, err
	}
	return false, nil
}

func TestDoctor(t *testing.T) {
	chk := fakeChecker{
		"docker.io/library/python:3.12-slim":     nil,
		"docker.io/library/bash:5":               nil,
		"reg.example/m/library/python:3.12-slim": nil,
		"reg.example/tools/python:3.12":          errors.New("registry timeout"),
		// reg.example/m/library/bash:5 deliberately missing
	}
	c, prov := opsClient(t, WithImageChecker(chk))
	for _, n := range []string{"dev", "east"} {
		prov.Clusters[n].ProbeResult = allAllowed()
	}
	prov.Clusters["west"].ProbeErr = errors.New("connection refused")

	reps, err := c.Doctor(context.Background(), nil)
	if err != nil || len(reps) != 3 {
		t.Fatalf("%v %d", err, len(reps))
	}
	by := map[string]DoctorReport{}
	for _, r := range reps {
		by[r.Target] = r
	}
	dev, east, west := by["dev"], by["east"], by["west"]
	if !dev.OK() || !dev.Reachable || dev.LifetimeCap != 7*24*time.Hour || dev.ServerVersion != "v1.30.0" {
		t.Errorf("dev: %+v", dev)
	}
	if east.OK() || !east.Protected || len(east.Problems) != 1 || !strings.Contains(east.Problems[0], "reg.example/m/library/bash:5") || !strings.Contains(east.Problems[0], "images sync") {
		t.Errorf("east must flag its missing mirrored image: %+v", east.Problems)
	}
	if west.Reachable || west.Err == nil || west.LifetimeCap != 2*time.Hour {
		t.Errorf("west: %+v", west)
	}
	foundTimeoutWarning := false
	for _, w := range west.Warnings {
		foundTimeoutWarning = foundTimeoutWarning || strings.Contains(w, "registry timeout")
	}
	if !foundTimeoutWarning {
		t.Errorf("an unverifiable image is a warning, not a verdict: %v", west.Warnings)
	}
	for _, st := range dev.Images {
		if !st.Checked {
			t.Error("images must be marked checked when a checker is configured")
		}
	}
}

func TestDoctorWithoutCheckerAndErrors(t *testing.T) {
	c, prov := opsClient(t)
	prov.Clusters["dev"].ProbeResult = allAllowed()
	reps, err := c.Doctor(context.Background(), []string{"dev"})
	if err != nil || len(reps) != 1 || reps[0].Images[0].Checked {
		t.Fatalf("%+v %v", reps, err)
	}
	prov.Err = map[string]error{"dev": errors.New("bad kubeconfig")}
	reps, _ = c.Doctor(context.Background(), []string{"dev"})
	if reps[0].OK() || reps[0].Reachable || !strings.Contains(reps[0].Problems[0], "cannot open target") {
		t.Errorf("%+v", reps[0])
	}
	if _, err := c.Doctor(context.Background(), []string{"nope"}); err == nil {
		t.Error("unknown target")
	}
	cfg, _ := config.Parse([]byte(opsCfg))
	np, _ := New(cfg)
	if _, err := np.Doctor(context.Background(), nil); !errors.Is(err, ErrNoProvider) {
		t.Errorf("err = %v", err)
	}
}

// ---- Validate -----------------------------------------------------------------

func buildPlan(t *testing.T, c *Client, targets ...string) *plan.Plan {
	t.Helper()
	src := "# ---foray\n# secrets:\n#   T: env:MY_TOKEN\n# permissions:\n#   - apiGroups: [\"\"]\n#     resources: [pods]\n#     verbs: [get]\n# ---\nx\n"
	c.planOpts.LookupEnv = func(string) (string, bool) { return "v", true }
	p, err := plan.Build(c.cfg, plan.Request{ScriptName: "s.py", Source: []byte(src), Targets: targets}, c.planOpts)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestValidate(t *testing.T) {
	c, prov := opsClient(t)
	p := buildPlan(t, c, "dev", "prod")
	if err := c.Validate(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	calls := prov.Clusters["dev"].CallLog()
	if len(calls) != 6 || !strings.HasPrefix(calls[0], "dryrun Job") {
		t.Errorf("every object, Job first: %v", calls)
	}
	for _, call := range calls {
		if strings.HasPrefix(call, "create") {
			t.Error("a dry run must never create")
		}
	}

	prov.Clusters["east"].FailDryRun = map[kube.Kind]error{kube.KindJob: errors.New("denied by policy: restricted"), kube.KindRole: kube.ErrForbidden}
	err := c.Validate(context.Background(), p)
	var ve *ValidationError
	if !errors.As(err, &ve) || len(ve.Problems) != 2 {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(err.Error(), "[east] denied by policy") || !errors.Is(err, kube.ErrForbidden) {
		t.Errorf("rejections must name the target and stay matchable: %v", err)
	}
}

func TestValidateInputErrors(t *testing.T) {
	c, prov := opsClient(t)
	if err := c.Validate(context.Background(), nil); err == nil {
		t.Error("nil plan")
	}
	p := buildPlan(t, c, "dev")
	prov.Err = map[string]error{"dev": errors.New("no route")}
	if err := c.Validate(context.Background(), p); err == nil {
		t.Error("open failure must be a rejection")
	}
	cfg, _ := config.Parse([]byte(opsCfg))
	np, _ := New(cfg)
	if err := np.Validate(context.Background(), p); !errors.Is(err, ErrNoProvider) {
		t.Errorf("err = %v", err)
	}
}

// ---- SyncImages -----------------------------------------------------------------

type fakeSyncer struct {
	calls  []string
	fail   map[string]error
	upToDt map[string]bool
}

func (f *fakeSyncer) Sync(_ context.Context, src, dst string) (bool, error) {
	f.calls = append(f.calls, src+" -> "+dst)
	if err := f.fail[dst]; err != nil {
		return false, err
	}
	return !f.upToDt[dst], nil
}

func TestSyncImages(t *testing.T) {
	s := &fakeSyncer{
		fail:   map[string]error{"reg.example/m/library/bash:5": errors.New("denied")},
		upToDt: map[string]bool{"reg.example/tools/python:3.12": true},
	}
	c, _ := opsClient(t, WithImageSyncer(s))
	var progress []string
	res, err := c.SyncImages(context.Background(), SyncRequest{Progress: func(r SyncResult) { progress = append(progress, r.Dest) }})
	// dev needs nothing (nodes pull the runtime images directly), east mirrors
	// both runtimes, west overrides python only.
	want := []string{
		"docker.io/library/bash:5 -> reg.example/m/library/bash:5",
		"docker.io/library/python:3.12-slim -> reg.example/m/library/python:3.12-slim",
		"docker.io/library/python:3.12-slim -> reg.example/tools/python:3.12",
	}
	if strings.Join(s.calls, "\n") != strings.Join(want, "\n") {
		t.Errorf("calls:\n%s", strings.Join(s.calls, "\n"))
	}
	if len(res) != 3 || len(progress) != 3 {
		t.Fatalf("results=%d progress=%d", len(res), len(progress))
	}
	if err == nil || !strings.Contains(err.Error(), "denied") {
		t.Errorf("failures must be joined into the error: %v", err)
	}
	if res[0].Err == nil || !res[1].Copied || res[2].Copied || res[2].Err != nil {
		t.Errorf("one failure must not stop the others: %+v", res)
	}
	if got := strings.Join(res[1].Targets, ","); got != "east" {
		t.Errorf("targets: %s", got)
	}
}

func TestSyncImagesDedupesSharedDestinations(t *testing.T) {
	s := &fakeSyncer{}
	cfg, err := config.Parse([]byte(`
version: 1
runtimes:
  python: {suffixes: [.py], image: "python:3.12", command: [python3, "{script}"]}
targets:
  a: {context: x, namespace: n, registry: r.io/m}
  b: {context: y, namespace: n, registry: r.io/m}
`))
	if err != nil {
		t.Fatal(err)
	}
	c, _ := New(cfg, WithImageSyncer(s))
	res, err := c.SyncImages(context.Background(), SyncRequest{})
	if err != nil || len(s.calls) != 1 || len(res) != 1 || strings.Join(res[0].Targets, ",") != "a,b" {
		t.Errorf("one copy for two targets sharing a mirror: calls=%v res=%+v err=%v", s.calls, res, err)
	}
}

func TestSyncImagesErrorsAndCancellation(t *testing.T) {
	c, _ := opsClient(t)
	if _, err := c.SyncImages(context.Background(), SyncRequest{}); err == nil {
		t.Error("no syncer configured")
	}
	s := &fakeSyncer{}
	c, _ = opsClient(t, WithImageSyncer(s))
	if _, err := c.SyncImages(context.Background(), SyncRequest{Targets: []string{"nope"}}); err == nil {
		t.Error("unknown target")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := c.SyncImages(ctx, SyncRequest{})
	if !errors.Is(err, context.Canceled) || len(s.calls) != 0 || len(res) == 0 {
		t.Errorf("a cancelled context must stop before copying: calls=%v err=%v", s.calls, err)
	}
	if res, err := c.SyncImages(context.Background(), SyncRequest{Targets: []string{"dev"}}); err != nil || len(res) != 0 {
		t.Errorf("dev needs no copies: %+v %v", res, err)
	}
}

func TestWithOptions(t *testing.T) {
	cfg, _ := config.Parse([]byte(opsCfg))
	c, err := New(cfg, WithClock(func() time.Time { return t0 }))
	if err != nil || !c.now().Equal(t0) {
		t.Errorf("clock: %v %v", c.now(), err)
	}
	if c.planOpts.Deployer == "" {
		t.Log("no current user available; deployer stays empty")
	}
}
