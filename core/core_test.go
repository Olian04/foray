package core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/kube"
	"github.com/Olian04/foray/kube/kubetest"
	"github.com/Olian04/foray/plan"
)

const cfgYAML = `
version: 1
runtimes:
  python:
    suffixes: [.py]
    image: docker.io/library/python:3.12-slim
    command: [python3, "{script}"]
targets:
  dev: {context: kind-dev, namespace: foray}
  prod-east: {context: gke-east, namespace: foray, protected: true}
  prod-west: {context: gke-west, namespace: foray, protected: true}
groups:
  prod: [prod-east, prod-west]
`

const secretScript = "# ---foray\n# secrets:\n#   API_TOKEN: env:MY_TOKEN\n# ---\nprint(1)\n"

type env struct {
	c    *Client
	prov *kubetest.Provider
}

func setup(t *testing.T, files map[string]string) *env {
	t.Helper()
	cfg, err := config.Parse([]byte(cfgYAML))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	prov := &kubetest.Provider{}
	c, err := New(cfg,
		WithProvider(prov),
		WithReadFile(func(p string) ([]byte, error) {
			if s, ok := files[p]; ok {
				return []byte(s), nil
			}
			return nil, os.ErrNotExist
		}),
		WithPlanOptions(plan.Options{
			Deployer:  "alice",
			NewID:     func() string { n++; return fmt.Sprintf("id%d", n) },
			LookupEnv: func(k string) (string, bool) { return "s3cret", k == "MY_TOKEN" },
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return &env{c: c, prov: prov}
}

func exit(code int32) *int32 { return &code }

func okScript() []kube.Observation {
	return []kube.Observation{
		{Kind: kube.ObsProgress, Message: "Running"},
		{Kind: kube.ObsLog, Stream: "stdout", Line: "hello"},
		{Kind: kube.ObsDone, Phase: kube.PhaseSucceeded, ExitCode: exit(0), Result: `{"n":1}`},
	}
}

func collect(l *Launch) []Event {
	var evs []Event
	for ev := range l.Events() {
		evs = append(evs, ev)
	}
	return evs
}

func kinds(evs []Event, runID string) []Kind {
	var out []Kind
	for _, e := range evs {
		if e.RunID == runID {
			out = append(out, e.Kind)
		}
	}
	return out
}

func TestHappyPath(t *testing.T) {
	e := setup(t, map[string]string{"s.py": secretScript})
	cl := &kubetest.Cluster{Script: okScript()}
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}

	if _, err := e.c.Plan(context.Background(), Request{ScriptPath: "missing.py", Targets: []string{"dev"}}); err == nil {
		t.Fatal("expected a read error for a missing script")
	}
	p, err := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	if err != nil {
		t.Fatal(err)
	}
	l, err := e.c.Launch(context.Background(), p, LaunchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	evs := collect(l)
	sum := l.Wait()
	if !sum.Succeeded() || sum.Runs[0].Result != `{"n":1}` || *sum.Runs[0].ExitCode != 0 {
		t.Fatalf("summary: %+v", sum)
	}

	// Event order and sequence numbering.
	run := p.Runs[0].RunID
	want := []Kind{RunCreated, RunStarted, RunProgress, RunLog, RunCleanup, RunFinished}
	if got := kinds(evs, run); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("run events %v; want %v", got, want)
	}
	var last uint64
	for _, ev := range evs {
		if ev.RunID == run {
			if ev.Seq != last+1 {
				t.Errorf("seq jumped from %d to %d", last, ev.Seq)
			}
			last = ev.Seq
		}
	}
	if evs[len(evs)-1].Kind != LaunchFinished {
		t.Error("launch.finished must be last")
	}

	// Cluster call order: Job first (suspended), children owned, unsuspend after all creates, Secret deleted at end.
	name := plan.ObjectName(run)
	calls := strings.Join(cl.CallLog(), "\n")
	wantCalls := strings.Join([]string{
		"create Job " + name, "create ConfigMap " + name, "create Secret " + name,
		"unsuspend Job " + name, "observe Job " + name, "delete Secret " + name,
	}, "\n")
	if calls != wantCalls {
		t.Errorf("calls:\n%s\nwant:\n%s", calls, wantCalls)
	}
	job := kubetest.Find[*batchv1.Job](cl)
	if job.Spec.Suspend == nil || !*job.Spec.Suspend {
		t.Error("Job must be created suspended")
	}
	cm := kubetest.Find[*corev1.ConfigMap](cl)
	sec := kubetest.Find[*corev1.Secret](cl)
	if len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].UID != job.UID || cm.OwnerReferences[0].Kind != "Job" {
		t.Errorf("ConfigMap owner: %+v", cm.OwnerReferences)
	}
	if len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].UID != job.UID {
		t.Errorf("Secret owner: %+v", sec.OwnerReferences)
	}
	if string(sec.Data["API_TOKEN"]) != "s3cret" {
		t.Errorf("secret value not delivered: %v", sec.Data)
	}
	// The plan itself must still be free of values and owners.
	if p.Runs[0].Manifests.Secret.Data != nil || len(p.Runs[0].Manifests.ConfigMap.OwnerReferences) != 0 {
		t.Error("Launch must not mutate the plan")
	}
}

func TestProtectedNeedsConfirmation(t *testing.T) {
	e := setup(t, map[string]string{"s.py": "x"})
	p, err := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev", "prod"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.c.Launch(context.Background(), p, LaunchOptions{Confirmed: []string{"prod-east"}})
	var nc *NotConfirmedError
	if !errors.As(err, &nc) || len(nc.Targets) != 1 || nc.Targets[0] != "prod-west" {
		t.Fatalf("err = %v", err)
	}
	if len(e.prov.Clusters) != 0 {
		t.Error("nothing may touch a cluster before confirmation passes")
	}
	e.prov.Clusters = map[string]*kubetest.Cluster{}
	for _, n := range []string{"dev", "prod-east", "prod-west"} {
		e.prov.Clusters[n] = &kubetest.Cluster{Script: okScript()}
	}
	l, err := e.c.Launch(context.Background(), p, LaunchOptions{Confirmed: []string{"prod-east", "prod-west"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum := l.Collect(); !sum.Succeeded() || len(sum.Runs) != 3 {
		t.Errorf("summary: %+v", sum)
	}
}

func TestPartialFailureDoesNotStopOthers(t *testing.T) {
	e := setup(t, map[string]string{"s.py": "x"})
	e.prov.Clusters = map[string]*kubetest.Cluster{
		"dev":       {Script: okScript()},
		"prod-east": {Script: []kube.Observation{{Kind: kube.ObsDone, Phase: kube.PhaseFailed, ExitCode: exit(3), Reason: "Error"}}},
		"prod-west": {FailCreate: map[kube.Kind]error{kube.KindJob: errors.New("forbidden")}},
	}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev", "prod"}})
	l, err := e.c.Launch(context.Background(), p, LaunchOptions{Confirmed: []string{"prod-east", "prod-west"}, MaxParallel: 1})
	if err != nil {
		t.Fatal(err)
	}
	sum := l.Collect()
	got := map[string]Phase{}
	for _, r := range sum.Runs {
		got[r.Target] = r.Phase
	}
	if got["dev"] != PhaseSucceeded || got["prod-east"] != PhaseFailed || got["prod-west"] != PhaseError {
		t.Errorf("phases: %v", got)
	}
	if sum.Succeeded() {
		t.Error("summary must not report success")
	}
	if *sum.Runs[1].ExitCode != 3 {
		t.Errorf("exit code: %v", sum.Runs[1].ExitCode)
	}
}

func TestFailureAfterJobCreatedDeletesJob(t *testing.T) {
	e := setup(t, map[string]string{"s.py": secretScript})
	cl := &kubetest.Cluster{FailCreate: map[kube.Kind]error{kube.KindSecret: errors.New("quota")}}
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	l, _ := e.c.Launch(context.Background(), p, LaunchOptions{})
	sum := l.Collect()
	r := sum.Runs[0]
	if r.Phase != PhaseError || !strings.Contains(r.Reason, "quota") {
		t.Errorf("result: %+v", r)
	}
	calls := strings.Join(cl.CallLog(), "|")
	if !strings.Contains(calls, "delete Job") || strings.Contains(calls, "unsuspend") {
		t.Errorf("must delete the Job and never start it: %s", calls)
	}
}

func TestFailedCleanupIsLoud(t *testing.T) {
	e := setup(t, map[string]string{"s.py": secretScript})
	cl := &kubetest.Cluster{
		FailCreate: map[kube.Kind]error{kube.KindSecret: errors.New("quota")},
		FailDelete: map[kube.Kind]error{kube.KindJob: errors.New("forbidden")},
	}
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	l, _ := e.c.Launch(context.Background(), p, LaunchOptions{})
	r := l.Collect().Runs[0]
	if !strings.Contains(r.Reason, "will not expire by itself") {
		t.Errorf("a leaked suspended Job must be called out: %q", r.Reason)
	}
}

func TestSecretDeleteWarning(t *testing.T) {
	e := setup(t, map[string]string{"s.py": secretScript})
	cl := &kubetest.Cluster{Script: okScript(), FailDelete: map[kube.Kind]error{kube.KindSecret: errors.New("boom")}}
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	l, _ := e.c.Launch(context.Background(), p, LaunchOptions{})
	evs := collect(l)
	var warned bool
	for _, ev := range evs {
		warned = warned || ev.Kind == RunWarning
	}
	if !warned || !l.Wait().Succeeded() {
		t.Error("a failed Secret delete is a warning, not a failure of the run")
	}
}

func TestMissingSecretTouchesNothing(t *testing.T) {
	e := setup(t, map[string]string{"s.py": secretScript})
	cl := &kubetest.Cluster{}
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	// The variable disappears between plan and launch.
	e.c.planOpts.LookupEnv = func(string) (string, bool) { return "", false }
	l, _ := e.c.Launch(context.Background(), p, LaunchOptions{})
	r := l.Collect().Runs[0]
	if r.Phase != PhaseError || len(cl.CallLog()) != 0 {
		t.Errorf("phase %s calls %v", r.Phase, cl.CallLog())
	}
}

func TestCancel(t *testing.T) {
	e := setup(t, map[string]string{"s.py": secretScript})
	cl := &kubetest.Cluster{Script: []kube.Observation{{Kind: kube.ObsProgress, Message: "Running"}}} // never finishes
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	l, _ := e.c.Launch(context.Background(), p, LaunchOptions{})
	for ev := range l.Events() {
		if ev.Kind == RunProgress {
			break
		}
	}
	if err := l.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	done := make(chan LaunchSummary)
	go func() { done <- l.Collect() }()
	select {
	case sum := <-done:
		if sum.Runs[0].Phase != PhaseCancelled {
			t.Errorf("phase %s", sum.Runs[0].Phase)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not end the launch")
	}
	for _, c := range cl.CallLog() {
		if c == "delete Secret foray-"+p.Runs[0].RunID {
			t.Error("a cancelled run's Secret goes with its Job; no separate delete expected")
		}
	}
}

func TestContextCancelStopsWatchingOnly(t *testing.T) {
	e := setup(t, map[string]string{"s.py": "x"})
	cl := &kubetest.Cluster{Script: []kube.Observation{{Kind: kube.ObsProgress, Message: "Running"}}}
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	ctx, cancel := context.WithCancel(context.Background())
	l, _ := e.c.Launch(ctx, p, LaunchOptions{})
	go func() {
		for ev := range l.Events() {
			if ev.Kind == RunProgress {
				cancel()
			}
		}
	}()
	sum := l.Wait()
	if sum.Runs[0].Phase != PhaseError || !strings.Contains(sum.Runs[0].Reason, "stopped watching") {
		t.Errorf("result: %+v", sum.Runs[0])
	}
	for _, c := range cl.CallLog() {
		if strings.HasPrefix(c, "delete Job") {
			t.Error("cancelling the context must not delete the run")
		}
	}
}

func TestLaunchRejectsBadInput(t *testing.T) {
	e := setup(t, nil)
	if _, err := e.c.Launch(context.Background(), nil, LaunchOptions{}); err == nil {
		t.Error("nil plan")
	}
	cfg, _ := config.Parse([]byte(cfgYAML))
	c, _ := New(cfg)
	p := &plan.Plan{Version: plan.Version, Runs: []plan.RunPlan{{}}}
	if _, err := c.Launch(context.Background(), p, LaunchOptions{}); err == nil {
		t.Error("missing provider")
	}
	if _, err := New(nil); err == nil {
		t.Error("nil config")
	}
}

func TestCancelDuringLaunchDeletesTheJob(t *testing.T) {
	e := setup(t, map[string]string{"s.py": "x"})
	ready := make(chan *Launch)
	cl := &kubetest.Cluster{OnCreate: func(k kube.Kind) {
		if k == kube.KindJob {
			// Cancel after the Job exists but before the run registers it.
			l := <-ready
			if err := l.Cancel(context.Background()); err != nil {
				t.Error(err)
			}
		}
	}}
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	l, err := e.c.Launch(context.Background(), p, LaunchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ready <- l
	r := l.Collect().Runs[0]
	if r.Phase != PhaseCancelled {
		t.Fatalf("phase %s: %+v", r.Phase, r)
	}
	if calls := strings.Join(cl.CallLog(), "|"); !strings.Contains(calls, "delete Job") || strings.Contains(calls, "unsuspend") {
		t.Errorf("a cancelled launch must delete its Job and never start it: %s", calls)
	}
}

func TestCancelDuringLaunchReportsAFailedCleanup(t *testing.T) {
	e := setup(t, map[string]string{"s.py": "x"})
	ready := make(chan *Launch)
	cl := &kubetest.Cluster{
		FailDelete: map[kube.Kind]error{kube.KindJob: kube.ErrForbidden},
		OnCreate: func(k kube.Kind) {
			if k == kube.KindJob {
				l := <-ready
				_ = l.Cancel(context.Background()) // its own delete fails too; ignored here
			}
		},
	}
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	l, _ := e.c.Launch(context.Background(), p, LaunchOptions{})
	ready <- l
	r := l.Collect().Runs[0]
	if r.Phase != PhaseCancelled || !strings.Contains(r.Reason, "will not expire by itself") {
		t.Errorf("a leaked suspended Job must be reported, not swallowed: %+v", r)
	}
}

func TestProviderFailureIsARunError(t *testing.T) {
	e := setup(t, map[string]string{"s.py": "x"})
	e.prov.Err = map[string]error{"dev": errors.New("no such context")}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	l, _ := e.c.Launch(context.Background(), p, LaunchOptions{})
	r := l.Collect().Runs[0]
	if r.Phase != PhaseError || !strings.Contains(r.Reason, "no such context") {
		t.Errorf("%+v", r)
	}
}

func TestObserveFailureAfterStartIsReportedHonestly(t *testing.T) {
	e := setup(t, map[string]string{"s.py": "x"})
	cl := &kubetest.Cluster{FailObserve: errors.New("watch refused")}
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": cl}
	p, _ := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	l, _ := e.c.Launch(context.Background(), p, LaunchOptions{})
	r := l.Collect().Runs[0]
	if r.Phase != PhaseError || !strings.Contains(r.Reason, "will end by itself within its lease") {
		t.Errorf("the run started and cannot be observed; say it will still expire: %+v", r)
	}
}
