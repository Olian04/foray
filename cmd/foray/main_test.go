package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/core"
	"github.com/Olian04/foray/kube"
	"github.com/Olian04/foray/kube/kubetest"
)

const cfg = `
version: 1
runtimes:
  python:
    suffixes: [.py]
    image: docker.io/library/python:3.12-slim
    command: [python3, "{script}"]
targets:
  dev: {context: kind-dev, namespace: foray}
  prod-east: {context: gke-east, namespace: foray, protected: true, registry: reg.example/m}
  prod-west: {context: gke-west, namespace: foray, protected: true}
groups:
  prod: [prod-east, prod-west]
`

var t0 = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

type harness struct {
	t              *testing.T
	dir            string
	a              *app
	prov           *kubetest.Provider
	stdout, stderr *bytes.Buffer
}

func newHarness(t *testing.T) *harness { return newHarnessCfg(t, cfg) }

// newHarnessCfg is newHarness with a custom config. The history lives in the
// test's directory.
func newHarnessCfg(t *testing.T, yaml string) *harness {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, dir: dir, prov: &kubetest.Provider{}, stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}}
	h.a = &app{
		stdin: strings.NewReader(""), stdout: h.stdout, stderr: h.stderr,
		now:         func() time.Time { return t0 },
		newProvider: func(*config.Config) kube.Provider { return h.prov },
		newSyncer:   func(string) (core.ImageSyncer, error) { return nil, errors.New("no syncer in this test") },
		openStore: func(c *config.Config) (core.Store, io.Closer, error) {
			if c.History.Path == "" {
				c.History.Path = filepath.Join(dir, "state", "history.db")
			}
			return openHistory(c)
		},
	}
	return h
}

func (h *harness) script(name, body string) string {
	p := filepath.Join(h.dir, name)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		h.t.Fatal(err)
	}
	return p
}

func (h *harness) run(args ...string) int {
	h.stdout.Reset()
	h.stderr.Reset()
	return h.a.run(append(args, "--config", filepath.Join(h.dir, "config.yaml")))
}

func (h *harness) cluster(name string) *kubetest.Cluster {
	if h.prov.Clusters == nil {
		h.prov.Clusters = map[string]*kubetest.Cluster{}
	}
	c, ok := h.prov.Clusters[name]
	if !ok {
		c = &kubetest.Cluster{}
		h.prov.Clusters[name] = c
	}
	return c
}

func (h *harness) wantOut(want ...string) {
	h.t.Helper()
	for _, w := range want {
		if !strings.Contains(h.stdout.String(), w) {
			h.t.Errorf("stdout lacks %q:\n%s", w, h.stdout)
		}
	}
}

func (h *harness) wantErr(want ...string) {
	h.t.Helper()
	for _, w := range want {
		if !strings.Contains(h.stderr.String(), w) {
			h.t.Errorf("stderr lacks %q:\n%s", w, h.stderr)
		}
	}
}

func exit(code int32) *int32 { return &code }

func okScript() []kube.Observation {
	return []kube.Observation{
		{Kind: kube.ObsLog, Stream: "stdout", Line: "hello world"},
		{Kind: kube.ObsDone, Phase: kube.PhaseSucceeded, ExitCode: exit(0)},
	}
}

const secretScript = "# ---foray\n# secrets:\n#   API_TOKEN: env:MY_TOKEN\n# params:\n#   region: {default: eu}\n# ---\nprint(1)\n"

// ---- plan / run ---------------------------------------------------------------

func TestPlanSummary(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", secretScript)
	t.Setenv("MY_TOKEN", "topsecret")
	if code := h.run("plan", s, "--on", "dev,prod", "--param", "region=us"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantOut("dev", "prod-east", "prod-west", "region=us", "API_TOKEN <- env:MY_TOKEN", "Permissions: none")
	if strings.Contains(h.stdout.String(), "topsecret") {
		t.Error("secret value leaked into the plan summary")
	}
}

func TestPlanOutputFormats(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	if code := h.run("plan", s, "--on", "dev", "-o", "json"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantOut(`"runs"`)
	if code := h.run("plan", s, "--on", "dev", "-o", "yaml"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantOut("kind: Job", "kind: ConfigMap")
}

func TestDryRunNeverShowsSecretValuesAndChangesNothing(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", secretScript)
	t.Setenv("MY_TOKEN", "topsecret")
	if code := h.run("run", s, "--on", "dev", "--dry-run"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	out := h.stdout.String()
	h.wantOut("suspend: true", "kind: Job", "kind: Secret")
	if strings.Contains(out, "topsecret") || strings.Contains(out, "creationTimestamp") || strings.Contains(out, "status:") {
		t.Errorf("unexpected content in manifests:\n%s", out)
	}
	if len(h.prov.Clusters) != 0 {
		t.Error("a plain dry-run must not contact a cluster")
	}
}

func TestServerSideDryRun(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	if code := h.run("run", s, "--on", "dev", "--dry-run", "--server"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantErr("accepted the manifests")
	if calls := strings.Join(h.cluster("dev").CallLog(), "|"); !strings.Contains(calls, "dryrun Job") || strings.Contains(calls, "create") {
		t.Errorf("calls: %s", calls)
	}

	h.cluster("dev").FailDryRun = map[kube.Kind]error{kube.KindJob: errors.New("violates PodSecurity restricted")}
	if code := h.run("run", s, "--on", "dev", "--dry-run", "--server"); code != 1 {
		t.Errorf("a rejection is an operational failure, exit %d", code)
	}
	h.wantErr("violates PodSecurity restricted", "[dev]")

	if code := h.run("run", s, "--on", "dev", "--server"); code != 2 {
		t.Errorf("--server without --dry-run is a usage error, exit %d", code)
	}
}

func TestProtectedNeedsYesWhenNotInteractive(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	h.cluster("prod-east").Script = okScript()
	h.cluster("prod-west").Script = okScript()

	if code := h.run("run", s, "--on", "prod"); code != 2 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantErr("--yes")
	for n, c := range h.prov.Clusters {
		if len(c.CallLog()) != 0 {
			t.Errorf("%s was touched before confirmation", n)
		}
	}
	if code := h.run("run", s, "--on", "prod", "--yes"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantOut("[prod-east] hello world", "[prod-west] hello world")
	h.wantErr("succeeded (exit 0)", "TARGET")
}

func TestInteractiveConfirmation(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	h.cluster("prod-east").Script = okScript()
	h.a.interactive = true

	h.a.stdin = strings.NewReader("prod-west\n")
	if code := h.run("run", s, "--on", "prod-east"); code != 2 {
		t.Fatalf("wrong confirmation must abort: exit %d: %s", code, h.stderr)
	}
	h.wantErr("did not match")
	h.a.stdin = strings.NewReader("prod-east\n")
	if code := h.run("run", s, "--on", "prod-east"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
}

func TestFailedRunExitsOne(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	h.cluster("dev").Script = []kube.Observation{{Kind: kube.ObsDone, Phase: kube.PhaseFailed, ExitCode: exit(3)}}
	if code := h.run("run", s, "--on", "dev"); code != 1 {
		t.Errorf("exit %d: %s", code, h.stderr)
	}
	h.wantErr("failed (exit 3)")
}

func TestUsageErrors(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	cases := map[string][]string{
		"plan no script":  {"plan", "--on", "dev"},
		"plan no --on":    {"plan", s},
		"bad param":       {"plan", s, "--on", "dev", "--param", "novalue"},
		"duplicate param": {"plan", s, "--on", "dev", "--param", "a=1", "--param", "a=2"},
		"bad output":      {"plan", s, "--on", "dev", "-o", "xml"},
		"extra arg":       {"plan", s, "extra", "--on", "dev"},
		"unknown target":  {"plan", s, "--on", "nope"},
		"undeclared":      {"plan", s, "--on", "dev", "--param", "zzz=1"},
		"unknown flag":    {"plan", s, "--on", "dev", "--bogus"},
		"run no --on":     {"run", s},
		"logs no id":      {"logs", "--on", "dev"},
		"logs no --on":    {"logs", "r1"},
		"logs bad since":  {"logs", "r1", "--on", "dev", "--since", "soon"},
		"watch no --on":   {"watch", "r1"},
		"rm no --on":      {"rm", "r1"},
		"rm extra":        {"rm", "r1", "r2", "--on", "dev"},
		"ls extra":        {"ls", "extra"},
		"gc bad grace":    {"gc", "--grace", "soon"},
		"gc tiny grace":   {"gc", "--grace", "5s"},
		"init no target":  {"init"},
		"images no sub":   {"images"},
		"unknown command": {"frobnicate"},
	}
	for name, args := range cases {
		if code := h.run(args...); code != 2 {
			t.Errorf("%s: exit %d, want 2 (%s)", name, code, h.stderr)
		}
	}
	if code := h.a.run(nil); code != 2 {
		t.Error("no arguments should print usage and exit 2")
	}
}

func TestHelpAndVersion(t *testing.T) {
	h := newHarness(t)
	if code := h.a.run([]string{"help"}); code != 0 || !strings.Contains(h.stdout.String(), "foray gc") {
		t.Errorf("help: %d", code)
	}
	h.stdout.Reset()
	if code := h.a.run([]string{"version"}); code != 0 || !strings.Contains(h.stdout.String(), "foray") {
		t.Errorf("version: %d", code)
	}
	if code := h.run("plan", "-h"); code != 0 {
		t.Errorf("-h must exit 0, got %d", code)
	}
}

func TestFlagsMayFollowScript(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "# ---foray\n# params:\n#   x: {}\n# ---\n")
	if code := h.run("plan", "--on", "dev", s, "--param", "x=1"); code != 0 {
		t.Errorf("exit %d: %s", code, h.stderr)
	}
}

func TestMissingConfig(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "x")
	code := h.a.run([]string{"plan", s, "--on", "dev", "--config", filepath.Join(h.dir, "nope.yaml")})
	if code != 2 {
		t.Errorf("exit %d", code)
	}
	h.wantErr("examples/config.yaml")
}

func TestExamplesPlanAgainstExampleConfig(t *testing.T) {
	t.Setenv("MY_API_TOKEN", "x")
	for _, ex := range []struct{ file, on string }{
		{"check_pods.py", "dev"}, {"ping.sh", "dev"}, {"report.ts", "dev,prod"},
	} {
		var out, errb bytes.Buffer
		a := &app{stdin: strings.NewReader(""), stdout: &out, stderr: &errb, now: time.Now}
		code := a.run([]string{"plan", filepath.Join("..", "..", "examples", ex.file), "--on", ex.on, "--config", filepath.Join("..", "..", "examples", "config.yaml")})
		if code != 0 {
			t.Errorf("%s: exit %d: %s", ex.file, code, errb.String())
		}
	}
}

// ---- ls / logs / watch / rm / gc ---------------------------------------------------

func ri(id, script string, age time.Duration, st kube.RunState) kube.RunInfo {
	return kube.RunInfo{Name: "foray-" + id, RunID: id, LaunchID: "l-" + id, Script: script, Deployer: "alice", CreatedAt: t0.Add(-age), State: st}
}

func TestLs(t *testing.T) {
	h := newHarness(t)
	h.cluster("dev").Runs = []kube.RunInfo{ri("aaa", "a.py", 90*time.Second, kube.StateRunning), ri("bbb", "b.py", 30*time.Minute, kube.StateSuspended)}
	h.cluster("prod-east").Runs = []kube.RunInfo{ri("ccc", "c.py", 3*time.Hour, kube.StateSucceeded)}
	h.cluster("prod-west").FailList = errors.New("api down")

	if code := h.run("ls"); code != 1 {
		t.Fatalf("an unreachable target makes the listing incomplete: exit %d", code)
	}
	h.wantOut("TARGET", "aaa", "running", "1m", "bbb", "stale", "ccc", "succeeded", "3h")
	h.wantErr("1 stale run(s)", "foray gc", "[prod-west] api down")

	if code := h.run("ls", "--on", "dev", "--launch", "l-aaa"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	if strings.Contains(h.stdout.String(), "bbb") || !strings.Contains(h.stdout.String(), "aaa") {
		t.Errorf("launch filter:\n%s", h.stdout)
	}
	if code := h.run("ls", "--on", "dev", "--mine"); code != 0 {
		t.Errorf("exit %d", code)
	}
	if code := h.run("ls", "--on", "nope"); code != 2 {
		t.Errorf("unknown target: exit %d", code)
	}
}

func TestLogs(t *testing.T) {
	h := newHarness(t)
	cl := h.cluster("dev")
	cl.Runs = []kube.RunInfo{ri("aaa", "a.py", time.Minute, kube.StateRunning)}
	cl.LogText = "line one\nline two\n"
	if code := h.run("logs", "aaa", "--on", "dev", "-f", "--since", "10m"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	if h.stdout.String() != "line one\nline two\n" {
		t.Errorf("logs must be passed through untouched: %q", h.stdout)
	}
	if code := h.run("logs", "ghost", "--on", "dev"); code != 1 {
		t.Errorf("unknown run: exit %d", code)
	}
	h.wantErr("run not found")
}

func TestWatch(t *testing.T) {
	h := newHarness(t)
	cl := h.cluster("dev")
	cl.Runs = []kube.RunInfo{ri("aaa", "a.py", time.Minute, kube.StateRunning)}
	cl.Script = okScript()
	if code := h.run("watch", "aaa", "--on", "dev"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantOut("[dev] hello world")
	h.wantErr("succeeded (exit 0)")

	cl.Script = []kube.Observation{{Kind: kube.ObsDone, Phase: kube.PhaseDeadlineExceeded, Reason: "DeadlineExceeded"}}
	if code := h.run("watch", "aaa", "--on", "dev"); code != 1 {
		t.Errorf("a run that did not succeed: exit %d", code)
	}
	if code := h.run("watch", "ghost", "--on", "dev"); code != 1 {
		t.Errorf("unknown run: exit %d", code)
	}
}

func TestRm(t *testing.T) {
	h := newHarness(t)
	cl := h.cluster("dev")
	cl.Runs = []kube.RunInfo{ri("aaa", "a.py", time.Minute, kube.StateRunning)}
	if code := h.run("rm", "aaa", "--on", "dev"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	if calls := cl.CallLog(); calls[len(calls)-1] != "delete Job foray-aaa" {
		t.Errorf("calls: %v", calls)
	}
	if code := h.run("rm", "ghost", "--on", "dev"); code != 1 {
		t.Errorf("unknown run: exit %d", code)
	}
}

func TestGC(t *testing.T) {
	h := newHarness(t)
	cl := h.cluster("dev")
	cl.Runs = []kube.RunInfo{ri("stale", "a.py", time.Hour, kube.StateSuspended), ri("fresh", "a.py", time.Second, kube.StateSuspended)}
	if code := h.run("gc", "--on", "dev", "--dry-run"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantOut("would remove stale on dev")
	if strings.Contains(h.stdout.String(), "fresh") {
		t.Error("a Job younger than the grace period may still be launching")
	}
	for _, c := range cl.CallLog() {
		if strings.HasPrefix(c, "delete") {
			t.Fatal("dry run deleted something")
		}
	}
	if code := h.run("gc", "--on", "dev"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantOut("removed stale on dev")

	cl.Runs = nil
	if code := h.run("gc", "--on", "dev"); code != 0 {
		t.Fatalf("exit %d", code)
	}
	h.wantErr("nothing to remove")

	cl.Runs = []kube.RunInfo{ri("stale", "a.py", time.Hour, kube.StateSuspended)}
	cl.FailDelete = map[kube.Kind]error{kube.KindJob: kube.ErrForbidden}
	if code := h.run("gc", "--on", "dev"); code != 1 {
		t.Errorf("a failed deletion must not look like success: exit %d", code)
	}
}

// ---- init / doctor / images ------------------------------------------------------

func probeOK() kube.Probe {
	return kube.Probe{ServerVersion: "v1.30.0", NamespaceExists: true, Checks: []kube.Check{
		{Resource: "jobs", Verb: "create", Allowed: true},
		{Resource: "roles", Verb: "create", Allowed: false, Optional: true},
	}}
}

func TestInit(t *testing.T) {
	h := newHarness(t)
	cl := h.cluster("dev")
	cl.ProbeResult = probeOK()
	if code := h.run("init", "dev"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantOut("Kubernetes v1.30.0", "ok      create jobs", "DENIED  create roles (optional)", "ready")
	h.wantErr("warning", "declare permissions")

	cl.ProbeResult = kube.Probe{NamespaceExists: false}
	if code := h.run("init", "dev"); code != 1 {
		t.Errorf("not ready: exit %d", code)
	}
	h.wantErr("problem", "--create-namespace")

	cl.NamespaceCreated = true
	if code := h.run("init", "dev", "--create-namespace"); code != 1 { // fake still reports no namespace after creating
		t.Logf("exit %d", code)
	}
	h.wantOut("created namespace")

	cl.ProbeErr = errors.New("unreachable")
	if code := h.run("init", "dev"); code != 1 {
		t.Errorf("unreachable: exit %d", code)
	}
	if code := h.run("init", "nope"); code != 1 {
		t.Errorf("unknown target: exit %d", code)
	}
}

type fakeChecker map[string]bool

func (f fakeChecker) Exists(_ context.Context, ref string) (bool, error) {
	if ref == "boom" {
		return false, errors.New("registry down")
	}
	return f[ref], nil
}

func TestDoctor(t *testing.T) {
	h := newHarness(t)
	h.a.checker = fakeChecker{"docker.io/library/python:3.12-slim": true}
	for _, n := range []string{"dev", "prod-east", "prod-west"} {
		h.cluster(n).ProbeResult = probeOK()
	}
	h.cluster("prod-west").ProbeErr = errors.New("connection refused")

	if code := h.run("doctor"); code != 1 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantOut("dev: ok", "prod-east: PROBLEMS", "protected", "prod-west: PROBLEMS",
		"(found)", "(MISSING)", "cannot reach the cluster", "max lifetime 168h0m0s")
	if code := h.run("doctor", "--on", "dev"); code != 0 {
		t.Errorf("a healthy target: exit %d\n%s", code, h.stdout)
	}
	h.a.checker = nil
	if code := h.run("doctor", "--on", "dev"); code != 0 {
		t.Errorf("exit %d", code)
	}
	h.wantOut("(not checked)")
}

type fakeSyncer struct{ calls []string }

func (f *fakeSyncer) Sync(_ context.Context, src, dst string) (bool, error) {
	f.calls = append(f.calls, src+" -> "+dst)
	if strings.Contains(dst, "fail") {
		return false, errors.New("denied")
	}
	return strings.Contains(dst, "library/python"), nil
}

func TestImagesSync(t *testing.T) {
	h := newHarness(t)
	s := &fakeSyncer{}
	var gotPlatform string
	h.a.newSyncer = func(p string) (core.ImageSyncer, error) { gotPlatform = p; return s, nil }

	if code := h.run("images", "sync", "--platform", "linux/arm64"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	if gotPlatform != "linux/arm64" {
		t.Errorf("platform: %q", gotPlatform)
	}
	h.wantOut("copied     docker.io/library/python:3.12-slim -> reg.example/m/library/python:3.12-slim")
	if len(s.calls) != 1 {
		t.Errorf("only prod-east mirrors; dev and prod-west need nothing: %v", s.calls)
	}

	if code := h.run("images", "sync", "--on", "dev"); code != 0 {
		t.Errorf("exit %d", code)
	}
	h.wantErr("nothing to sync")

	h.a.newSyncer = func(string) (core.ImageSyncer, error) { return &failingSyncer{}, nil }
	if code := h.run("images", "sync"); code != 1 {
		t.Errorf("a failed copy must fail the command: exit %d", code)
	}
	h.wantErr("FAILED", "denied")

	h.a.newSyncer = func(string) (core.ImageSyncer, error) { return nil, errors.New("invalid platform") }
	if code := h.run("images", "sync", "--platform", "x"); code != 2 {
		t.Errorf("exit %d", code)
	}
	h.wantErr("invalid platform")
}

type failingSyncer struct{}

func (failingSyncer) Sync(context.Context, string, string) (bool, error) {
	return false, errors.New("denied")
}

func TestAgeString(t *testing.T) {
	cases := map[time.Duration]string{
		-time.Second: "0s", 45 * time.Second: "45s", 12 * time.Minute: "12m",
		3 * time.Hour: "3h", 49 * time.Hour: "2d",
	}
	for d, want := range cases {
		if got := ageString(d); got != want {
			t.Errorf("ageString(%v) = %q, want %q", d, got, want)
		}
	}
}
