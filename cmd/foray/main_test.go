package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
  prod-east: {context: gke-east, namespace: foray, protected: true}
  prod-west: {context: gke-west, namespace: foray, protected: true}
groups:
  prod: [prod-east, prod-west]
`

type harness struct {
	t              *testing.T
	dir            string
	a              *app
	stdout, stderr *bytes.Buffer
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, dir: dir, stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}}
	h.a = &app{stdin: strings.NewReader(""), stdout: h.stdout, stderr: h.stderr}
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

const secretScript = "# ---foray\n# secrets:\n#   API_TOKEN: env:MY_TOKEN\n# params:\n#   region: {default: eu}\n# ---\nprint(1)\n"

func okScript() []kube.Observation {
	zero := int32(0)
	return []kube.Observation{
		{Kind: kube.ObsLog, Stream: "stdout", Line: "hello world"},
		{Kind: kube.ObsDone, Phase: kube.PhaseSucceeded, ExitCode: &zero},
	}
}

func TestPlanSummary(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", secretScript)
	t.Setenv("MY_TOKEN", "topsecret")
	if code := h.run("plan", s, "--on", "dev,prod", "--param", "region=us"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	out := h.stdout.String()
	for _, want := range []string{"dev", "prod-east", "prod-west", "region=us", "API_TOKEN <- env:MY_TOKEN", "Permissions: none"} {
		if !strings.Contains(out, want) {
			t.Errorf("summary lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "topsecret") {
		t.Error("secret value leaked into the plan summary")
	}
}

func TestDryRunNeverShowsSecretValuesAndChangesNothing(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", secretScript)
	t.Setenv("MY_TOKEN", "topsecret")
	prov := &kubetest.Provider{}
	h.a.provider = prov
	if code := h.run("run", s, "--on", "dev", "--dry-run"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	out := h.stdout.String()
	if !strings.Contains(out, "suspend: true") || !strings.Contains(out, "kind: Job") || !strings.Contains(out, "kind: Secret") {
		t.Errorf("manifests missing:\n%s", out)
	}
	if strings.Contains(out, "topsecret") || strings.Contains(out, "creationTimestamp") || strings.Contains(out, "status:") {
		t.Errorf("unexpected content in manifests:\n%s", out)
	}
	if len(prov.Clusters) != 0 {
		t.Error("dry-run must not contact a cluster")
	}
}

func TestPlanOutputJSON(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	if code := h.run("plan", s, "--on", "dev", "-o", "json"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	if !strings.Contains(h.stdout.String(), `"runs"`) {
		t.Errorf("not a plan: %s", h.stdout)
	}
}

func TestRunWithoutAdapter(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	if code := h.run("run", s, "--on", "dev"); code != 2 || !strings.Contains(h.stderr.String(), "no cluster adapter") {
		t.Errorf("exit %d: %s", code, h.stderr)
	}
}

func TestProtectedNeedsYesWhenNotInteractive(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	prov := &kubetest.Provider{Clusters: map[string]*kubetest.Cluster{
		"prod-east": {Script: okScript()}, "prod-west": {Script: okScript()},
	}}
	h.a.provider = prov

	if code := h.run("run", s, "--on", "prod"); code != 2 || !strings.Contains(h.stderr.String(), "--yes") {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	for n, c := range prov.Clusters {
		if len(c.CallLog()) != 0 {
			t.Errorf("%s was touched before confirmation", n)
		}
	}

	if code := h.run("run", s, "--on", "prod", "--yes"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	if !strings.Contains(h.stdout.String(), "[prod-east] hello world") || !strings.Contains(h.stdout.String(), "[prod-west] hello world") {
		t.Errorf("logs are not prefixed per target:\n%s", h.stdout)
	}
	if !strings.Contains(h.stderr.String(), "succeeded (exit 0)") || !strings.Contains(h.stderr.String(), "TARGET") {
		t.Errorf("missing status or summary:\n%s", h.stderr)
	}
}

func TestInteractiveConfirmation(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	h.a.provider = &kubetest.Provider{Clusters: map[string]*kubetest.Cluster{"prod-east": {Script: okScript()}}}
	h.a.interactive = true

	h.a.stdin = strings.NewReader("prod-west\n")
	if code := h.run("run", s, "--on", "prod-east"); code != 2 || !strings.Contains(h.stderr.String(), "did not match") {
		t.Fatalf("wrong confirmation must abort: exit %d: %s", code, h.stderr)
	}
	h.a.stdin = strings.NewReader("prod-east\n")
	if code := h.run("run", s, "--on", "prod-east"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
}

func TestFailedRunExitsOne(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	three := int32(3)
	h.a.provider = &kubetest.Provider{Clusters: map[string]*kubetest.Cluster{
		"dev": {Script: []kube.Observation{{Kind: kube.ObsDone, Phase: kube.PhaseFailed, ExitCode: &three}}},
	}}
	if code := h.run("run", s, "--on", "dev"); code != 1 {
		t.Errorf("exit %d: %s", code, h.stderr)
	}
}

func TestUsageErrors(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	cases := map[string][]string{
		"no script":       {"plan", "--on", "dev"},
		"no --on":         {"plan", s},
		"bad param":       {"plan", s, "--on", "dev", "--param", "novalue"},
		"duplicate param": {"plan", s, "--on", "dev", "--param", "a=1", "--param", "a=2"},
		"bad output":      {"plan", s, "--on", "dev", "-o", "xml"},
		"extra arg":       {"plan", s, "extra", "--on", "dev"},
		"unknown target":  {"plan", s, "--on", "nope"},
		"undeclared":      {"plan", s, "--on", "dev", "--param", "zzz=1"},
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
	if code != 2 || !strings.Contains(h.stderr.String(), "examples/config.yaml") {
		t.Errorf("exit %d: %s", code, h.stderr)
	}
}

func TestExamplesPlanAgainstExampleConfig(t *testing.T) {
	t.Setenv("MY_API_TOKEN", "x")
	for _, ex := range []struct{ file, on string }{
		{"check_pods.py", "dev"}, {"ping.sh", "dev"}, {"report.ts", "dev,prod"},
	} {
		var out, errb bytes.Buffer
		a := &app{stdin: strings.NewReader(""), stdout: &out, stderr: &errb}
		code := a.run([]string{"plan", filepath.Join("..", "..", "examples", ex.file), "--on", ex.on, "--config", filepath.Join("..", "..", "examples", "config.yaml")})
		if code != 0 {
			t.Errorf("%s: exit %d: %s", ex.file, code, errb.String())
		}
	}
}
