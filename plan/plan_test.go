package plan

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/Olian04/foray/config"
)

const cfgYAML = `
version: 1
runtimes:
  python:
    suffixes: [.py]
    image: docker.io/library/python:3.12-slim
    command: [python3, "{script}"]
  deno:
    image: docker.io/denoland/deno:2
    command: [deno, run, "{script}"]
  node:
    suffixes: [.ts]
    image: node
    command: [node, "{script}"]
  bun:
    suffixes: [.ts]
    image: bun
    command: [bun, "{script}"]
targets:
  dev: {context: kind-dev, namespace: foray}
  prod-east: {context: gke-east, namespace: foray, protected: true, max_lifetime: 24h, registry: reg.example/m}
  prod-west: {context: gke-west, namespace: foray, protected: true}
groups:
  prod: [prod-east, prod-west]
`

func testCfg(t *testing.T) *config.Config {
	t.Helper()
	c, err := config.Parse([]byte(cfgYAML))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func seqIDs() func() string {
	n := 0
	return func() string { n++; return fmt.Sprintf("id%d", n) }
}

func opts() Options {
	return Options{
		NewID:     seqIDs(),
		Deployer:  "alice",
		LookupEnv: func(k string) (string, bool) { return "v", k == "MY_TOKEN" },
		Stat:      func(string) error { return nil },
	}
}

func problems(err error) string {
	var pe *Error
	if !errors.As(err, &pe) {
		return fmt.Sprint(err)
	}
	var out []string
	for _, p := range pe.Problems {
		out = append(out, p.Target+"|"+p.Msg)
	}
	return strings.Join(out, "\n")
}

func TestBuildBasic(t *testing.T) {
	src := "#!/usr/bin/env python3\n# ---foray\n# deadline: 5m\n# params:\n#   namespace: {default: default}\n# ---\nprint(1)\n"
	p, err := Build(testCfg(t), Request{ScriptName: "check.py", Source: []byte(src), Targets: []string{"dev", "prod"}, Params: map[string]string{"namespace": "kube-system"}}, opts())
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Runs) != 3 {
		t.Fatalf("runs: %d", len(p.Runs))
	}
	dev, east := p.Runs[0], p.Runs[1]
	if dev.RequiresConfirmation || !east.RequiresConfirmation {
		t.Error("only protected targets require confirmation")
	}
	if dev.Runtime != "python" || dev.Image != "docker.io/library/python:3.12-slim" {
		t.Errorf("dev: %s %s", dev.Runtime, dev.Image)
	}
	if east.Image != "reg.example/m/library/python:3.12-slim" {
		t.Errorf("mirror: %s", east.Image)
	}
	if dev.Params["namespace"] != "kube-system" {
		t.Errorf("params: %v", dev.Params)
	}
	if dev.Deadline.Std().Minutes() != 5 || dev.TTL.Std().Hours() != 1 {
		t.Errorf("lifetimes: %v %v", dev.Deadline, dev.TTL)
	}
	if p.LaunchID == "" || dev.RunID == east.RunID {
		t.Errorf("ids: %s %s %s", p.LaunchID, dev.RunID, east.RunID)
	}
	// The plan must serialize: front-ends and --dry-run depend on it.
	if _, err := json.Marshal(p); err != nil {
		t.Fatal(err)
	}
}

func TestManifestsJob(t *testing.T) {
	p, err := Build(testCfg(t), Request{ScriptName: "a b.py", Source: []byte("x"), Targets: []string{"dev"}}, opts())
	if err != nil {
		t.Fatal(err)
	}
	m := p.Runs[0].Manifests
	job := m.Job
	if job.Spec.Suspend == nil || !*job.Spec.Suspend {
		t.Error("job must be created suspended")
	}
	if *job.Spec.BackoffLimit != 0 || *job.Spec.ActiveDeadlineSeconds != 600 || *job.Spec.TTLSecondsAfterFinished != 3600 {
		t.Errorf("lease fields: %d %d %d", *job.Spec.BackoffLimit, *job.Spec.ActiveDeadlineSeconds, *job.Spec.TTLSecondsAfterFinished)
	}
	pod := job.Spec.Template.Spec
	if *pod.AutomountServiceAccountToken || pod.ServiceAccountName != "" {
		t.Error("no permissions declared, so no API token and no ServiceAccount")
	}
	if m.ServiceAccount != nil || m.Role != nil || m.RoleBinding != nil || m.Secret != nil {
		t.Error("no RBAC or Secret objects expected")
	}
	c := pod.Containers[0]
	sc := c.SecurityContext
	if !*pod.SecurityContext.RunAsNonRoot || !*sc.ReadOnlyRootFilesystem || *sc.AllowPrivilegeEscalation || sc.Capabilities.Drop[0] != "ALL" {
		t.Error("pod must meet the restricted profile")
	}
	if pod.SecurityContext.SeccompProfile.Type != "RuntimeDefault" {
		t.Error("seccomp must be RuntimeDefault")
	}
	if got := strings.Join(c.Command, " "); got != "python3 /foray/a_b.py" {
		t.Errorf("command: %s", got)
	}
	if _, ok := m.ConfigMap.Data["a_b.py"]; !ok {
		t.Errorf("configmap keys: %v", m.ConfigMap.Data)
	}
	// Every object carries the same discovery labels; none carries an owner yet.
	for _, l := range []map[string]string{job.Labels, m.ConfigMap.Labels, job.Spec.Template.Labels} {
		if l[LabelRunID] != p.Runs[0].RunID || l[LabelLaunchID] != p.LaunchID || l[LabelManagedBy] != "foray" {
			t.Errorf("labels: %v", l)
		}
	}
	if len(m.ConfigMap.OwnerReferences) != 0 {
		t.Error("owner references are set at launch, not plan time")
	}
	if job.Annotations[AnnotationDeploy] != "alice" {
		t.Errorf("annotations: %v", job.Annotations)
	}
}

func TestPermissionsAndSecrets(t *testing.T) {
	src := "# ---foray\n# secrets:\n#   API_TOKEN: env:MY_TOKEN\n# permissions:\n#   - apiGroups: [\"\"]\n#     resources: [pods]\n#     verbs: [get]\n# ---\nx\n"
	p, err := Build(testCfg(t), Request{ScriptName: "s.py", Source: []byte(src), Targets: []string{"dev"}}, opts())
	if err != nil {
		t.Fatal(err)
	}
	r := p.Runs[0]
	m := r.Manifests
	pod := m.Job.Spec.Template.Spec
	if !*pod.AutomountServiceAccountToken || pod.ServiceAccountName != ObjectName(r.RunID) {
		t.Error("declared permissions need a token and a per-run ServiceAccount")
	}
	if m.Role == nil || m.RoleBinding == nil || m.ServiceAccount == nil || len(m.Role.Rules) != 1 {
		t.Fatal("expected ServiceAccount, Role and RoleBinding")
	}
	if m.Secret == nil || len(m.Secret.Data)+len(m.Secret.StringData) != 0 {
		t.Error("the planned Secret must carry no values")
	}
	var ref *struct{ name, key string }
	for _, e := range pod.Containers[0].Env {
		if e.Name == "API_TOKEN" && e.ValueFrom != nil {
			ref = &struct{ name, key string }{e.ValueFrom.SecretKeyRef.Name, e.ValueFrom.SecretKeyRef.Key}
		}
	}
	if ref == nil || ref.name != ObjectName(r.RunID) || ref.key != "API_TOKEN" {
		t.Errorf("secret env wiring: %+v", ref)
	}
}

func TestProblems(t *testing.T) {
	cases := []struct {
		name, script, file string
		targets            []string
		params             map[string]string
		want               string
	}{
		{"ambiguous suffix", "x", "a.ts", []string{"dev"}, nil, "several runtimes"},
		{"no suffix", "x", "script", []string{"dev"}, nil, "no file suffix"},
		{"unknown runtime", "# ---foray\n# runtime: perl\n# ---\n", "a.py", []string{"dev"}, nil, `unknown runtime "perl"`},
		{"unknown target", "x", "a.py", []string{"nope"}, nil, "unknown target"},
		{"undeclared param", "x", "a.py", []string{"dev"}, map[string]string{"zzz": "1"}, "not declared"},
		{"required param", "# ---foray\n# params:\n#   region: {}\n# ---\n", "a.py", []string{"dev"}, nil, "required"},
		{"missing secret", "# ---foray\n# secrets:\n#   A: env:NOPE\n# ---\n", "a.py", []string{"dev"}, nil, "not set locally"},
		{"bad secret source", "# ---foray\n# secrets:\n#   A: vault:x\n# ---\n", "a.py", []string{"dev"}, nil, "unknown source kind"},
		{"reserved secret name", "# ---foray\n# secrets:\n#   FORAY_X: env:MY_TOKEN\n# ---\n", "a.py", []string{"dev"}, nil, "FORAY_"},
		{"cap", "# ---foray\n# deadline: 20h\n# ttl: 6h\n# ---\n", "a.py", []string{"dev", "prod-east"}, nil, "prod-east|deadline"},
		{"non-resource urls", "# ---foray\n# permissions:\n#   - nonResourceURLs: [/healthz]\n#     verbs: [get]\n# ---\n", "a.py", []string{"dev"}, nil, "nonResourceURLs"},
		{"bad header", "# ---foray\n# bogus: 1\n# ---\n", "a.py", []string{"dev"}, nil, "bogus"},
	}
	for _, tc := range cases {
		_, err := Build(testCfg(t), Request{ScriptName: tc.file, Source: []byte(tc.script), Targets: tc.targets, Params: tc.params}, opts())
		if err == nil || !strings.Contains(problems(err), tc.want) {
			t.Errorf("%s: got %v; want it to mention %q", tc.name, err, tc.want)
		}
	}
}

func TestCapOnlyFailsTheTargetThatExceedsIt(t *testing.T) {
	src := "# ---foray\n# deadline: 20h\n# ttl: 6h\n# ---\n"
	_, err := Build(testCfg(t), Request{ScriptName: "a.py", Source: []byte(src), Targets: []string{"dev", "prod-east"}}, opts())
	got := problems(err)
	if strings.Contains(got, "dev|") || !strings.Contains(got, "prod-east|") {
		t.Errorf("problems: %s", got)
	}
}

func TestAllProblemsReportedTogether(t *testing.T) {
	src := "# ---foray\n# params:\n#   a: {}\n#   b: {}\n# ---\n"
	_, err := Build(testCfg(t), Request{ScriptName: "a.py", Source: []byte(src), Targets: []string{"dev"}}, opts())
	var pe *Error
	if !errors.As(err, &pe) || len(pe.Problems) != 2 {
		t.Errorf("want 2 problems, got %v", err)
	}
}

func TestScriptTooLarge(t *testing.T) {
	_, err := Build(testCfg(t), Request{ScriptName: "a.py", Source: make([]byte, MaxScriptBytes+1), Targets: []string{"dev"}}, opts())
	if err == nil || !strings.Contains(problems(err), "limit") {
		t.Errorf("got %v", err)
	}
}

func TestBinarySourceUsesBinaryData(t *testing.T) {
	p, err := Build(testCfg(t), Request{ScriptName: "a.py", Source: []byte{0xff, 0xfe, 0x00}, Targets: []string{"dev"}}, opts())
	if err != nil {
		t.Fatal(err)
	}
	cm := p.Runs[0].Manifests.ConfigMap
	if len(cm.Data) != 0 || len(cm.BinaryData["a.py"]) != 3 {
		t.Errorf("data=%v binary=%v", cm.Data, cm.BinaryData)
	}
}

func TestExplicitRuntimeOverridesAmbiguousSuffix(t *testing.T) {
	src := "// ---foray\n// runtime: deno\n// ---\n"
	p, err := Build(testCfg(t), Request{ScriptName: "a.ts", Source: []byte(src), Targets: []string{"dev"}}, opts())
	if err != nil || p.Runs[0].Runtime != "deno" {
		t.Fatalf("%v %v", p, err)
	}
}
