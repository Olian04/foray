package config

import (
	"strings"
	"testing"
	"time"
)

const good = `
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
  deno:
    image: docker.io/denoland/deno:2
    command: [deno, run, "{script}"]
  node:
    suffixes: [.js, .ts]
    image: docker.io/library/node:22
    command: [node, "{script}"]
  bun:
    suffixes: [.ts]
    image: docker.io/oven/bun:1
    command: [bun, "{script}"]
targets:
  dev:
    context: kind-dev
    namespace: foray
  prod-east:
    context: gke_prod_east
    namespace: foray
    protected: true
    max_lifetime: 24h
    registry: registry.acme.example/mirror
  prod-west:
    context: gke_prod_west
    namespace: foray
    images:
      python: registry.acme.example/tools/python:3.12
groups:
  prod: [prod-east, prod-west]
`

func mustParse(t *testing.T, s string) *Config {
	t.Helper()
	c, err := Parse([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestResolveTargets(t *testing.T) {
	c := mustParse(t, good)
	ts, err := c.ResolveTargets([]string{"dev", "prod", "prod-east"})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, x := range ts {
		names = append(names, x.Name)
	}
	if got := strings.Join(names, ","); got != "dev,prod-east,prod-west" {
		t.Errorf("got %s", got)
	}
	if _, err := c.ResolveTargets([]string{"nope"}); err == nil {
		t.Error("unknown target should fail")
	}
	if _, err := c.ResolveTargets(nil); err == nil {
		t.Error("no targets should fail")
	}
}

func TestRuntimeForSuffix(t *testing.T) {
	c := mustParse(t, good)
	if r, err := c.RuntimeForSuffix(".py"); err != nil || r != "python" {
		t.Errorf("%q %v", r, err)
	}
	if _, err := c.RuntimeForSuffix(".ts"); err == nil || !strings.Contains(err.Error(), "several") {
		t.Errorf("ambiguous suffix: %v", err)
	}
	if _, err := c.RuntimeForSuffix(".rb"); err == nil {
		t.Error("unclaimed suffix should fail")
	}
	if _, err := c.RuntimeForSuffix(""); err == nil {
		t.Error("empty suffix should fail")
	}
}

func TestImageFor(t *testing.T) {
	c := mustParse(t, good)
	cases := []struct{ target, runtime, want string }{
		{"dev", "python", "docker.io/library/python:3.12-slim"},
		{"prod-east", "python", "registry.acme.example/mirror/library/python:3.12-slim"},
		{"prod-east", "deno", "registry.acme.example/mirror/denoland/deno:2"},
		{"prod-west", "python", "registry.acme.example/tools/python:3.12"},
		{"prod-west", "bash", "docker.io/library/bash:5"},
	}
	for _, tc := range cases {
		got, err := c.ImageFor(c.Targets[tc.target], tc.runtime)
		if err != nil || got != tc.want {
			t.Errorf("%s/%s = %q, %v; want %q", tc.target, tc.runtime, got, err, tc.want)
		}
	}
}

func TestMirrorImage(t *testing.T) {
	cases := map[string]string{
		"python:3.12":                   "r.io/m/library/python:3.12",
		"docker.io/library/python:3.12": "r.io/m/library/python:3.12",
		"ghcr.io/org/tool@sha256:abc":   "r.io/m/org/tool@sha256:abc",
		"org/tool:1":                    "r.io/m/org/tool:1",
		"localhost:5000/tool:1":         "r.io/m/tool:1",
	}
	for in, want := range cases {
		if got := MirrorImage("r.io/m/", in); got != want {
			t.Errorf("MirrorImage(%q) = %q; want %q", in, got, want)
		}
	}
}

func TestLifetimeCap(t *testing.T) {
	c := mustParse(t, good)
	if got := c.LifetimeCap(c.Targets["dev"]); got != 7*24*time.Hour {
		t.Errorf("dev cap %v", got)
	}
	if got := c.LifetimeCap(c.Targets["prod-east"]); got != 24*time.Hour {
		t.Errorf("prod-east cap %v", got)
	}
	c2 := mustParse(t, strings.Replace(good, "version: 1", "version: 1\nmax_lifetime: 2h", 1))
	if got := c2.LifetimeCap(c2.Targets["prod-east"]); got != 2*time.Hour {
		t.Errorf("global cap should win when lower, got %v", got)
	}
}

func TestValidate(t *testing.T) {
	bad := map[string]string{
		"version":        strings.Replace(good, "version: 1", "version: 2", 1),
		"ceiling":        strings.Replace(good, "max_lifetime: 24h", "max_lifetime: 8d", 1),
		"unknown group":  strings.Replace(good, "[prod-east, prod-west]", "[prod-east, nope]", 1),
		"no placeholder": strings.Replace(good, `[bash, "{script}"]`, `[bash]`, 1),
		"unknown field":  good + "\nbogus: 1\n",
		"group clash":    strings.Replace(good, "groups:\n  prod:", "groups:\n  dev:", 1),
		"bad suffix":     strings.Replace(good, "[.sh]", "[sh]", 1),
		"image override": strings.Replace(good, "python: registry.acme.example", "perl: registry.acme.example", 1),
	}
	for name, s := range bad {
		if _, err := Parse([]byte(s)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestHistoryDefaults(t *testing.T) {
	c, err := Parse([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	h := c.History
	if !h.On() || h.KeepFor() != DefaultRetention || h.LogCap() != DefaultMaxLogBytes {
		t.Errorf("defaults: on=%v keep=%s cap=%d", h.On(), h.KeepFor(), h.LogCap())
	}
}

func TestHistoryConfigured(t *testing.T) {
	c, err := Parse([]byte(good + "history:\n  enabled: false\n  path: /x/h.db\n  retention: 0s\n  max_log_bytes: 1024\n"))
	if err != nil {
		t.Fatal(err)
	}
	h := c.History
	if h.On() {
		t.Error("enabled: false must disable history")
	}
	if h.KeepFor() != 0 {
		t.Errorf("retention 0s means forever, got %s", h.KeepFor())
	}
	if h.LogCap() != 1024 {
		t.Errorf("cap = %d", h.LogCap())
	}
	if p, err := h.DBPath(); err != nil || p != "/x/h.db" {
		t.Errorf("path = %q, %v", p, err)
	}
}

func TestHistoryRejectsBadValues(t *testing.T) {
	if _, err := Parse([]byte(good + "history:\n  max_log_bytes: -1\n")); err == nil {
		t.Error("a negative log cap must be rejected")
	}
	if _, err := Parse([]byte(good + "history:\n  retnetion: 1d\n")); err == nil {
		t.Error("unknown history fields must be rejected")
	}
}

func TestDefaultHistoryPath(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", "/state")
	if p, err := DefaultHistoryPath(); err != nil || p != "/state/foray/history.db" {
		t.Errorf("got %q, %v", p, err)
	}
	t.Setenv("XDG_STATE_HOME", "")
	t.Setenv("HOME", "/home/u")
	if p, err := DefaultHistoryPath(); err != nil || p != "/home/u/.local/state/foray/history.db" {
		t.Errorf("got %q, %v", p, err)
	}
}
