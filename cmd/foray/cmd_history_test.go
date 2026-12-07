package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Olian04/foray/kube"
)

// launched runs a script on dev and returns the run id from the history.
func launched(t *testing.T, h *harness, body string, obs []kube.Observation) string {
	t.Helper()
	h.cluster("dev").Script = obs
	s := h.script("check.py", body)
	if code := h.run("run", s, "--on", "dev"); code != 0 && code != 1 {
		t.Fatalf("run: exit %d: %s", code, h.stderr)
	}
	if code := h.run("history", "-n", "1"); code != 0 {
		t.Fatalf("history: exit %d: %s", code, h.stderr)
	}
	lines := strings.Split(strings.TrimSpace(h.stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("history has %d lines, want header + 1:\n%s", len(lines), h.stdout)
	}
	return strings.Fields(lines[1])[0]
}

func TestRunIsRecordedAndReadableAfterwards(t *testing.T) {
	h := newHarness(t)
	id := launched(t, h, "print('hello')\n", okScript())

	h.wantOut("RUN", "dev", "check.py", "succeeded")
	if code := h.run("show", id); code != 0 {
		t.Fatalf("show: exit %d: %s", code, h.stderr)
	}
	h.wantOut("run:        "+id, "dev (context kind-dev, namespace foray)", "check.py (sha256 ", "succeeded", "exit code:  0")

	if code := h.run("show", id, "--logs"); code != 0 {
		t.Fatalf("show --logs: exit %d: %s", code, h.stderr)
	}
	if h.stdout.String() != "hello world\n" {
		t.Errorf("recorded logs = %q", h.stdout)
	}
	if code := h.run("show", id, "--script"); code != 0 {
		t.Fatalf("show --script: exit %d: %s", code, h.stderr)
	}
	if h.stdout.String() != "print('hello')\n" {
		t.Errorf("recorded script = %q, want it byte for byte", h.stdout)
	}
}

func TestHistoryRecordsFailures(t *testing.T) {
	h := newHarness(t)
	id := launched(t, h, "print(1)\n", []kube.Observation{
		{Kind: kube.ObsDone, Phase: kube.PhaseFailed, ExitCode: exit(7), Result: "bad input"},
	})
	h.run("history", "--phase", "failed")
	h.wantOut(id, "failed", "7")
	h.run("history", "--phase", "succeeded")
	if strings.Contains(h.stdout.String(), id) {
		t.Errorf("a failed run listed under --phase succeeded:\n%s", h.stdout)
	}
	h.run("show", id)
	h.wantOut("message:    bad input")
}

func TestHistoryFilters(t *testing.T) {
	h := newHarness(t)
	id := launched(t, h, "print(1)\n", okScript())
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{"--on", "dev"}, true},
		{[]string{"--on", "prod-east"}, false},
		{[]string{"--script", "check.py"}, true},
		{[]string{"--script", "other.py"}, false},
	} {
		if code := h.run(append([]string{"history"}, tc.args...)...); code != 0 {
			t.Fatalf("%v: exit %d", tc.args, code)
		}
		if got := strings.Contains(h.stdout.String(), id); got != tc.want {
			t.Errorf("%v: listed=%v, want %v", tc.args, got, tc.want)
		}
	}
	if code := h.run("history", "-n", "0"); code != 2 {
		t.Errorf("-n 0: exit %d, want 2", code)
	}
}

func TestLogsFallBackToHistoryAfterTheJobExpires(t *testing.T) {
	h := newHarness(t)
	id := launched(t, h, "print(1)\n", okScript())
	// The cluster no longer knows the run (its ttl passed).
	h.cluster("dev").Runs = nil

	if code := h.run("logs", id, "--on", "dev"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	if h.stdout.String() != "hello world\n" {
		t.Errorf("logs = %q", h.stdout)
	}
	h.wantErr("no longer on the cluster")
}

func TestLiveLogsStillWinOverHistory(t *testing.T) {
	h := newHarness(t)
	id := launched(t, h, "print(1)\n", okScript())
	cl := h.cluster("dev")
	cl.Runs = []kube.RunInfo{ri(id, "check.py", 0, kube.StateRunning)}
	cl.LogText = "from the cluster\n"
	if code := h.run("logs", id, "--on", "dev"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	if h.stdout.String() != "from the cluster\n" {
		t.Errorf("logs = %q; the cluster is authoritative while the run exists", h.stdout)
	}
}

func TestShowUnknownRun(t *testing.T) {
	h := newHarness(t)
	if code := h.run("show", "ghost"); code != 1 {
		t.Errorf("exit %d, want 1", code)
	}
	h.wantErr("not in the local history")
	if code := h.run("show", "x", "--logs", "--script"); code != 2 {
		t.Errorf("--logs with --script: exit %d, want 2", code)
	}
}

func TestHistoryDisabled(t *testing.T) {
	h := newHarnessCfg(t, cfg+"history:\n  enabled: false\n")
	h.cluster("dev").Script = okScript()
	s := h.script("a.py", "print(1)\n")
	if code := h.run("run", s, "--on", "dev"); code != 0 {
		t.Fatalf("run must work without history: exit %d: %s", code, h.stderr)
	}
	for _, args := range [][]string{{"history"}, {"show", "x"}} {
		if code := h.run(args...); code != 1 {
			t.Errorf("%v: exit %d, want 1", args, code)
		}
		h.wantErr("local history is disabled")
	}
	if _, err := os.Stat(filepath.Join(h.dir, "state", "history.db")); err == nil {
		t.Error("a disabled history must not create its database")
	}
}

func TestUnavailableHistoryDoesNotStopARun(t *testing.T) {
	h := newHarnessCfg(t, cfg)
	// A directory where the database file should be makes Open fail.
	bad := filepath.Join(h.dir, "state", "history.db")
	if err := os.MkdirAll(bad, 0o700); err != nil {
		t.Fatal(err)
	}
	h.cluster("dev").Script = okScript()
	s := h.script("a.py", "print(1)\n")
	if code := h.run("run", s, "--on", "dev"); code != 0 {
		t.Fatalf("exit %d: %s", code, h.stderr)
	}
	h.wantErr("local history is unavailable", "continuing without it")
}

func TestPlainCommandsDoNotTouchHistory(t *testing.T) {
	h := newHarness(t)
	s := h.script("a.py", "print(1)\n")
	for _, args := range [][]string{{"plan", s, "--on", "dev"}, {"ls", "--on", "dev"}, {"gc"}} {
		h.run(args...)
	}
	if _, err := os.Stat(filepath.Join(h.dir, "state")); err == nil {
		t.Error("commands that do not use history must not create it")
	}
}
