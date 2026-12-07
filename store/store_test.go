package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/Olian04/foray/core"
	"github.com/Olian04/foray/plan"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

var ctx = context.Background()

func open(t *testing.T, opts ...Option) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state", "history.db")
	s, err := Open(path, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, path
}

func testPlan(launch string, runs ...string) *plan.Plan {
	p := &plan.Plan{
		Version: plan.Version, LaunchID: launch, Deployer: "alice",
		Script: plan.ScriptInfo{Name: "check.py", SHA256: "sha-" + launch[:1]},
	}
	for _, id := range runs {
		p.Runs = append(p.Runs, plan.RunPlan{RunID: id, Target: "dev", Context: "ctx", Namespace: "ns", Runtime: "python", Image: "py:1"})
	}
	return p
}

func logEv(run string, seq uint64, line string) core.Event {
	return core.Event{Time: time.Now(), RunID: run, Seq: seq, Kind: core.RunLog, Log: &core.LogLine{Stream: "stdout", Line: line}}
}

func finEv(run string, phase core.Phase, code *int32, result string) core.Event {
	return core.Event{Time: time.Now(), RunID: run, Kind: core.RunFinished, Finished: &core.Finished{Phase: phase, ExitCode: code, Result: result}}
}

func i32(n int32) *int32 { return &n }

func logsOf(t *testing.T, s *Store, runID string) string {
	t.Helper()
	rc, err := s.Logs(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestRoundTrip(t *testing.T) {
	s, _ := open(t)
	p := testPlan("l1", "r1")
	if err := s.RecordLaunch(ctx, p, []byte("print('hi')\n")); err != nil {
		t.Fatal(err)
	}
	for i, l := range []string{"one", "two", "three"} {
		if err := s.RecordEvent(ctx, logEv("r1", uint64(i+2), l)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RecordEvent(ctx, finEv("r1", core.PhaseFailed, i32(3), "boom")); err != nil {
		t.Fatal(err)
	}

	r, err := s.Run(ctx, "r1")
	if err != nil {
		t.Fatal(err)
	}
	if r.Phase != core.PhaseFailed || r.ExitCode == nil || *r.ExitCode != 3 || r.Result != "boom" {
		t.Errorf("outcome = %+v", r)
	}
	if r.Target != "dev" || r.Namespace != "ns" || r.Script != "check.py" || r.Deployer != "alice" || r.Image != "py:1" {
		t.Errorf("metadata = %+v", r)
	}
	if r.FinishedAt.IsZero() || r.CreatedAt.IsZero() {
		t.Errorf("times not set: %+v", r)
	}
	if got := logsOf(t, s, "r1"); got != "one\ntwo\nthree\n" {
		t.Errorf("logs = %q", got)
	}
	src, err := s.Script(ctx, "r1")
	if err != nil || string(src) != "print('hi')\n" {
		t.Errorf("script = %q, %v", src, err)
	}
}

func TestSuccessHasNoExitCodeWhenUnknown(t *testing.T) {
	s, _ := open(t)
	_ = s.RecordLaunch(ctx, testPlan("l1", "r1"), []byte("x"))
	_ = s.RecordEvent(ctx, finEv("r1", core.PhaseError, nil, ""))
	r, _ := s.Run(ctx, "r1")
	if r.ExitCode != nil {
		t.Errorf("ExitCode = %d, want nil", *r.ExitCode)
	}
}

func TestUnfinishedRunHasNoPhase(t *testing.T) {
	s, _ := open(t)
	_ = s.RecordLaunch(ctx, testPlan("l1", "r1"), []byte("x"))
	r, err := s.Run(ctx, "r1")
	if err != nil {
		t.Fatal(err)
	}
	if r.Phase != "" || !r.FinishedAt.IsZero() {
		t.Errorf("unfinished run = %+v", r)
	}
}

func TestNotFoundWrapsSentinel(t *testing.T) {
	s, _ := open(t)
	if _, err := s.Run(ctx, "nope"); !errors.Is(err, core.ErrRunNotFound) {
		t.Errorf("Run err = %v", err)
	}
	if _, err := s.Logs(ctx, "nope"); !errors.Is(err, core.ErrRunNotFound) {
		t.Errorf("Logs err = %v", err)
	}
	if _, err := s.Script(ctx, "nope"); !errors.Is(err, core.ErrRunNotFound) {
		t.Errorf("Script err = %v", err)
	}
}

func TestPersistsAcrossReopen(t *testing.T) {
	s, path := open(t)
	_ = s.RecordLaunch(ctx, testPlan("l1", "r1"), []byte("src"))
	_ = s.RecordEvent(ctx, logEv("r1", 2, "kept"))
	_ = s.RecordEvent(ctx, finEv("r1", core.PhaseSucceeded, i32(0), ""))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close() }()
	if got := logsOf(t, s2, "r1"); got != "kept\n" {
		t.Errorf("logs after reopen = %q", got)
	}
}

func TestCloseFlushesBufferedLogs(t *testing.T) {
	s, path := open(t)
	_ = s.RecordLaunch(ctx, testPlan("l1", "r1"), []byte("src"))
	_ = s.RecordEvent(ctx, logEv("r1", 2, "buffered")) // below the flush threshold
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, _ := Open(path)
	defer func() { _ = s2.Close() }()
	if got := logsOf(t, s2, "r1"); got != "buffered\n" {
		t.Errorf("logs = %q", got)
	}
}

func TestLogCapTruncates(t *testing.T) {
	s, _ := open(t, WithMaxLogBytes(10))
	_ = s.RecordLaunch(ctx, testPlan("l1", "r1"), []byte("src"))
	for i, l := range []string{"aaaa", "bbbb", "cccc", "dddd"} { // 5 bytes each with newline
		_ = s.RecordEvent(ctx, logEv("r1", uint64(i+2), l))
	}
	_ = s.RecordEvent(ctx, finEv("r1", core.PhaseSucceeded, i32(0), ""))
	r, _ := s.Run(ctx, "r1")
	if !r.Truncated || r.LogBytes != 10 {
		t.Errorf("Truncated=%v LogBytes=%d, want true and 10", r.Truncated, r.LogBytes)
	}
	if got := logsOf(t, s, "r1"); got != "aaaa\nbbbb\n" {
		t.Errorf("logs = %q", got)
	}
}

func TestLargeLogsFlushInBatches(t *testing.T) {
	s, _ := open(t)
	_ = s.RecordLaunch(ctx, testPlan("l1", "r1"), []byte("src"))
	const n = 1000
	var want strings.Builder
	for i := 0; i < n; i++ {
		line := fmt.Sprintf("line %d", i)
		want.WriteString(line + "\n")
		if err := s.RecordEvent(ctx, logEv("r1", uint64(i+2), line)); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.RecordEvent(ctx, finEv("r1", core.PhaseSucceeded, i32(0), ""))
	if got := logsOf(t, s, "r1"); got != want.String() {
		t.Errorf("logs differ: got %d bytes, want %d", len(got), want.Len())
	}
}

func TestFlushIntervalWritesQuietRuns(t *testing.T) {
	now := time.Unix(1000, 0)
	s, _ := open(t, WithClock(func() time.Time { return now }))
	_ = s.RecordLaunch(ctx, testPlan("l1", "r1"), []byte("src"))
	_ = s.RecordEvent(ctx, logEv("r1", 2, "first"))
	now = now.Add(2 * time.Second)
	_ = s.RecordEvent(ctx, logEv("r1", 3, "second")) // interval elapsed: flushes both
	s.mu.Lock()
	pending := len(s.bufs["r1"].lines)
	s.mu.Unlock()
	if pending != 0 {
		t.Errorf("%d lines still buffered after the flush interval", pending)
	}
}

func TestRunsFiltersAndOrder(t *testing.T) {
	now := time.Unix(1000, 0)
	s, _ := open(t, WithClock(func() time.Time { return now }))
	record := func(launch, run, target string, phase core.Phase) {
		p := testPlan(launch, run)
		p.Runs[0].Target = target
		now = now.Add(time.Minute)
		_ = s.RecordLaunch(ctx, p, []byte("x"))
		_ = s.RecordEvent(ctx, finEv(run, phase, nil, ""))
	}
	record("a1", "r1", "dev", core.PhaseSucceeded)
	record("b1", "r2", "prod", core.PhaseFailed)
	record("c1", "r3", "dev", core.PhaseFailed)

	ids := func(f core.HistoryFilter) string {
		rs, err := s.Runs(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range rs {
			out = append(out, r.RunID)
		}
		return strings.Join(out, ",")
	}
	for _, tc := range []struct {
		name string
		f    core.HistoryFilter
		want string
	}{
		{"newest first", core.HistoryFilter{}, "r3,r2,r1"},
		{"target", core.HistoryFilter{Target: "dev"}, "r3,r1"},
		{"phase", core.HistoryFilter{Phase: core.PhaseFailed}, "r3,r2"},
		{"launch", core.HistoryFilter{LaunchID: "b1"}, "r2"},
		{"script", core.HistoryFilter{Script: "check.py"}, "r3,r2,r1"},
		{"no script", core.HistoryFilter{Script: "other.py"}, ""},
		{"limit", core.HistoryFilter{Limit: 2}, "r3,r2"},
	} {
		if got := ids(tc.f); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestScriptsAreDeduplicated(t *testing.T) {
	s, _ := open(t)
	_ = s.RecordLaunch(ctx, testPlan("a1", "r1"), []byte("same"))
	_ = s.RecordLaunch(ctx, testPlan("a2", "r2"), []byte("same")) // same sha
	var n int
	if err := s.db.QueryRow(`SELECT count(*) FROM scripts`).Scan(&n); err != nil || n != 1 {
		t.Errorf("scripts = %d, %v; want 1", n, err)
	}
}

func TestDuplicateRunIDIsAnError(t *testing.T) {
	s, _ := open(t)
	_ = s.RecordLaunch(ctx, testPlan("a1", "r1"), []byte("x"))
	if err := s.RecordLaunch(ctx, testPlan("a2", "r1"), []byte("x")); err == nil {
		t.Error("recording the same run id twice should fail")
	}
}

func TestPrune(t *testing.T) {
	now := time.Unix(10_000, 0)
	s, _ := open(t, WithClock(func() time.Time { return now }))
	_ = s.RecordLaunch(ctx, testPlan("a1", "old"), []byte("old-src"))
	_ = s.RecordEvent(ctx, logEv("old", 2, "gone"))
	_ = s.RecordEvent(ctx, finEv("old", core.PhaseSucceeded, i32(0), ""))
	now = now.Add(48 * time.Hour)
	_ = s.RecordLaunch(ctx, testPlan("b1", "new"), []byte("new-src"))

	n, err := s.Prune(ctx, now.Add(-24*time.Hour))
	if err != nil || n != 1 {
		t.Fatalf("Prune = %d, %v; want 1", n, err)
	}
	if _, err := s.Run(ctx, "old"); !errors.Is(err, core.ErrRunNotFound) {
		t.Errorf("old run survived: %v", err)
	}
	if _, err := s.Run(ctx, "new"); err != nil {
		t.Errorf("new run lost: %v", err)
	}
	var logs, scripts int
	_ = s.db.QueryRow(`SELECT count(*) FROM logs`).Scan(&logs)
	_ = s.db.QueryRow(`SELECT count(*) FROM scripts`).Scan(&scripts)
	if logs != 0 || scripts != 1 {
		t.Errorf("logs=%d scripts=%d; want 0 and 1 (logs cascade, orphan script removed)", logs, scripts)
	}
}

func TestFilePermissionsArePrivate(t *testing.T) {
	_, path := open(t)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if m := fi.Mode().Perm(); m != 0o600 {
		t.Errorf("file mode = %o, want 600", m)
	}
	di, _ := os.Stat(filepath.Dir(path))
	if m := di.Mode().Perm(); m != 0o700 {
		t.Errorf("dir mode = %o, want 700", m)
	}
}

func TestRefusesNewerSchema(t *testing.T) {
	s, path := open(t)
	if _, err := s.db.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion+1)); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if _, err := Open(path); err == nil || !strings.Contains(err.Error(), "upgrade foray") {
		t.Errorf("err = %v, want an upgrade message", err)
	}
}

func TestOpenFailsWhenPathIsUnusable(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "file")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(filepath.Join(blocker, "sub", "h.db")); err == nil {
		t.Error("expected an error when a parent is a file")
	}
}

func TestConcurrentRuns(t *testing.T) {
	s, _ := open(t)
	const runs, lines = 8, 300
	ids := make([]string, runs)
	for i := range ids {
		ids[i] = fmt.Sprintf("r%d", i)
	}
	if err := s.RecordLaunch(ctx, testPlan("l1", ids...), []byte("x")); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < lines; i++ {
				if err := s.RecordEvent(ctx, logEv(id, uint64(i+2), fmt.Sprintf("%s-%d", id, i))); err != nil {
					t.Error(err)
					return
				}
			}
			if err := s.RecordEvent(ctx, finEv(id, core.PhaseSucceeded, i32(0), "")); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	for _, id := range ids {
		got := logsOf(t, s, id)
		if n := strings.Count(got, "\n"); n != lines {
			t.Errorf("%s: %d lines, want %d", id, n, lines)
		}
	}
}

// Two processes (here, two Stores) share one file.
func TestTwoStoresShareAFile(t *testing.T) {
	a, path := open(t)
	b, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	if err := a.RecordLaunch(ctx, testPlan("a1", "ra"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := b.RecordLaunch(ctx, testPlan("b1", "rb"), []byte("y")); err != nil {
		t.Fatal(err)
	}
	rs, err := a.Runs(ctx, core.HistoryFilter{})
	if err != nil || len(rs) != 2 {
		t.Errorf("a sees %d runs, %v; want 2", len(rs), err)
	}
}

func TestCancelledContextSurfacesAsError(t *testing.T) {
	s, _ := open(t)
	c, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.RecordLaunch(c, testPlan("a1", "r1"), []byte("x")); err == nil {
		t.Error("expected an error from a cancelled context")
	}
}

func TestIgnoresEventsItDoesNotKeep(t *testing.T) {
	s, _ := open(t)
	for _, ev := range []core.Event{
		{Kind: core.RunProgress, RunID: "r1", Message: "pulling"},
		{Kind: core.RunLog, RunID: "r1"},      // no payload
		{Kind: core.RunFinished, RunID: "r1"}, // no payload
		{Kind: core.LaunchFinished},
	} {
		if err := s.RecordEvent(ctx, ev); err != nil {
			t.Errorf("%s: %v", ev.Kind, err)
		}
	}
}
