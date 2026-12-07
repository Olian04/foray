package core

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/Olian04/foray/kube/kubetest"
	"github.com/Olian04/foray/plan"
)

// memStore is an in-memory Store that records what it is given.
type memStore struct {
	mu      sync.Mutex
	plan    *plan.Plan
	source  []byte
	events  []Event
	failAll error // returned by every Record call
	run     HistoryRun
	logs    string
}

func (m *memStore) RecordLaunch(_ context.Context, p *plan.Plan, src []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failAll != nil {
		return m.failAll
	}
	m.plan, m.source = p, src
	return nil
}

func (m *memStore) RecordEvent(_ context.Context, ev Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failAll != nil {
		return m.failAll
	}
	m.events = append(m.events, ev)
	return nil
}

func (m *memStore) Runs(context.Context, HistoryFilter) ([]HistoryRun, error) {
	return []HistoryRun{m.run}, nil
}

func (m *memStore) Run(_ context.Context, id string) (HistoryRun, error) {
	if id != m.run.RunID {
		return HistoryRun{}, ErrRunNotFound
	}
	return m.run, nil
}

func (m *memStore) Logs(_ context.Context, id string) (io.ReadCloser, error) {
	if id != m.run.RunID {
		return nil, ErrRunNotFound
	}
	return io.NopCloser(strings.NewReader(m.logs)), nil
}

func (m *memStore) Script(_ context.Context, id string) ([]byte, error) {
	if id != m.run.RunID {
		return nil, ErrRunNotFound
	}
	return m.source, nil
}

func launchWithStore(t *testing.T, st *memStore) (*Launch, *plan.Plan) {
	t.Helper()
	e := setup(t, map[string]string{"s.py": secretScript})
	e.c.store = st
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": {Script: okScript()}}
	p, err := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	if err != nil {
		t.Fatal(err)
	}
	l, err := e.c.Launch(context.Background(), p, LaunchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return l, p
}

func TestLaunchRecordsPlanSourceAndEvents(t *testing.T) {
	st := &memStore{}
	l, p := launchWithStore(t, st)
	evs := collect(l)
	l.Wait()

	if st.plan != p {
		t.Error("RecordLaunch did not receive the plan")
	}
	if string(st.source) != secretScript {
		t.Errorf("recorded source = %q, want the script as written", st.source)
	}
	// Every event of the run reaches both the consumer and the recorder, in
	// the same order. The launch-level event is not a run event.
	var runEvs []Event
	for _, ev := range evs {
		if ev.RunID != "" {
			runEvs = append(runEvs, ev)
		}
	}
	if len(st.events) != len(runEvs) {
		t.Fatalf("recorded %d events, consumer saw %d run events", len(st.events), len(runEvs))
	}
	for i := range runEvs {
		if st.events[i].Kind != runEvs[i].Kind || st.events[i].Seq != runEvs[i].Seq {
			t.Errorf("event %d: recorded %s/%d, consumer %s/%d", i, st.events[i].Kind, st.events[i].Seq, runEvs[i].Kind, runEvs[i].Seq)
		}
	}
	last := st.events[len(st.events)-1]
	if last.Kind != RunFinished {
		t.Errorf("last recorded event = %s, want %s", last.Kind, RunFinished)
	}
}

func TestRecordingNeverRecordsSecretValues(t *testing.T) {
	st := &memStore{}
	l, _ := launchWithStore(t, st)
	collect(l)
	l.Wait()
	if strings.Contains(string(st.source), "s3cret") {
		t.Error("secret value leaked into the recorded source")
	}
	for _, ev := range st.events {
		if strings.Contains(ev.Message, "s3cret") {
			t.Errorf("secret value in event %s", ev.Kind)
		}
	}
}

func TestRecorderFailureWarnsOnceAndDoesNotAffectTheRun(t *testing.T) {
	st := &memStore{failAll: errors.New("disk full")}
	l, _ := launchWithStore(t, st)
	evs := collect(l)
	sum := l.Wait()
	if !sum.Succeeded() {
		t.Fatalf("a recorder failure must not fail the run: %+v", sum)
	}
	var warns []Event
	for _, ev := range evs {
		if ev.Kind == RunWarning && strings.Contains(ev.Message, "disk full") {
			warns = append(warns, ev)
		}
	}
	if len(warns) != 1 {
		t.Fatalf("got %d history warnings, want exactly 1: %+v", len(warns), warns)
	}
	if !strings.Contains(warns[0].Message, "run itself is unaffected") {
		t.Errorf("warning = %q", warns[0].Message)
	}
	if warns[0].RunID == "" || warns[0].Seq == 0 {
		t.Errorf("warning is missing its envelope: %+v", warns[0])
	}
	// Sequence numbers stay unique and increasing per run.
	var prev uint64
	for _, ev := range evs {
		if ev.RunID == "" {
			continue
		}
		if ev.Seq <= prev {
			t.Errorf("seq %d after %d", ev.Seq, prev)
		}
		prev = ev.Seq
	}
}

func TestRecordingSurvivesContextCancellation(t *testing.T) {
	st := &memStore{}
	e := setup(t, map[string]string{"s.py": "print(1)\n"})
	e.c.store = st
	e.prov.Clusters = map[string]*kubetest.Cluster{"dev": {Script: okScript()}}
	p, err := e.c.Plan(context.Background(), Request{ScriptPath: "s.py", Targets: []string{"dev"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled: the launch is observed no further, but is still recorded
	l, err := e.c.Launch(ctx, p, LaunchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	l.Collect()
	if st.plan == nil {
		t.Error("the launch was not recorded")
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if n := len(st.events); n == 0 || st.events[n-1].Kind != RunFinished {
		t.Errorf("the outcome of a cancelled run must still be recorded; events: %v", st.events)
	}
}

func TestHistoryAccessors(t *testing.T) {
	e := setup(t, nil)
	if _, err := e.c.HistoryRuns(context.Background(), HistoryFilter{}); !errors.Is(err, ErrNoHistory) {
		t.Errorf("HistoryRuns without a store: %v", err)
	}
	if _, err := e.c.Show(context.Background(), "r1"); !errors.Is(err, ErrNoHistory) {
		t.Errorf("Show without a store: %v", err)
	}
	if _, err := e.c.StoredLogs(context.Background(), "r1"); !errors.Is(err, ErrNoHistory) {
		t.Errorf("StoredLogs without a store: %v", err)
	}

	st := &memStore{run: HistoryRun{RunID: "r1", Script: "s.py"}, source: []byte("src"), logs: "out\n"}
	WithStore(st)(e.c)
	rs, err := e.c.HistoryRuns(context.Background(), HistoryFilter{})
	if err != nil || len(rs) != 1 || rs[0].RunID != "r1" {
		t.Errorf("HistoryRuns = %+v, %v", rs, err)
	}
	d, err := e.c.Show(context.Background(), "r1")
	if err != nil || string(d.Source) != "src" || d.RunID != "r1" {
		t.Errorf("Show = %+v, %v", d, err)
	}
	rc, err := e.c.StoredLogs(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(b) != "out\n" {
		t.Errorf("StoredLogs = %q", b)
	}
	if _, err := e.c.Show(context.Background(), "nope"); !errors.Is(err, ErrRunNotFound) {
		t.Errorf("Show of an unknown run: %v", err)
	}
}

func TestScriptSource(t *testing.T) {
	if _, err := scriptSource(&plan.Plan{}); err == nil {
		t.Error("a plan without runs has no source")
	}
	if _, err := scriptSource(&plan.Plan{Runs: []plan.RunPlan{{}}}); err == nil {
		t.Error("a run without a ConfigMap has no source")
	}
}
