package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/Olian04/foray/plan"
)

// Recorder receives everything a Client launches so it can be kept after the
// cluster has forgotten it. It is the write half of a local history. A
// Recorder must be safe for concurrent use: the runs of one launch record in
// parallel.
//
// Recording is best effort. A Recorder error never fails or stops a run; the
// first one in a launch is reported as a run.warning event.
type Recorder interface {
	// RecordLaunch is called once per launch, before any cluster is
	// contacted, with the plan and the script's source.
	RecordLaunch(ctx context.Context, p *plan.Plan, source []byte) error
	// RecordEvent is called for every event of every run, in order per run.
	RecordEvent(ctx context.Context, ev Event) error
}

// History is the read half: what was recorded about past runs. The cluster
// stays authoritative for live state; History only remembers.
type History interface {
	// Runs lists recorded runs, newest first.
	Runs(ctx context.Context, f HistoryFilter) ([]HistoryRun, error)
	// Run returns one recorded run, or an error wrapping ErrRunNotFound.
	Run(ctx context.Context, runID string) (HistoryRun, error)
	// Logs returns a recorded run's log, or an error wrapping ErrRunNotFound.
	Logs(ctx context.Context, runID string) (io.ReadCloser, error)
	// Script returns the source of the script a recorded run executed, or an
	// error wrapping ErrRunNotFound.
	Script(ctx context.Context, runID string) ([]byte, error)
}

// Store is a Recorder and a History over the same data.
type Store interface {
	Recorder
	History
}

// ErrNoHistory is returned by history operations when the Client was built
// without WithStore.
var ErrNoHistory = errors.New("core: local history is not enabled")

// HistoryFilter narrows History.Runs. The zero value matches every run.
type HistoryFilter struct {
	Target   string
	Script   string // script file name
	LaunchID string
	Phase    Phase // only runs that ended this way
	Limit    int   // zero means 50
}

// HistoryRun is what was recorded about one run.
type HistoryRun struct {
	RunID      string
	LaunchID   string
	Target     string
	Context    string
	Namespace  string
	Script     string
	SHA256     string
	Runtime    string
	Image      string
	Deployer   string
	CreatedAt  time.Time // when the launch was recorded
	FinishedAt time.Time // zero if the run never reported an outcome
	// Phase is empty if the client died before the run's outcome was known.
	Phase     Phase
	ExitCode  *int32
	Result    string // the termination message
	Reason    string
	LogBytes  int64
	Truncated bool // the log hit the size cap and was cut
}

// WithStore records every launch to s and makes it available through
// History, Show and the log fallback.
func WithStore(s Store) Option { return func(c *Client) { c.store = s } }

// HistoryRuns lists recorded runs, newest first.
func (c *Client) HistoryRuns(ctx context.Context, f HistoryFilter) ([]HistoryRun, error) {
	if c.store == nil {
		return nil, ErrNoHistory
	}
	return c.store.Runs(ctx, f)
}

// RunDetail is a recorded run together with the script it executed.
type RunDetail struct {
	HistoryRun
	Source []byte
}

// Show returns a recorded run and its script source. It never contacts a
// cluster.
func (c *Client) Show(ctx context.Context, runID string) (RunDetail, error) {
	if c.store == nil {
		return RunDetail{}, ErrNoHistory
	}
	r, err := c.store.Run(ctx, runID)
	if err != nil {
		return RunDetail{}, err
	}
	src, err := c.store.Script(ctx, runID)
	if err != nil {
		return RunDetail{}, err
	}
	return RunDetail{HistoryRun: r, Source: src}, nil
}

// StoredLogs returns a recorded run's log without contacting a cluster.
func (c *Client) StoredLogs(ctx context.Context, runID string) (io.ReadCloser, error) {
	if c.store == nil {
		return nil, ErrNoHistory
	}
	return c.store.Logs(ctx, runID)
}

// scriptSource extracts the script's source from a plan. The source travels
// in the run's ConfigMap, the one place it is guaranteed to match what is
// executed, so a deserialized plan needs no second copy.
func scriptSource(p *plan.Plan) ([]byte, error) {
	for _, r := range p.Runs {
		cm := r.Manifests.ConfigMap
		if cm == nil {
			continue
		}
		for _, v := range cm.Data {
			return []byte(v), nil
		}
		for _, v := range cm.BinaryData {
			return v, nil
		}
	}
	return nil, fmt.Errorf("plan has no script source")
}
