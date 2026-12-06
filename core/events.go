package core

import (
	"time"

	"github.com/Olian04/foray/kube"
)

// Kind is the type of an Event.
type Kind string

// The kinds of Event.
const (
	RunCreated     Kind = "run.created"  // Job (suspended) and run resources exist
	RunStarted     Kind = "run.started"  // Job unsuspended
	RunProgress    Kind = "run.progress" // pod phase and reason, e.g. ImagePullBackOff
	RunLog         Kind = "run.log"
	RunCleanup     Kind = "run.cleanup"  // something was deleted early, e.g. the Secret
	RunWarning     Kind = "run.warning"  // non-fatal
	RunFinished    Kind = "run.finished" // terminal for a run; always the run's last event
	LaunchFinished Kind = "launch.finished"
)

// Phase is how a run ended.
type Phase = kube.Phase

// The terminal phases of a run.
const (
	PhaseSucceeded        = kube.PhaseSucceeded
	PhaseFailed           = kube.PhaseFailed
	PhaseDeadlineExceeded = kube.PhaseDeadlineExceeded
	PhaseCancelled        = kube.PhaseCancelled
	PhaseError            = kube.PhaseError
)

// Event is the one thing front-ends consume. Exactly one payload field is set
// according to Kind. Seq increases by one per run so a consumer can order and
// de-duplicate. Launch-level events have an empty RunID and Seq 0.
type Event struct {
	Time     time.Time `json:"time"`
	LaunchID string    `json:"launchId"`
	RunID    string    `json:"runId,omitempty"`
	Target   string    `json:"target,omitempty"`
	Seq      uint64    `json:"seq,omitempty"`
	Kind     Kind      `json:"kind"`

	Message  string         `json:"message,omitempty"` // progress, warning
	Log      *LogLine       `json:"log,omitempty"`
	Cleanup  *Cleanup       `json:"cleanup,omitempty"`
	Finished *Finished      `json:"finished,omitempty"`
	Summary  *LaunchSummary `json:"summary,omitempty"`
}

// LogLine is one line of a run's output.
type LogLine struct {
	Stream string `json:"stream"`
	Line   string `json:"line"`
}

// Cleanup records an object deleted before the run's Job was.
type Cleanup struct {
	Kind kube.Kind `json:"kind"`
	Name string    `json:"name"`
}

// Finished is a run's terminal outcome.
type Finished struct {
	Phase    Phase  `json:"phase"`
	ExitCode *int32 `json:"exitCode,omitempty"`
	Result   string `json:"result,omitempty"` // the termination message
	Reason   string `json:"reason,omitempty"`
}

// LaunchSummary is the final outcome of every run in a launch.
type LaunchSummary struct {
	Runs []RunResult `json:"runs"`
}

// RunResult is a run's final outcome.
type RunResult struct {
	RunID    string `json:"runId"`
	Target   string `json:"target"`
	Phase    Phase  `json:"phase"`
	ExitCode *int32 `json:"exitCode,omitempty"`
	Result   string `json:"result,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// Succeeded reports whether every run succeeded.
func (s LaunchSummary) Succeeded() bool {
	for _, r := range s.Runs {
		if r.Phase != PhaseSucceeded {
			return false
		}
	}
	return len(s.Runs) > 0
}

// observationEvent translates a progress or log observation into an Event
// (without envelope fields). It reports false for any other kind.
func observationEvent(o kube.Observation) (Event, bool) {
	switch o.Kind {
	case kube.ObsProgress:
		return Event{Kind: RunProgress, Message: o.Message}, true
	case kube.ObsLog:
		return Event{Kind: RunLog, Log: &LogLine{Stream: o.Stream, Line: o.Line}}, true
	}
	return Event{}, false
}
