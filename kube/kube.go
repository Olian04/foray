// Package kube defines the narrow cluster contract foray depends on. The
// interfaces are small and split by role so each consumer can depend on only
// what it uses, and so fakes stay easy to write. The real implementation lives
// in package kube/k8s; kube/kubetest is an in-memory fake.
package kube

import (
	"context"
	"errors"
	"io"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/Olian04/foray/config"
)

// Sentinel errors. Implementations wrap them (use errors.Is) and keep the
// underlying cause reachable through errors.Unwrap.
var (
	ErrNotFound      = errors.New("not found")
	ErrForbidden     = errors.New("forbidden")
	ErrAlreadyExists = errors.New("already exists")
)

// Object is any Kubernetes object foray creates.
type Object interface {
	metav1.Object
	runtime.Object
}

// Kind names the object kinds foray creates and deletes.
type Kind string

// The kinds of object foray creates and deletes.
const (
	KindJob            Kind = "Job"
	KindConfigMap      Kind = "ConfigMap"
	KindSecret         Kind = "Secret"
	KindServiceAccount Kind = "ServiceAccount"
	KindRole           Kind = "Role"
	KindRoleBinding    Kind = "RoleBinding"
)

// Phase is how a run ended.
type Phase string

// The terminal phases of a run.
const (
	PhaseSucceeded        Phase = "succeeded"
	PhaseFailed           Phase = "failed" // the script exited non-zero
	PhaseDeadlineExceeded Phase = "deadline_exceeded"
	PhaseCancelled        Phase = "cancelled"
	PhaseError            Phase = "error" // could not launch, or lost the cluster
)

// ObsKind is the type of an Observation.
type ObsKind string

// The kinds of Observation.
const (
	ObsProgress ObsKind = "progress"
	ObsLog      ObsKind = "log"
	ObsDone     ObsKind = "done"
)

// Stream names for log observations. Kubernetes returns one merged log stream,
// so adapters report StreamOutput unless a source can tell stdout from stderr.
const (
	StreamStdout = "stdout"
	StreamStderr = "stderr"
	StreamOutput = "output"
)

// Observation is one thing seen about a running Job, in cluster terms.
// Observe sends exactly one ObsDone last when the run reaches a terminal state.
type Observation struct {
	Kind ObsKind
	Time time.Time

	Message string // ObsProgress: pod phase and reason, e.g. "ImagePullBackOff: ..."

	Stream string // ObsLog: one of the Stream constants
	Line   string

	Phase    Phase  // ObsDone
	ExitCode *int32 // ObsDone, when the container ran
	Result   string // ObsDone: the termination message
	Reason   string // ObsDone: human-readable detail
}

// Launcher creates, starts and deletes the objects of a run.
type Launcher interface {
	// Create creates obj in the target namespace and returns it as stored,
	// including its UID.
	Create(ctx context.Context, obj Object) (Object, error)
	// DryRun asks the API server to validate obj as Create would (admission
	// and policy included) without persisting it.
	DryRun(ctx context.Context, obj Object) error
	// Unsuspend sets suspend=false on the named Job.
	Unsuspend(ctx context.Context, job string) error
	// Delete deletes the named object. Deleting a Job must cascade to
	// everything it owns (background propagation). A missing object yields an
	// error that satisfies errors.Is(err, ErrNotFound).
	Delete(ctx context.Context, kind Kind, name string) error
}

// Observer streams what happens to a Job.
type Observer interface {
	// Observe streams observations for the named Job from its current state
	// until it reaches a terminal state (the last item is ObsDone), ctx ends,
	// the Job disappears, or the connection is lost. The channel is closed
	// when the stream ends. A Job that does not exist yields ErrNotFound.
	Observe(ctx context.Context, job string) (<-chan Observation, error)
}

// Selector narrows List. The zero value selects every foray run.
type Selector struct {
	LaunchID string
	RunID    string
}

// RunState is a run's coarse state as visible from its Job.
type RunState string

// The coarse states of a run as visible from its Job.
const (
	StateSuspended RunState = "suspended" // created but never started
	StateRunning   RunState = "running"   // started, not finished (includes pending pods)
	StateSucceeded RunState = "succeeded"
	StateFailed    RunState = "failed"
)

// RunInfo describes one run found on a cluster.
type RunInfo struct {
	Name      string // the Job's name
	RunID     string
	LaunchID  string
	Script    string
	Deployer  string
	CreatedAt time.Time
	State     RunState
}

// LogOptions control Logs.
type LogOptions struct {
	Follow bool
	// Since limits output to this long ago; zero means everything retained.
	Since time.Duration
}

// Inventory reads existing runs.
type Inventory interface {
	// List returns foray runs in the target namespace, oldest first.
	List(ctx context.Context, sel Selector) ([]RunInfo, error)
	// Logs streams the named Job's logs. The caller closes the reader.
	Logs(ctx context.Context, job string, opts LogOptions) (io.ReadCloser, error)
}

// Check is the result of one permission probe.
type Check struct {
	Group    string
	Resource string
	Verb     string
	Allowed  bool
	// Optional marks permissions only some scripts need (for example creating
	// RBAC objects for scripts that declare permissions).
	Optional bool
	Reason   string // why, when the server said
}

// Probe is what a cluster reports about its readiness for foray.
type Probe struct {
	ServerVersion   string
	NamespaceExists bool
	Checks          []Check
}

// Prober inspects and prepares a target.
type Prober interface {
	// Probe contacts the cluster and checks the target namespace and the
	// permissions foray needs there.
	Probe(ctx context.Context) (Probe, error)
	// EnsureNamespace creates the target namespace if it is missing and
	// reports whether it did.
	EnsureNamespace(ctx context.Context) (created bool, err error)
}

// Cluster is one target: a cluster context plus a namespace. Consumers should
// accept the narrowest of the embedded interfaces they need.
type Cluster interface {
	Launcher
	Observer
	Inventory
	Prober
}

// Provider opens a Cluster for a target. Opening must not contact the
// cluster; errors surface from the first call that does.
type Provider interface {
	Cluster(ctx context.Context, t config.Target) (Cluster, error)
}
