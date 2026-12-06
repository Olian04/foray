// Package kube defines the narrow interface core needs from a cluster. Core
// depends only on this interface, so it is tested against an in-memory fake
// and the client-go adapter can be written and verified separately.
package kube

import (
	"context"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/Olian04/foray/config"
)

// Object is any Kubernetes object core creates.
type Object interface {
	metav1.Object
	runtime.Object
}

// Kind names the object kinds core creates and deletes.
type Kind string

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

const (
	PhaseSucceeded        Phase = "succeeded"
	PhaseFailed           Phase = "failed" // the script exited non-zero
	PhaseDeadlineExceeded Phase = "deadline_exceeded"
	PhaseCancelled        Phase = "cancelled"
	PhaseError            Phase = "error" // could not launch, or lost the cluster
)

type ObsKind string

const (
	ObsProgress ObsKind = "progress"
	ObsLog      ObsKind = "log"
	ObsDone     ObsKind = "done"
)

// Observation is one thing seen about a running Job, in cluster terms.
// Observe sends exactly one ObsDone last when the run reaches a terminal state.
type Observation struct {
	Kind ObsKind
	Time time.Time

	Message string // ObsProgress: pod phase and reason, e.g. "ImagePullBackOff: ..."

	Stream string // ObsLog: "stdout" or "stderr"
	Line   string

	Phase    Phase  // ObsDone
	ExitCode *int32 // ObsDone, when the container ran
	Result   string // ObsDone: the termination message
	Reason   string // ObsDone: human-readable detail
}

// Cluster is one target: a cluster context plus a namespace.
type Cluster interface {
	// Create creates obj in the target namespace and returns it as stored,
	// including its UID.
	Create(ctx context.Context, obj Object) (Object, error)
	// Unsuspend sets suspend=false on the named Job.
	Unsuspend(ctx context.Context, job string) error
	// Delete deletes the named object. Deleting a Job must cascade to
	// everything it owns (background propagation).
	Delete(ctx context.Context, kind Kind, name string) error
	// Observe streams observations for the named Job until it reaches a
	// terminal state (last item ObsDone), ctx ends, or the connection is lost.
	// The channel is closed when the stream ends.
	Observe(ctx context.Context, job string) (<-chan Observation, error)
}

// Provider opens a Cluster for a target.
type Provider interface {
	Cluster(ctx context.Context, t config.Target) (Cluster, error)
}
