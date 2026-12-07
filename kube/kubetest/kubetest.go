// Package kubetest is an in-memory kube.Cluster for tests.
package kubetest

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/kube"
)

var (
	_ kube.Cluster  = (*Cluster)(nil)
	_ kube.Provider = (*Provider)(nil)
)

// Cluster records every call and replays scripted behaviour. Configure the
// exported fields before use; do not change them while a call is in flight.
type Cluster struct {
	mu sync.Mutex
	// Calls is a chronological log such as "create Job foray-x".
	Calls []string
	// Created holds a copy of every created object, in order.
	Created []kube.Object

	// FailCreate, FailDelete and FailDryRun make the call fail for a kind.
	FailCreate map[kube.Kind]error
	FailDelete map[kube.Kind]error
	FailDryRun map[kube.Kind]error
	// FailObserve makes Observe fail up front.
	FailObserve error
	// FailList and FailLogs make those calls fail.
	FailList error
	FailLogs error

	// OnCreate, if set, runs inside Create after the call is recorded and
	// before it returns, without any lock held. Tests use it to inject events
	// (such as a cancellation) at a precise point of a launch.
	OnCreate func(kube.Kind)

	// Script is replayed by Observe. If it does not end with ObsDone, Observe
	// stays open until the Job is deleted or ctx ends.
	Script []kube.Observation
	// Runs is returned by List, filtered by the selector.
	Runs []kube.RunInfo
	// LogText is returned by Logs.
	LogText string
	// ProbeResult and ProbeErr are returned by Probe.
	ProbeResult kube.Probe
	ProbeErr    error
	// NamespaceCreated is returned by EnsureNamespace; NamespaceErr fails it.
	NamespaceCreated bool
	NamespaceErr     error

	jobDeleted chan struct{}
	once       sync.Once
}

func (c *Cluster) init() { c.once.Do(func() { c.jobDeleted = make(chan struct{}) }) }

func (c *Cluster) call(format string, a ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Calls = append(c.Calls, fmt.Sprintf(format, a...))
}

// CallLog returns a copy of Calls.
func (c *Cluster) CallLog() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.Calls...)
}

func kindOf(obj kube.Object) kube.Kind {
	switch obj.(type) {
	case *batchv1.Job:
		return kube.KindJob
	case *corev1.ConfigMap:
		return kube.KindConfigMap
	case *corev1.Secret:
		return kube.KindSecret
	case *corev1.ServiceAccount:
		return kube.KindServiceAccount
	case *rbacv1.Role:
		return kube.KindRole
	case *rbacv1.RoleBinding:
		return kube.KindRoleBinding
	}
	return "Unknown"
}

// Create records the call and stores a copy of obj with a generated UID.
func (c *Cluster) Create(_ context.Context, obj kube.Object) (kube.Object, error) {
	c.init()
	k := kindOf(obj)
	c.call("create %s %s", k, obj.GetName())
	if c.OnCreate != nil {
		c.OnCreate(k)
	}
	if err := c.FailCreate[k]; err != nil {
		return nil, err
	}
	stored := obj.DeepCopyObject().(kube.Object)
	stored.SetUID(types.UID("uid-" + obj.GetName() + "-" + string(k)))
	c.mu.Lock()
	c.Created = append(c.Created, stored.DeepCopyObject().(kube.Object))
	c.mu.Unlock()
	return stored, nil
}

// DryRun records the call and fails if FailDryRun names the kind.
func (c *Cluster) DryRun(_ context.Context, obj kube.Object) error {
	k := kindOf(obj)
	c.call("dryrun %s %s", k, obj.GetName())
	return c.FailDryRun[k]
}

// Unsuspend records the call.
func (c *Cluster) Unsuspend(_ context.Context, job string) error {
	c.call("unsuspend Job %s", job)
	return nil
}

// Delete records the call; deleting a Job ends any open Observe stream.
func (c *Cluster) Delete(_ context.Context, kind kube.Kind, name string) error {
	c.init()
	c.call("delete %s %s", kind, name)
	if err := c.FailDelete[kind]; err != nil {
		return err
	}
	if kind == kube.KindJob {
		c.mu.Lock()
		defer c.mu.Unlock()
		select {
		case <-c.jobDeleted:
		default:
			close(c.jobDeleted)
		}
	}
	return nil
}

// Observe replays Script, then waits for the Job to be deleted or ctx to end.
func (c *Cluster) Observe(ctx context.Context, job string) (<-chan kube.Observation, error) {
	c.init()
	c.call("observe Job %s", job)
	if c.FailObserve != nil {
		return nil, c.FailObserve
	}
	// Snapshot the script now: the goroutine must not read fields the test
	// may change after Observe returns.
	script := append([]kube.Observation(nil), c.Script...)
	jobDeleted := c.jobDeleted
	out := make(chan kube.Observation)
	go func() {
		defer close(out)
		for _, o := range script {
			select {
			case out <- o:
			case <-ctx.Done():
				return
			}
		}
		if n := len(script); n > 0 && script[n-1].Kind == kube.ObsDone {
			return
		}
		select {
		case <-jobDeleted:
		case <-ctx.Done():
		}
	}()
	return out, nil
}

// List returns Runs filtered by the selector.
func (c *Cluster) List(_ context.Context, sel kube.Selector) ([]kube.RunInfo, error) {
	c.call("list")
	if c.FailList != nil {
		return nil, c.FailList
	}
	var out []kube.RunInfo
	for _, r := range c.Runs {
		if sel.LaunchID != "" && r.LaunchID != sel.LaunchID {
			continue
		}
		if sel.RunID != "" && r.RunID != sel.RunID {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

// Logs returns LogText.
func (c *Cluster) Logs(_ context.Context, job string, _ kube.LogOptions) (io.ReadCloser, error) {
	c.call("logs Job %s", job)
	if c.FailLogs != nil {
		return nil, c.FailLogs
	}
	return io.NopCloser(strings.NewReader(c.LogText)), nil
}

// Probe returns ProbeResult and ProbeErr.
func (c *Cluster) Probe(context.Context) (kube.Probe, error) {
	c.call("probe")
	return c.ProbeResult, c.ProbeErr
}

// EnsureNamespace returns NamespaceCreated and NamespaceErr.
func (c *Cluster) EnsureNamespace(context.Context) (bool, error) {
	c.call("ensure-namespace")
	return c.NamespaceCreated, c.NamespaceErr
}

// Find returns the first created object of type T, or the zero value.
func Find[T kube.Object](c *Cluster) T {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.Created {
		if v, ok := o.(T); ok {
			return v
		}
	}
	var zero T
	return zero
}

// Provider hands out one fake Cluster per target name.
type Provider struct {
	mu sync.Mutex
	// Clusters are pre-registered fakes by target name; missing names get an
	// empty Cluster on first use.
	Clusters map[string]*Cluster
	// Err makes opening a target fail.
	Err map[string]error
}

// Cluster returns the fake registered under the target's name.
func (p *Provider) Cluster(_ context.Context, t config.Target) (kube.Cluster, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.Err[t.Name]; err != nil {
		return nil, err
	}
	if p.Clusters == nil {
		p.Clusters = map[string]*Cluster{}
	}
	c, ok := p.Clusters[t.Name]
	if !ok {
		c = &Cluster{}
		p.Clusters[t.Name] = c
	}
	return c, nil
}
