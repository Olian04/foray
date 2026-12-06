// Package kubetest is an in-memory kube.Cluster for tests.
package kubetest

import (
	"context"
	"fmt"
	"sync"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Olian04/foray/config"
	"github.com/Olian04/foray/kube"
)

// Cluster records every call and replays scripted observations.
type Cluster struct {
	mu sync.Mutex
	// Calls is a chronological log such as "create Job foray-x".
	Calls []string
	// Created holds a copy of every created object, in order.
	Created []kube.Object
	// FailCreate makes Create fail for a kind.
	FailCreate map[kube.Kind]error
	// FailDelete makes Delete fail for a kind.
	FailDelete map[kube.Kind]error
	// Script is replayed by Observe. If it does not end with ObsDone, Observe
	// stays open until the Job is deleted or ctx ends.
	Script []kube.Observation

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

func (c *Cluster) Create(_ context.Context, obj kube.Object) (kube.Object, error) {
	c.init()
	k := kindOf(obj)
	c.call("create %s %s", k, obj.GetName())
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

func (c *Cluster) Unsuspend(_ context.Context, job string) error {
	c.call("unsuspend Job %s", job)
	return nil
}

func (c *Cluster) Delete(_ context.Context, kind kube.Kind, name string) error {
	c.init()
	c.call("delete %s %s", kind, name)
	if err := c.FailDelete[kind]; err != nil {
		return err
	}
	if kind == kube.KindJob {
		select {
		case <-c.jobDeleted:
		default:
			close(c.jobDeleted)
		}
	}
	return nil
}

func (c *Cluster) Observe(ctx context.Context, job string) (<-chan kube.Observation, error) {
	c.init()
	c.call("observe Job %s", job)
	out := make(chan kube.Observation)
	go func() {
		defer close(out)
		for _, o := range c.Script {
			select {
			case out <- o:
			case <-ctx.Done():
				return
			}
		}
		if n := len(c.Script); n > 0 && c.Script[n-1].Kind == kube.ObsDone {
			return
		}
		select {
		case <-c.jobDeleted:
		case <-ctx.Done():
		}
	}()
	return out, nil
}

// Find returns the first created object of type T, or nil.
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
	mu       sync.Mutex
	Clusters map[string]*Cluster
	Err      map[string]error
}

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
