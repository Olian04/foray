// Package k8s implements kube.Cluster on client-go.
package k8s

import (
	"context"
	"fmt"
	"io"
	"sort"
	"time"

	authv1 "k8s.io/api/authorization/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/Olian04/foray/kube"
	"github.com/Olian04/foray/plan"
)

var _ kube.Cluster = (*Cluster)(nil)

const (
	defaultPoll   = time.Second
	defaultSettle = 5 * time.Second
	// container is the name of the script container in every run's pod.
	container = "script"
)

// Cluster is one target: a client plus a namespace.
type Cluster struct {
	cs        kubernetes.Interface
	namespace string
	poll      time.Duration
	settle    time.Duration
}

// Option configures a Cluster.
type Option func(*Cluster)

// WithPollInterval sets how often Observe reads cluster state. Observe polls
// instead of watching: it needs no resourceVersion bookkeeping or reconnect
// logic, and a second of latency is irrelevant for runs that last minutes.
func WithPollInterval(d time.Duration) Option {
	return func(c *Cluster) {
		if d > 0 {
			c.poll = d
		}
	}
}

// WithLogSettle sets how long Observe waits, after a run ends, for its log
// stream to drain before reporting the terminal state.
func WithLogSettle(d time.Duration) Option {
	return func(c *Cluster) {
		if d >= 0 {
			c.settle = d
		}
	}
}

// New returns a Cluster that works in namespace using cs.
func New(cs kubernetes.Interface, namespace string, opts ...Option) *Cluster {
	c := &Cluster{cs: cs, namespace: namespace, poll: defaultPoll, settle: defaultSettle}
	for _, o := range opts {
		o(c)
	}
	return c
}

// Create implements kube.Launcher.
func (c *Cluster) Create(ctx context.Context, obj kube.Object) (kube.Object, error) {
	return c.create(ctx, obj, metav1.CreateOptions{})
}

// DryRun implements kube.Launcher using server-side dry-run.
func (c *Cluster) DryRun(ctx context.Context, obj kube.Object) error {
	_, err := c.create(ctx, obj, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
	return err
}

func (c *Cluster) create(ctx context.Context, obj kube.Object, opts metav1.CreateOptions) (kube.Object, error) {
	if ns := obj.GetNamespace(); ns != c.namespace {
		return nil, fmt.Errorf("object %q is in namespace %q but this target's namespace is %q", obj.GetName(), ns, c.namespace)
	}
	var (
		out kube.Object
		err error
	)
	switch o := obj.(type) {
	case *batchv1.Job:
		out, err = c.cs.BatchV1().Jobs(c.namespace).Create(ctx, o, opts)
	case *corev1.ConfigMap:
		out, err = c.cs.CoreV1().ConfigMaps(c.namespace).Create(ctx, o, opts)
	case *corev1.Secret:
		out, err = c.cs.CoreV1().Secrets(c.namespace).Create(ctx, o, opts)
	case *corev1.ServiceAccount:
		out, err = c.cs.CoreV1().ServiceAccounts(c.namespace).Create(ctx, o, opts)
	case *rbacv1.Role:
		out, err = c.cs.RbacV1().Roles(c.namespace).Create(ctx, o, opts)
	case *rbacv1.RoleBinding:
		out, err = c.cs.RbacV1().RoleBindings(c.namespace).Create(ctx, o, opts)
	default:
		return nil, fmt.Errorf("unsupported object type %T", obj)
	}
	if err != nil {
		return nil, fmt.Errorf("creating %T %q: %w", obj, obj.GetName(), mapErr(err))
	}
	return out, nil
}

// Unsuspend implements kube.Launcher.
func (c *Cluster) Unsuspend(ctx context.Context, job string) error {
	patch := []byte(`{"spec":{"suspend":false}}`)
	if _, err := c.cs.BatchV1().Jobs(c.namespace).Patch(ctx, job, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("starting Job %q: %w", job, mapErr(err))
	}
	return nil
}

// Delete implements kube.Launcher. Jobs are deleted with background
// propagation so everything they own goes with them.
func (c *Cluster) Delete(ctx context.Context, kind kube.Kind, name string) error {
	bg := metav1.DeletePropagationBackground
	opts := metav1.DeleteOptions{PropagationPolicy: &bg}
	var err error
	switch kind {
	case kube.KindJob:
		err = c.cs.BatchV1().Jobs(c.namespace).Delete(ctx, name, opts)
	case kube.KindConfigMap:
		err = c.cs.CoreV1().ConfigMaps(c.namespace).Delete(ctx, name, opts)
	case kube.KindSecret:
		err = c.cs.CoreV1().Secrets(c.namespace).Delete(ctx, name, opts)
	case kube.KindServiceAccount:
		err = c.cs.CoreV1().ServiceAccounts(c.namespace).Delete(ctx, name, opts)
	case kube.KindRole:
		err = c.cs.RbacV1().Roles(c.namespace).Delete(ctx, name, opts)
	case kube.KindRoleBinding:
		err = c.cs.RbacV1().RoleBindings(c.namespace).Delete(ctx, name, opts)
	default:
		return fmt.Errorf("unsupported kind %q", kind)
	}
	if err != nil {
		return fmt.Errorf("deleting %s %q: %w", kind, name, mapErr(err))
	}
	return nil
}

// List implements kube.Inventory.
func (c *Cluster) List(ctx context.Context, sel kube.Selector) ([]kube.RunInfo, error) {
	selector := plan.LabelManagedBy + "=" + plan.ManagedByValue
	if sel.LaunchID != "" {
		selector += "," + plan.LabelLaunchID + "=" + sel.LaunchID
	}
	if sel.RunID != "" {
		selector += "," + plan.LabelRunID + "=" + sel.RunID
	}
	jobs, err := c.cs.BatchV1().Jobs(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("listing runs: %w", mapErr(err))
	}
	out := make([]kube.RunInfo, 0, len(jobs.Items))
	for i := range jobs.Items {
		out = append(out, runInfo(&jobs.Items[i]))
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

func runInfo(j *batchv1.Job) kube.RunInfo {
	return kube.RunInfo{
		Name:      j.Name,
		RunID:     j.Labels[plan.LabelRunID],
		LaunchID:  j.Labels[plan.LabelLaunchID],
		Script:    j.Annotations[plan.AnnotationScript],
		Deployer:  j.Annotations[plan.AnnotationDeploy],
		CreatedAt: j.CreationTimestamp.Time,
		State:     stateOf(j),
	}
}

func stateOf(j *batchv1.Job) kube.RunState {
	switch {
	case condition(j, batchv1.JobComplete) != nil:
		return kube.StateSucceeded
	case condition(j, batchv1.JobFailed) != nil:
		return kube.StateFailed
	case j.Spec.Suspend != nil && *j.Spec.Suspend:
		return kube.StateSuspended
	default:
		return kube.StateRunning
	}
}

// condition returns the Job's condition of the given type if it is true.
func condition(j *batchv1.Job, t batchv1.JobConditionType) *batchv1.JobCondition {
	for i := range j.Status.Conditions {
		if c := &j.Status.Conditions[i]; c.Type == t && c.Status == corev1.ConditionTrue {
			return c
		}
	}
	return nil
}

// Logs implements kube.Inventory.
func (c *Cluster) Logs(ctx context.Context, job string, opts kube.LogOptions) (io.ReadCloser, error) {
	pod, err := c.podFor(ctx, job)
	if err != nil {
		return nil, err
	}
	if pod == nil {
		return nil, fmt.Errorf("run %q has no pod yet: %w", job, kube.ErrNotFound)
	}
	lo := &corev1.PodLogOptions{Container: container, Follow: opts.Follow}
	if opts.Since > 0 {
		secs := int64(opts.Since / time.Second)
		if secs < 1 {
			secs = 1
		}
		lo.SinceSeconds = &secs
	}
	rc, err := c.cs.CoreV1().Pods(c.namespace).GetLogs(pod.Name, lo).Stream(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading logs of %q: %w", pod.Name, mapErr(err))
	}
	return rc, nil
}

// podFor returns the newest pod of the Job, or nil if none exists yet.
func (c *Cluster) podFor(ctx context.Context, job string) (*corev1.Pod, error) {
	pods, err := c.cs.CoreV1().Pods(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: "job-name=" + job})
	if err != nil {
		return nil, fmt.Errorf("listing pods of %q: %w", job, mapErr(err))
	}
	var newest *corev1.Pod
	for i := range pods.Items {
		p := &pods.Items[i]
		if newest == nil || p.CreationTimestamp.After(newest.CreationTimestamp.Time) {
			newest = p
		}
	}
	return newest, nil
}

// checks are the permissions foray needs in the target namespace.
var checks = []struct {
	group, resource, sub, verb string
	optional                   bool
}{
	{"batch", "jobs", "", "create", false},
	{"batch", "jobs", "", "get", false},
	{"batch", "jobs", "", "list", false},
	{"batch", "jobs", "", "patch", false},
	{"batch", "jobs", "", "delete", false},
	{"", "configmaps", "", "create", false},
	{"", "secrets", "", "create", false},
	{"", "secrets", "", "delete", false},
	{"", "pods", "", "list", false},
	{"", "pods", "log", "get", false},
	{"", "serviceaccounts", "", "create", true},
	{"rbac.authorization.k8s.io", "roles", "", "create", true},
	{"rbac.authorization.k8s.io", "rolebindings", "", "create", true},
}

// Probe implements kube.Prober.
func (c *Cluster) Probe(ctx context.Context) (kube.Probe, error) {
	var p kube.Probe
	v, err := c.cs.Discovery().ServerVersion()
	if err != nil {
		return p, fmt.Errorf("contacting the cluster: %w", err)
	}
	p.ServerVersion = v.GitVersion

	_, err = c.cs.CoreV1().Namespaces().Get(ctx, c.namespace, metav1.GetOptions{})
	switch {
	case err == nil:
		p.NamespaceExists = true
	case apierrors.IsNotFound(err):
	default:
		return p, fmt.Errorf("checking namespace %q: %w", c.namespace, mapErr(err))
	}

	for _, ck := range checks {
		res := ck.resource
		if ck.sub != "" {
			res += "/" + ck.sub
		}
		review := &authv1.SelfSubjectAccessReview{Spec: authv1.SelfSubjectAccessReviewSpec{
			ResourceAttributes: &authv1.ResourceAttributes{Namespace: c.namespace, Verb: ck.verb, Group: ck.group, Resource: ck.resource, Subresource: ck.sub},
		}}
		got, err := c.cs.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, review, metav1.CreateOptions{})
		if err != nil {
			return p, fmt.Errorf("checking permission to %s %s: %w", ck.verb, res, mapErr(err))
		}
		p.Checks = append(p.Checks, kube.Check{
			Group: ck.group, Resource: res, Verb: ck.verb, Optional: ck.optional,
			Allowed: got.Status.Allowed, Reason: got.Status.Reason,
		})
	}
	return p, nil
}

// EnsureNamespace implements kube.Prober.
func (c *Cluster) EnsureNamespace(ctx context.Context) (bool, error) {
	_, err := c.cs.CoreV1().Namespaces().Get(ctx, c.namespace, metav1.GetOptions{})
	if err == nil {
		return false, nil
	}
	if !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("checking namespace %q: %w", c.namespace, mapErr(err))
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: c.namespace, Labels: map[string]string{plan.LabelManagedBy: plan.ManagedByValue}}}
	if _, err := c.cs.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{}); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return false, nil // lost a race with someone else; it exists now
		}
		return false, fmt.Errorf("creating namespace %q: %w", c.namespace, mapErr(err))
	}
	return true, nil
}
