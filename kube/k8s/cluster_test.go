package k8s

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	authv1 "k8s.io/api/authorization/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/version"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/Olian04/foray/kube"
	"github.com/Olian04/foray/plan"
)

const ns = "foray"

func newCluster(objs ...runtime.Object) (*Cluster, *fake.Clientset) {
	cs := fake.NewSimpleClientset(objs...)
	return New(cs, ns, WithPollInterval(2*time.Millisecond), WithLogSettle(500*time.Millisecond)), cs
}

func meta(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Name: name, Namespace: ns} }

func job(name string, mods ...func(*batchv1.Job)) *batchv1.Job {
	j := &batchv1.Job{ObjectMeta: meta(name)}
	j.Labels = map[string]string{plan.LabelManagedBy: plan.ManagedByValue, plan.LabelRunID: "r-" + name, plan.LabelLaunchID: "l1"}
	j.Annotations = map[string]string{plan.AnnotationScript: "a.py", plan.AnnotationDeploy: "alice"}
	for _, m := range mods {
		m(j)
	}
	return j
}

func TestCreateEveryKind(t *testing.T) {
	c, cs := newCluster()
	objs := []kube.Object{
		&batchv1.Job{ObjectMeta: meta("j")},
		&corev1.ConfigMap{ObjectMeta: meta("cm")},
		&corev1.Secret{ObjectMeta: meta("s")},
		&corev1.ServiceAccount{ObjectMeta: meta("sa")},
		&rbacv1.Role{ObjectMeta: meta("r")},
		&rbacv1.RoleBinding{ObjectMeta: meta("rb")},
	}
	for _, o := range objs {
		got, err := c.Create(context.Background(), o)
		if err != nil || got.GetName() != o.GetName() {
			t.Fatalf("Create %T: %v", o, err)
		}
	}
	if _, err := cs.BatchV1().Jobs(ns).Get(context.Background(), "j", metav1.GetOptions{}); err != nil {
		t.Error("job not stored")
	}
	if _, err := cs.RbacV1().RoleBindings(ns).Get(context.Background(), "rb", metav1.GetOptions{}); err != nil {
		t.Error("rolebinding not stored")
	}
}

func TestCreateRejectsWrongNamespaceAndUnsupportedType(t *testing.T) {
	c, _ := newCluster()
	wrong := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "other"}}
	if _, err := c.Create(context.Background(), wrong); err == nil || !strings.Contains(err.Error(), "namespace") {
		t.Errorf("namespace mismatch: %v", err)
	}
	if _, err := c.Create(context.Background(), &corev1.Pod{ObjectMeta: meta("p")}); err == nil || !strings.Contains(err.Error(), "unsupported") {
		t.Errorf("unsupported type: %v", err)
	}
}

func TestErrorMapping(t *testing.T) {
	c, cs := newCluster(&corev1.ConfigMap{ObjectMeta: meta("dup")})
	_, err := c.Create(context.Background(), &corev1.ConfigMap{ObjectMeta: meta("dup")})
	if !errors.Is(err, kube.ErrAlreadyExists) || !apierrors.IsAlreadyExists(err) {
		t.Errorf("already exists must match the sentinel and the API error: %v", err)
	}
	err = c.Delete(context.Background(), kube.KindJob, "missing")
	if !errors.Is(err, kube.ErrNotFound) || !apierrors.IsNotFound(err) {
		t.Errorf("not found: %v", err)
	}
	cs.PrependReactor("create", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "s", errors.New("no"))
	})
	_, err = c.Create(context.Background(), &corev1.Secret{ObjectMeta: meta("s")})
	if !errors.Is(err, kube.ErrForbidden) {
		t.Errorf("forbidden: %v", err)
	}
	cs.PrependReactor("create", "roles", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("boom")
	})
	_, err = c.Create(context.Background(), &rbacv1.Role{ObjectMeta: meta("r")})
	if err == nil || errors.Is(err, kube.ErrNotFound) || errors.Is(err, kube.ErrForbidden) || errors.Is(err, kube.ErrAlreadyExists) {
		t.Errorf("unknown errors must pass through unclassified: %v", err)
	}
	if mapErr(nil) != nil {
		t.Error("mapErr(nil) must be nil")
	}
}

func TestDryRunSendsDryRunAndPersistsNothing(t *testing.T) {
	c, cs := newCluster()
	var seen []string
	cs.PrependReactor("create", "jobs", func(a ktesting.Action) (bool, runtime.Object, error) {
		ca := a.(ktesting.CreateActionImpl)
		seen = ca.CreateOptions.DryRun
		return true, ca.GetObject(), nil // handled: not stored
	})
	if err := c.DryRun(context.Background(), &batchv1.Job{ObjectMeta: meta("j")}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0] != metav1.DryRunAll {
		t.Errorf("dry run options: %v", seen)
	}
	// A real Create must NOT carry dry-run.
	if _, err := c.Create(context.Background(), &batchv1.Job{ObjectMeta: meta("j2")}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 0 {
		t.Errorf("Create must not set DryRun, got %v", seen)
	}
}

func TestUnsuspend(t *testing.T) {
	yes := true
	c, cs := newCluster(job("j", func(j *batchv1.Job) { j.Spec.Suspend = &yes }))
	if err := c.Unsuspend(context.Background(), "j"); err != nil {
		t.Fatal(err)
	}
	got, _ := cs.BatchV1().Jobs(ns).Get(context.Background(), "j", metav1.GetOptions{})
	if got.Spec.Suspend == nil || *got.Spec.Suspend {
		t.Errorf("suspend = %v", got.Spec.Suspend)
	}
	if err := c.Unsuspend(context.Background(), "missing"); !errors.Is(err, kube.ErrNotFound) {
		t.Errorf("missing job: %v", err)
	}
}

func TestDeleteUsesBackgroundPropagation(t *testing.T) {
	c, cs := newCluster(job("j"), &corev1.Secret{ObjectMeta: meta("s")})
	var jobPolicy *metav1.DeletionPropagation
	cs.PrependReactor("delete", "jobs", func(a ktesting.Action) (bool, runtime.Object, error) {
		jobPolicy = a.(ktesting.DeleteActionImpl).DeleteOptions.PropagationPolicy
		return false, nil, nil // let the tracker delete it
	})
	if err := c.Delete(context.Background(), kube.KindJob, "j"); err != nil {
		t.Fatal(err)
	}
	if jobPolicy == nil || *jobPolicy != metav1.DeletePropagationBackground {
		t.Errorf("job delete must cascade in the background, got %v", jobPolicy)
	}
	for _, k := range []kube.Kind{kube.KindSecret} {
		if err := c.Delete(context.Background(), k, "s"); err != nil {
			t.Errorf("delete %s: %v", k, err)
		}
	}
	if err := c.Delete(context.Background(), kube.Kind("Pod"), "x"); err == nil {
		t.Error("unsupported kind must fail")
	}
}

func TestDeleteEveryKind(t *testing.T) {
	c, _ := newCluster(
		&corev1.ConfigMap{ObjectMeta: meta("a")}, &corev1.ServiceAccount{ObjectMeta: meta("a")},
		&rbacv1.Role{ObjectMeta: meta("a")}, &rbacv1.RoleBinding{ObjectMeta: meta("a")},
	)
	for _, k := range []kube.Kind{kube.KindConfigMap, kube.KindServiceAccount, kube.KindRole, kube.KindRoleBinding} {
		if err := c.Delete(context.Background(), k, "a"); err != nil {
			t.Errorf("delete %s: %v", k, err)
		}
	}
}

func TestListFiltersStatesAndOrder(t *testing.T) {
	yes := true
	now := time.Now()
	complete := []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	failed := []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
	other := job("other", func(j *batchv1.Job) { j.Labels = map[string]string{"app": "x"} }) // not foray's
	c, _ := newCluster(
		job("c-running", func(j *batchv1.Job) { j.CreationTimestamp = metav1.NewTime(now.Add(-1 * time.Minute)) }),
		job("a-suspended", func(j *batchv1.Job) {
			j.Spec.Suspend = &yes
			j.CreationTimestamp = metav1.NewTime(now.Add(-3 * time.Minute))
		}),
		job("b-done", func(j *batchv1.Job) {
			j.Status.Conditions = complete
			j.CreationTimestamp = metav1.NewTime(now.Add(-2 * time.Minute))
		}),
		job("d-failed", func(j *batchv1.Job) {
			j.Status.Conditions = failed
			j.Labels[plan.LabelLaunchID] = "l2"
			j.CreationTimestamp = metav1.NewTime(now)
		}),
		other,
	)
	all, err := c.List(context.Background(), kube.Selector{})
	if err != nil {
		t.Fatal(err)
	}
	var names, states []string
	for _, r := range all {
		names = append(names, r.Name)
		states = append(states, string(r.State))
	}
	if got := strings.Join(names, ","); got != "a-suspended,b-done,c-running,d-failed" {
		t.Errorf("order/filter: %s", got)
	}
	if got := strings.Join(states, ","); got != "suspended,succeeded,running,failed" {
		t.Errorf("states: %s", got)
	}
	if all[0].RunID != "r-a-suspended" || all[0].Script != "a.py" || all[0].Deployer != "alice" || all[0].LaunchID != "l1" {
		t.Errorf("fields: %+v", all[0])
	}
	byLaunch, _ := c.List(context.Background(), kube.Selector{LaunchID: "l2"})
	if len(byLaunch) != 1 || byLaunch[0].Name != "d-failed" {
		t.Errorf("launch selector: %+v", byLaunch)
	}
	byRun, _ := c.List(context.Background(), kube.Selector{RunID: "r-b-done"})
	if len(byRun) != 1 || byRun[0].Name != "b-done" {
		t.Errorf("run selector: %+v", byRun)
	}
}

func TestListError(t *testing.T) {
	c, cs := newCluster()
	cs.PrependReactor("list", "jobs", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("down") })
	if _, err := c.List(context.Background(), kube.Selector{}); err == nil {
		t.Error("expected error")
	}
}

func pod(name, jobName string, mods ...func(*corev1.Pod)) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: meta(name)}
	p.Labels = map[string]string{"job-name": jobName}
	for _, m := range mods {
		m(p)
	}
	return p
}

func TestLogs(t *testing.T) {
	c, _ := newCluster(job("j"), pod("p-old", "j", func(p *corev1.Pod) { p.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour)) }), pod("p-new", "j"))
	rc, err := c.Logs(context.Background(), "j", kube.LogOptions{Follow: true, Since: 1500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	b, _ := io.ReadAll(rc)
	if !strings.Contains(string(b), "fake logs") {
		t.Errorf("logs: %q", b)
	}
	if _, err := c.Logs(context.Background(), "nopods", kube.LogOptions{}); !errors.Is(err, kube.ErrNotFound) {
		t.Errorf("no pod yet should be ErrNotFound: %v", err)
	}
}

func TestLogsPodListError(t *testing.T) {
	c, cs := newCluster()
	cs.PrependReactor("list", "pods", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("down") })
	if _, err := c.Logs(context.Background(), "j", kube.LogOptions{}); err == nil {
		t.Error("expected error")
	}
}

func allowAllBut(denied string) ktesting.ReactionFunc {
	return func(a ktesting.Action) (bool, runtime.Object, error) {
		review := a.(ktesting.CreateAction).GetObject().(*authv1.SelfSubjectAccessReview)
		ra := review.Spec.ResourceAttributes
		review.Status.Allowed = ra.Verb+" "+ra.Resource != denied
		if !review.Status.Allowed {
			review.Status.Reason = "RBAC: no rule"
		}
		return true, review, nil
	}
}

func TestProbe(t *testing.T) {
	c, cs := newCluster(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	cs.Discovery().(*fakediscovery.FakeDiscovery).FakedServerVersion = &version.Info{GitVersion: "v1.30.2"}
	cs.PrependReactor("create", "selfsubjectaccessreviews", allowAllBut("delete jobs"))
	p, err := c.Probe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if p.ServerVersion != "v1.30.2" || !p.NamespaceExists {
		t.Errorf("probe: %+v", p)
	}
	var denied []string
	var optional int
	for _, ck := range p.Checks {
		if !ck.Allowed {
			denied = append(denied, ck.Verb+" "+ck.Resource)
			if ck.Reason == "" {
				t.Error("the server's reason must be carried through")
			}
		}
		if ck.Optional {
			optional++
		}
	}
	if len(denied) != 1 || denied[0] != "delete jobs" {
		t.Errorf("denied: %v", denied)
	}
	if optional != 3 {
		t.Errorf("RBAC checks must be optional, got %d optional", optional)
	}
}

func TestProbeMissingNamespaceAndErrors(t *testing.T) {
	c, cs := newCluster()
	cs.PrependReactor("create", "selfsubjectaccessreviews", allowAllBut(""))
	p, err := c.Probe(context.Background())
	if err != nil || p.NamespaceExists {
		t.Errorf("missing namespace: %+v %v", p, err)
	}
	cs.PrependReactor("create", "selfsubjectaccessreviews", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("down")
	})
	if _, err := c.Probe(context.Background()); err == nil {
		t.Error("review failure must surface")
	}
	c2, cs2 := newCluster()
	cs2.PrependReactor("get", "namespaces", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "namespaces"}, ns, errors.New("no"))
	})
	if _, err := c2.Probe(context.Background()); !errors.Is(err, kube.ErrForbidden) {
		t.Errorf("namespace forbidden: %v", err)
	}
}

func TestEnsureNamespace(t *testing.T) {
	c, cs := newCluster()
	created, err := c.EnsureNamespace(context.Background())
	if err != nil || !created {
		t.Fatalf("created=%v err=%v", created, err)
	}
	got, _ := cs.CoreV1().Namespaces().Get(context.Background(), ns, metav1.GetOptions{})
	if got.Labels[plan.LabelManagedBy] != plan.ManagedByValue {
		t.Errorf("labels: %v", got.Labels)
	}
	if created, err := c.EnsureNamespace(context.Background()); err != nil || created {
		t.Errorf("second call: created=%v err=%v", created, err)
	}

	// Lost a race: Get says missing, Create says it exists.
	c2, cs2 := newCluster()
	cs2.PrependReactor("create", "namespaces", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "namespaces"}, ns)
	})
	if created, err := c2.EnsureNamespace(context.Background()); err != nil || created {
		t.Errorf("race: created=%v err=%v", created, err)
	}

	c3, cs3 := newCluster()
	cs3.PrependReactor("create", "namespaces", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "namespaces"}, ns, errors.New("no"))
	})
	if _, err := c3.EnsureNamespace(context.Background()); !errors.Is(err, kube.ErrForbidden) {
		t.Errorf("forbidden: %v", err)
	}
	c4, cs4 := newCluster()
	cs4.PrependReactor("get", "namespaces", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("down") })
	if _, err := c4.EnsureNamespace(context.Background()); err == nil {
		t.Error("get failure must surface")
	}
}

func TestOptionsIgnoreNonsense(t *testing.T) {
	c := New(fake.NewSimpleClientset(), ns, WithPollInterval(0), WithLogSettle(-1))
	if c.poll != defaultPoll || c.settle != defaultSettle {
		t.Errorf("poll=%v settle=%v", c.poll, c.settle)
	}
}
