package k8s

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/Olian04/foray/kube"
)

const jobName = "foray-x"

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// drain reads observations until the channel closes.
func drain(t *testing.T, ch <-chan kube.Observation) []kube.Observation {
	t.Helper()
	var out []kube.Observation
	timeout := time.After(10 * time.Second)
	for {
		select {
		case o, ok := <-ch:
			if !ok {
				return out
			}
			out = append(out, o)
		case <-timeout:
			t.Fatal("observation stream did not end")
		}
	}
}

func setPod(t *testing.T, cs *fake.Clientset, mod func(*corev1.Pod)) {
	t.Helper()
	ctx := context.Background()
	p, err := cs.CoreV1().Pods(ns).Get(ctx, "p", metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		p = pod("p", jobName)
		mod(p)
		if _, err := cs.CoreV1().Pods(ns).Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		return
	}
	mod(p)
	if _, err := cs.CoreV1().Pods(ns).Update(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func setJob(t *testing.T, cs *fake.Clientset, mod func(*batchv1.Job)) {
	t.Helper()
	ctx := context.Background()
	j, err := cs.BatchV1().Jobs(ns).Get(ctx, jobName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mod(j)
	if _, err := cs.BatchV1().Jobs(ns).Update(ctx, j, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func waiting(reason, msg string) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		p.Status.Phase = corev1.PodPending
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: container, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: msg}}}}
	}
}

func running(p *corev1.Pod) {
	p.Status.Phase = corev1.PodRunning
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: container, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
}

func terminated(code int32, msg string) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		p.Status.Phase = corev1.PodSucceeded
		if code != 0 {
			p.Status.Phase = corev1.PodFailed
		}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: container, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Message: msg, Reason: "Completed"}}}}
	}
}

func jobCond(t batchv1.JobConditionType, reason, msg string) func(*batchv1.Job) {
	return func(j *batchv1.Job) {
		j.Status.Conditions = []batchv1.JobCondition{{Type: t, Status: corev1.ConditionTrue, Reason: reason, Message: msg}}
	}
}

func messages(obs []kube.Observation) (progress []string, logs []string, done *kube.Observation) {
	for i, o := range obs {
		switch o.Kind {
		case kube.ObsProgress:
			progress = append(progress, o.Message)
		case kube.ObsLog:
			logs = append(logs, o.Line)
		case kube.ObsDone:
			done = &obs[i]
			if i != len(obs)-1 {
				panic("ObsDone must be the last observation")
			}
		}
	}
	return
}

func TestObserveFullLifecycle(t *testing.T) {
	c, cs := newCluster(job(jobName))
	ch, err := c.Observe(ctxT(t), jobName)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		step := func() { time.Sleep(20 * time.Millisecond) }
		step()
		setPod(t, cs, waiting("ContainerCreating", ""))
		step()
		setPod(t, cs, waiting("ImagePullBackOff", "Back-off pulling image"))
		step()
		setPod(t, cs, running)
		step()
		setPod(t, cs, terminated(0, `{"n":1}`))
		setJob(t, cs, jobCond(batchv1.JobComplete, "", ""))
	}()
	progress, logs, done := messages(drain(t, ch))

	want := []string{"ContainerCreating", "ImagePullBackOff: Back-off pulling image", "Running"}
	if len(progress) != len(want) {
		t.Fatalf("progress = %v; want %v (each change once, no repeats)", progress, want)
	}
	for i := range want {
		if progress[i] != want[i] {
			t.Errorf("progress[%d] = %q; want %q", i, progress[i], want[i])
		}
	}
	if len(logs) != 1 || logs[0] != "fake logs" {
		t.Errorf("logs: %v", logs)
	}
	if done == nil || done.Phase != kube.PhaseSucceeded || *done.ExitCode != 0 || done.Result != `{"n":1}` {
		t.Fatalf("done: %+v", done)
	}
}

func TestObserveAlreadyFinishedStillDeliversLogsThenDone(t *testing.T) {
	c, _ := newCluster(
		job(jobName, func(j *batchv1.Job) { jobCond(batchv1.JobComplete, "", "")(j) }),
		pod("p", jobName, terminated(0, "ok")),
	)
	ch, err := c.Observe(ctxT(t), jobName)
	if err != nil {
		t.Fatal(err)
	}
	_, logs, done := messages(drain(t, ch))
	if len(logs) != 1 || done == nil || done.Phase != kube.PhaseSucceeded || done.Result != "ok" {
		t.Errorf("logs=%v done=%+v", logs, done)
	}
}

func TestObservePhases(t *testing.T) {
	cases := []struct {
		name       string
		cond       func(*batchv1.Job)
		pod        func(*corev1.Pod)
		wantPhase  kube.Phase
		wantExit   *int32
		wantReason string
	}{
		{"nonzero exit", jobCond(batchv1.JobFailed, "BackoffLimitExceeded", "Job has reached the specified backoff limit"), terminated(3, "boom"), kube.PhaseFailed, ptr[int32](3), "BackoffLimitExceeded"},
		{"deadline", jobCond(batchv1.JobFailed, "DeadlineExceeded", "Job was active longer than specified deadline"), running, kube.PhaseDeadlineExceeded, nil, "DeadlineExceeded"},
		{"deadline with no pod ever", jobCond(batchv1.JobFailed, "DeadlineExceeded", ""), nil, kube.PhaseDeadlineExceeded, nil, "DeadlineExceeded"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			objs := []runtime.Object{job(jobName, tc.cond)}
			if tc.pod != nil {
				objs = append(objs, pod("p", jobName, tc.pod))
			}
			c, _ := newCluster(objs...)
			ch, err := c.Observe(ctxT(t), jobName)
			if err != nil {
				t.Fatal(err)
			}
			_, _, done := messages(drain(t, ch))
			if done == nil || done.Phase != tc.wantPhase {
				t.Fatalf("done: %+v", done)
			}
			if (tc.wantExit == nil) != (done.ExitCode == nil) || (tc.wantExit != nil && *done.ExitCode != *tc.wantExit) {
				t.Errorf("exit code: %v", done.ExitCode)
			}
			if len(done.Reason) < len(tc.wantReason) || done.Reason[:len(tc.wantReason)] != tc.wantReason {
				t.Errorf("reason: %q", done.Reason)
			}
		})
	}
}

func ptr[T any](v T) *T { return &v }

func TestObserveUnschedulableProgress(t *testing.T) {
	c, _ := newCluster(job(jobName), pod("p", jobName, func(p *corev1.Pod) {
		p.Status.Phase = corev1.PodPending
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: "0/3 nodes available"}}
	}))
	ctx, cancel := context.WithCancel(ctxT(t))
	ch, err := c.Observe(ctx, jobName)
	if err != nil {
		t.Fatal(err)
	}
	o := <-ch
	if o.Kind != kube.ObsProgress || o.Message != "Unschedulable: 0/3 nodes available" {
		t.Errorf("first observation: %+v", o)
	}
	cancel()
	drain(t, ch)
}

func TestObserveMissingJob(t *testing.T) {
	c, _ := newCluster()
	if _, err := c.Observe(ctxT(t), "nope"); !errors.Is(err, kube.ErrNotFound) {
		t.Errorf("err = %v; want ErrNotFound", err)
	}
}

func TestObserveJobDeletedEndsStreamWithoutDone(t *testing.T) {
	c, cs := newCluster(job(jobName))
	ch, err := c.Observe(ctxT(t), jobName)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	if err := cs.BatchV1().Jobs(ns).Delete(context.Background(), jobName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	_, _, done := messages(drain(t, ch))
	if done != nil {
		t.Errorf("a deleted run has no terminal state, got %+v", done)
	}
}

func TestObserveContextCancelClosesStream(t *testing.T) {
	c, _ := newCluster(job(jobName))
	ctx, cancel := context.WithCancel(ctxT(t))
	ch, err := c.Observe(ctx, jobName)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	drain(t, ch) // TestMain's goleak verifies nothing is left running
}

func TestObserveToleratesTransientErrors(t *testing.T) {
	c, cs := newCluster(job(jobName, jobCond(batchv1.JobComplete, "", "")))
	var fails atomic.Int32
	cs.PrependReactor("get", "jobs", func(ktesting.Action) (bool, runtime.Object, error) {
		// The first Get (inside Observe's up-front check) succeeds; then fail
		// maxConsecutiveErrors-1 polls and recover.
		n := fails.Add(1)
		if n >= 2 && n < 2+maxConsecutiveErrors-1 {
			return true, nil, errors.New("flaky")
		}
		return false, nil, nil
	})
	ch, err := c.Observe(ctxT(t), jobName)
	if err != nil {
		t.Fatal(err)
	}
	_, _, done := messages(drain(t, ch))
	if done == nil || done.Phase != kube.PhaseSucceeded {
		t.Errorf("must survive %d failed polls, got %+v", maxConsecutiveErrors-1, done)
	}
}

func TestObserveGivesUpAfterRepeatedErrors(t *testing.T) {
	c, cs := newCluster(job(jobName))
	var calls atomic.Int32
	cs.PrependReactor("get", "jobs", func(ktesting.Action) (bool, runtime.Object, error) {
		if calls.Add(1) == 1 {
			return false, nil, nil
		}
		return true, nil, errors.New("down")
	})
	ch, err := c.Observe(ctxT(t), jobName)
	if err != nil {
		t.Fatal(err)
	}
	_, _, done := messages(drain(t, ch))
	if done != nil {
		t.Errorf("an unreachable cluster must end the stream without a terminal state: %+v", done)
	}
	if got := calls.Load(); got != 1+maxConsecutiveErrors {
		t.Errorf("polled %d times; want %d", got, 1+maxConsecutiveErrors)
	}
}

func TestObservePodListErrorCountsAsFailure(t *testing.T) {
	c, cs := newCluster(job(jobName))
	cs.PrependReactor("list", "pods", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("down") })
	ch, err := c.Observe(ctxT(t), jobName)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, done := messages(drain(t, ch)); done != nil {
		t.Errorf("unexpected terminal state %+v", done)
	}
}

func TestPodProgressAndHelpers(t *testing.T) {
	if got := podProgress(&corev1.Pod{}); got != "Pending" {
		t.Errorf("empty pod: %q", got)
	}
	if got := podProgress(&corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodSucceeded}}); got != "" {
		t.Errorf("finished pods report nothing: %q", got)
	}
	if containerStarted(&corev1.Pod{}) {
		t.Error("an empty pod has not started")
	}
}
