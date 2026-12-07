package k8s

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Olian04/foray/kube"
)

// maxConsecutiveErrors is how many failed polls in a row Observe tolerates
// before it gives up and closes the stream (which core reports as a lost
// connection).
const maxConsecutiveErrors = 5

// Observe implements kube.Observer. It reads the Job and its pod every poll
// interval, reports pod phase changes as progress, streams the container's
// logs once it has started, and finishes with one terminal observation.
func (c *Cluster) Observe(ctx context.Context, job string) (<-chan kube.Observation, error) {
	if _, err := c.cs.BatchV1().Jobs(c.namespace).Get(ctx, job, metav1.GetOptions{}); err != nil {
		return nil, fmt.Errorf("observing Job %q: %w", job, mapErr(err))
	}
	out := make(chan kube.Observation, 16)
	o := &observer{c: c, job: job, out: out}
	go func() {
		defer close(out)
		defer o.logs.Wait() // never close out while the log goroutine may still send
		o.loop(ctx)
	}()
	return out, nil
}

type observer struct {
	c   *Cluster
	job string
	out chan<- kube.Observation

	lastProgress string
	logsStarted  bool
	logsDone     chan struct{}
	logs         sync.WaitGroup
}

func (o *observer) send(ctx context.Context, ob kube.Observation) bool {
	if ob.Time.IsZero() {
		ob.Time = time.Now()
	}
	select {
	case o.out <- ob:
		return true
	case <-ctx.Done():
		return false
	}
}

func (o *observer) loop(ctx context.Context) {
	ticker := time.NewTicker(o.c.poll)
	defer ticker.Stop()
	failures := 0
	for {
		stop, err := o.step(ctx)
		switch {
		case stop:
			return
		case err != nil:
			if failures++; failures >= maxConsecutiveErrors {
				return
			}
		default:
			failures = 0
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// step performs one poll. It reports stop=true when the stream is over.
func (o *observer) step(ctx context.Context) (stop bool, err error) {
	j, err := o.c.cs.BatchV1().Jobs(o.c.namespace).Get(ctx, o.job, metav1.GetOptions{})
	if err != nil {
		if errors.Is(mapErr(err), kube.ErrNotFound) {
			return true, nil // deleted: the stream just ends
		}
		return false, err
	}
	pod, err := o.c.podFor(ctx, o.job)
	if err != nil {
		return false, err
	}

	if pod != nil {
		if msg := podProgress(pod); msg != "" && msg != o.lastProgress {
			o.lastProgress = msg
			if !o.send(ctx, kube.Observation{Kind: kube.ObsProgress, Message: msg}) {
				return true, nil
			}
		}
		if !o.logsStarted && containerStarted(pod) {
			o.startLogs(ctx, pod.Name)
		}
	}

	if done := doneObservation(j, pod); done != nil {
		o.drainLogs(ctx)
		o.send(ctx, *done)
		return true, nil
	}
	return false, nil
}

func (o *observer) startLogs(ctx context.Context, pod string) {
	o.logsStarted = true
	o.logsDone = make(chan struct{})
	o.logs.Add(1)
	go func() {
		defer o.logs.Done()
		defer close(o.logsDone)
		rc, err := o.c.cs.CoreV1().Pods(o.c.namespace).GetLogs(pod, &corev1.PodLogOptions{Container: container, Follow: true}).Stream(ctx)
		if err != nil {
			o.send(ctx, kube.Observation{Kind: kube.ObsProgress, Message: fmt.Sprintf("could not read logs: %v", err)})
			return
		}
		defer func() { _ = rc.Close() }()
		sc := bufio.NewScanner(rc)
		sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
		for sc.Scan() {
			if !o.send(ctx, kube.Observation{Kind: kube.ObsLog, Stream: kube.StreamOutput, Line: sc.Text()}) {
				return
			}
		}
		if err := sc.Err(); err != nil && ctx.Err() == nil {
			o.send(ctx, kube.Observation{Kind: kube.ObsProgress, Message: fmt.Sprintf("log stream ended early: %v", err)})
		}
	}()
}

// drainLogs waits for the log stream to finish so no output is lost behind the
// terminal observation, but never longer than the settle time.
func (o *observer) drainLogs(ctx context.Context) {
	if !o.logsStarted {
		return
	}
	t := time.NewTimer(o.c.settle)
	defer t.Stop()
	select {
	case <-o.logsDone:
	case <-t.C:
	case <-ctx.Done():
	}
}

// podProgress summarises why a pod is not yet running, or "Running".
func podProgress(p *corev1.Pod) string {
	switch p.Status.Phase {
	case corev1.PodRunning:
		return "Running"
	case corev1.PodSucceeded, corev1.PodFailed:
		return ""
	}
	for _, cs := range p.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil && w.Reason != "" {
			if w.Message != "" {
				return w.Reason + ": " + w.Message
			}
			return w.Reason
		}
	}
	for _, cond := range p.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason != "" {
			return cond.Reason + ": " + cond.Message
		}
	}
	return "Pending"
}

func containerStarted(p *corev1.Pod) bool {
	if p.Status.Phase == corev1.PodRunning || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
		return true
	}
	for _, cs := range containerStatuses(p) {
		if cs.State.Running != nil || cs.State.Terminated != nil {
			return true
		}
	}
	return false
}

func containerStatuses(p *corev1.Pod) []corev1.ContainerStatus {
	var out []corev1.ContainerStatus
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == container {
			out = append(out, cs)
		}
	}
	return out
}

// doneObservation returns the terminal observation if the Job has finished.
func doneObservation(j *batchv1.Job, pod *corev1.Pod) *kube.Observation {
	d := &kube.Observation{Kind: kube.ObsDone}
	switch {
	case condition(j, batchv1.JobComplete) != nil:
		d.Phase = kube.PhaseSucceeded
	case condition(j, batchv1.JobFailed) != nil:
		f := condition(j, batchv1.JobFailed)
		d.Phase = kube.PhaseFailed
		if f.Reason == "DeadlineExceeded" {
			d.Phase = kube.PhaseDeadlineExceeded
		}
		d.Reason = f.Reason
		if f.Message != "" {
			d.Reason += ": " + f.Message
		}
	default:
		return nil
	}
	if pod != nil {
		for _, cs := range containerStatuses(pod) {
			if t := cs.State.Terminated; t != nil {
				code := t.ExitCode
				d.ExitCode = &code
				d.Result = t.Message
				if d.Reason == "" && t.Reason != "" && t.Reason != "Completed" {
					d.Reason = t.Reason
				}
			}
		}
	}
	return d
}
