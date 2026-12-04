package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedappsv1 "k8s.io/client-go/kubernetes/typed/apps/v1"
	typedbatchv1 "k8s.io/client-go/kubernetes/typed/batch/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
	"k8s.io/client-go/util/retry"
)

// sessionSet is the StatefulSet the session pods belong to. Not an env
// knob like DISPATCH_NS: routes names pods by ordinal under this name,
// so a different name here would wake one workload and exec into
// another. One fact, one place.
const sessionSet = "claude-session"

// newPodClient talks to the API server directly, with the pod's own
// ServiceAccount: it execs into a session pod, and scales the set those
// pods belong to. The image is distroless and ships no kubectl, and the
// only thing a kubectl would have added is a process to parse the exit
// code of. Exec needs nothing but `create` on pods/exec: kubectl reads
// the pod first to pick a container, this names the pod and lets the API
// server pick. The wake needs `get` on the StatefulSet and `get`+`update`
// on its scale subresource; rbac.yaml grants exactly that, by name.
//
// The usage probe is the one exec whose output matters; it reuses the same
// stream with a bounded stdout instead of a second exec path.
func newPodClient(ns string) (podClient, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return podClient{}, fmt.Errorf("in-cluster config: %w", err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return podClient{}, err
	}

	var run streamExec = func(ctx context.Context, pod string, argv []string, stdout, stderr io.Writer) (int, error) {
		req := cs.CoreV1().RESTClient().Post().
			Resource("pods").Namespace(ns).Name(pod).SubResource("exec").
			VersionedParams(&corev1.PodExecOptions{
				Command: argv,
				Stdout:  true,
				Stderr:  true,
			}, scheme.ParameterCodec)
		ex, err := remotecommand.NewSPDYExecutor(cfg, http.MethodPost, req.URL())
		if err != nil {
			return 0, err
		}
		err = ex.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: stdout, Stderr: stderr})
		// The interface rather than the concrete CodeExitError, so this
		// keeps matching whether the library returns it by value or by
		// pointer. A non-zero exit is an answer, not a failure to ask.
		var exit utilexec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitStatus(), nil
		}
		return 0, err
	}
	// Output is discarded, as kubectl's was: what matters is the exit
	// code, and a launched run redirects its own output anyway.
	exec := func(ctx context.Context, pod string, argv []string) (int, error) {
		return run(ctx, pod, argv, io.Discard, io.Discard)
	}
	usage := func(ctx context.Context, pod string) (claudeUsage, error) {
		return readUsage(ctx, pod, run)
	}

	wake := func(ctx context.Context) error {
		return wakeSet(ctx, cs.AppsV1().StatefulSets(ns), int32(wakeReplicas()))
	}
	return podClient{exec: exec, wake: wake, usage: usage, jobs: cs.BatchV1().Jobs(ns), maps: cs.CoreV1().ConfigMaps(ns)}, nil
}

// podClient is everything the dispatcher reaches in the cluster: the
// session pods, and the runtime ConfigMaps beside them.
type podClient struct {
	exec  execer
	wake  waker
	usage usageReader
	maps  typedcorev1.ConfigMapInterface
	jobs  typedbatchv1.JobInterface
}

// The optional Job launcher names Jobs after the issued stage and command.
// Its worker holds a private lock, invisible from the session pod.
func (d *dispatcher) commandJobActive(ctx context.Context, command *workerCommand) (bool, error) {
	name := "kaneo-" + command.Stage + "-" + strings.ToLower(command.ID)
	job, err := d.jobs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check worker Job %s: %w", name, err)
	}
	for _, c := range job.Status.Conditions {
		if (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) && c.Status == corev1.ConditionTrue {
			return false, nil
		}
	}
	return true, nil
}

const (
	// wakeTimeout bounds a wake. A cold start legitimately takes minutes
	// - three pods pulling a 1.4 GB image - but one that cannot finish
	// must become a logged failure for the card, not a goroutine held
	// forever.
	//
	// The session-sleep CronJob's age guard is derived from this: a pod
	// younger than the guard may belong to a wake that has not reached
	// its first flock yet, so the guard must outlast the wait here plus
	// the exec. TestSleepCronOutwaitsTheWake holds the two together.
	wakeTimeout = 10 * time.Minute
	// wakePoll is how often a wake re-reads the set while waiting.
	wakePoll = 5 * time.Second
)

// wakeSet is `kubectl scale` followed by `kubectl rollout status`, which
// is what the Node dispatcher ran: scale the set up to want and return
// once it has settled there, or with the reason it did not within
// wakeTimeout.
//
// The scale is a read followed by a conditional write, retried on a
// conflict: two deliveries in one poll interval both read 0 and both
// write 3, and without the retry the loser would report "cannot scale"
// and drop its card for hours over an ordinary double move. A set that
// is already big enough is not written at all, so an awake set costs one
// read per dispatch.
func wakeSet(ctx context.Context, sets typedappsv1.StatefulSetInterface, want int32) error {
	ctx, cancel := context.WithTimeout(ctx, wakeTimeout)
	defer cancel()
	start := time.Now()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		scale, err := sets.GetScale(ctx, sessionSet, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("cannot read the scale of %s: %w", sessionSet, err)
		}
		if scale.Spec.Replicas >= want {
			return nil
		}
		scale.Spec.Replicas = want
		_, err = sets.UpdateScale(ctx, sessionSet, scale, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		return fmt.Errorf("cannot scale %s to %d: %w", sessionSet, want, err)
	}
	// The count is what a morning needs: an RBAC denial failed above with
	// its own message, so running out of time here is a pod that did not
	// start - an image pull against an unreachable ghcr, a node gone.
	// Whether the clock runs out inside the read or between two reads is
	// a timer race, so both end with this one line.
	var ready int32
	gaveUp := func() error {
		return fmt.Errorf("%s not ready after %s of waking (%d of %d ready): %w",
			sessionSet, time.Since(start).Round(time.Second), ready, want, ctx.Err())
	}
	tick := time.NewTicker(wakePoll)
	defer tick.Stop()
	for {
		s, err := sets.Get(ctx, sessionSet, metav1.GetOptions{})
		if err != nil {
			if ctx.Err() != nil {
				return gaveUp()
			}
			return fmt.Errorf("cannot read %s: %w", sessionSet, err)
		}
		if settled(s, want) {
			return nil
		}
		ready = s.Status.ReadyReplicas
		select {
		case <-ctx.Done():
			return gaveUp()
		case <-tick.C:
		}
	}
}

// settled respects a partition that intentionally holds running workers on
// an older revision. Waiting for revision equality there would time out
// every dispatch after an image update.
func settled(s *appsv1.StatefulSet, want int32) bool {
	st := s.Status
	if st.ObservedGeneration < s.Generation || st.ObservedGeneration == 0 || st.ReadyReplicas < want {
		return false
	}
	if s.Spec.UpdateStrategy.Type == appsv1.OnDeleteStatefulSetStrategyType {
		return true
	}
	if r := s.Spec.UpdateStrategy.RollingUpdate; r != nil && r.Partition != nil && *r.Partition > 0 {
		replicas := want
		if s.Spec.Replicas != nil {
			replicas = *s.Spec.Replicas
		}
		return st.UpdatedReplicas >= max(int32(0), replicas-*r.Partition)
	}
	return st.UpdateRevision == st.CurrentRevision
}
