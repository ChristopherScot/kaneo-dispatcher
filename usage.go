package main

import (
	"cmp"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	typedbatchv1 "k8s.io/client-go/kubernetes/typed/batch/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"sigs.k8s.io/yaml"
)

//go:embed usage-job.yaml
var usageJobTemplate []byte

type usageReader func(context.Context) (claudeUsage, error)

// claudeUsage holds the share used in each rolling window, from 0 to 1.
type claudeUsage struct {
	FiveHour float64
	SevenDay float64
}

// allows is true when both windows have more than minRemaining left. The
// comparison is in whole basis points, so a reading exactly at the limit is
// decided the same way whatever the threshold, not by float rounding.
func (u claudeUsage) allows(minRemaining float64) bool {
	limit := basisPoints(1 - minRemaining)
	return basisPoints(u.FiveHour) < limit && basisPoints(u.SevenDay) < limit
}

func basisPoints(share float64) int64 { return int64(math.Round(share * 10000)) }

// parseUsage reads Claude Code's rate_limit_event line. A missing window is
// an error, never zero usage: the promotion gate must fail closed.
func parseUsage(line []byte) (claudeUsage, error) {
	type window struct {
		Utilization *float64 `json:"utilization"`
	}
	var event struct {
		Type string `json:"type"`
		Info struct {
			Windows struct {
				FiveHour window `json:"five_hour"`
				SevenDay window `json:"seven_day"`
			} `json:"unifiedWindows"`
		} `json:"rate_limit_info"`
	}
	if err := json.Unmarshal(line, &event); err != nil {
		return claudeUsage{}, fmt.Errorf("usage report: %w", err)
	}
	if event.Type != "rate_limit_event" {
		return claudeUsage{}, fmt.Errorf("usage report is a %q event", event.Type)
	}
	five, seven := event.Info.Windows.FiveHour.Utilization, event.Info.Windows.SevenDay.Utilization
	if five == nil || seven == nil {
		return claudeUsage{}, errors.New("usage report is missing five_hour or seven_day utilization")
	}
	// A share outside 0-1 most likely means the CLI changed units; failing
	// loudly beats holding every day for a reason nobody sees.
	for _, u := range []float64{*five, *seven} {
		if u < 0 || u > 1 {
			return claudeUsage{}, fmt.Errorf("usage report has utilization %v, want a share from 0 to 1", u)
		}
	}
	return claudeUsage{FiveHour: *five, SevenDay: *seven}, nil
}

// readUsage starts one short-lived Job. Its deadline and TTL also cover
// dispatcher restarts and a lost response to Create.
func readUsage(ctx context.Context, image imageReader, jobs typedbatchv1.JobInterface, pods typedcorev1.PodInterface) (claudeUsage, error) {
	var probe batchv1.Job
	if err := yaml.UnmarshalStrict(usageJobTemplate, &probe); err != nil {
		return claudeUsage{}, fmt.Errorf("usage Job template: %w", err)
	}
	if len(probe.Spec.Template.Spec.Containers) != 1 {
		return claudeUsage{}, errors.New("expected one container in usage Job template")
	}
	if probe.Spec.ActiveDeadlineSeconds == nil || *probe.Spec.ActiveDeadlineSeconds <= 0 {
		return claudeUsage{}, errors.New("missing usage Job deadline")
	}
	pinned, err := image.pinned(ctx)
	if err != nil {
		return claudeUsage{}, err
	}
	probe.Spec.Template.Spec.Containers[0].Image = pinned
	createCtx, cancel := context.WithTimeout(ctx, apiTimeout)
	job, err := jobs.Create(createCtx, &probe, metav1.CreateOptions{})
	cancel()
	if err != nil {
		return claudeUsage{}, fmt.Errorf("create usage Job: %w", err)
	}

	// Ask only for this Job's pod, even when two replicas probe at once.
	// The termination message is bounded by Kubernetes and needs no log access.
	selector := batchv1.ControllerUidLabel + "=" + string(job.UID)
	var usage claudeUsage
	timeout := time.Duration(*probe.Spec.ActiveDeadlineSeconds)*time.Second + time.Minute
	err = wait.PollUntilContextTimeout(ctx, 5*time.Second, timeout, true, func(ctx context.Context) (bool, error) {
		list, err := pods.List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil || len(list.Items) == 0 {
			return false, err
		}
		if len(list.Items) != 1 || !metav1.IsControlledBy(&list.Items[0], job) {
			return false, errors.New("expected exactly one pod owned by the usage Job")
		}
		status := list.Items[0].Status
		if status.Phase != corev1.PodFailed && status.Phase != corev1.PodSucceeded {
			return false, nil
		}
		for _, c := range status.ContainerStatuses {
			t := c.State.Terminated
			if c.Name != "usage" || t == nil {
				continue
			}
			if t.ExitCode != 0 || status.Phase != corev1.PodSucceeded {
				return false, fmt.Errorf("probe exited %d (%s)", t.ExitCode, cmp.Or(t.Reason, status.Reason, string(status.Phase)))
			}
			usage, err = parseUsage([]byte(t.Message))
			return err == nil, err
		}
		return false, fmt.Errorf("no terminated usage container (%s)", cmp.Or(status.Reason, string(status.Phase)))
	})
	if err != nil {
		return claudeUsage{}, fmt.Errorf("usage Job %s: %w", job.Name, err)
	}
	return usage, nil
}
