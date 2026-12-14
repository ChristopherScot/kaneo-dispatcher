package main

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	typedbatchv1 "k8s.io/client-go/kubernetes/typed/batch/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

func newPodClient(ns string) (podClient, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return podClient{}, fmt.Errorf("in-cluster config: %w", err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return podClient{}, err
	}

	image := func(ctx context.Context) (string, error) {
		s, err := cs.AppsV1().Deployments(ns).Get(ctx, taskImageCache, metav1.GetOptions{})
		if err != nil {
			return "", fmt.Errorf("cannot read %s: %w", taskImageCache, err)
		}
		containers := s.Spec.Template.Spec.Containers
		if len(containers) != 1 || containers[0].Name != "cache" {
			return "", fmt.Errorf("%s must have a single cache container", taskImageCache)
		}
		return containers[0].Image, nil
	}
	jobs := cs.BatchV1().Jobs(ns)
	usage := func(ctx context.Context) (claudeUsage, error) {
		return readUsage(ctx, image, jobs, cs.CoreV1().Pods(ns))
	}
	return podClient{usage: usage, image: image, jobs: jobs, maps: cs.CoreV1().ConfigMaps(ns)}, nil
}

type podClient struct {
	usage usageReader
	image imageReader
	maps  typedcorev1.ConfigMapInterface
	jobs  typedbatchv1.JobInterface
}
