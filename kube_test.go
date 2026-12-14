package main

import (
	"os"
	"slices"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// The dispatcher can run Jobs and read their pinned image. Session
// control must remain unavailable even during an image rollback.
func TestDispatcherRole(t *testing.T) {
	data, err := os.ReadFile("rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var role rbacv1.Role
	if err := yaml.UnmarshalStrict(data, &role); err != nil {
		t.Fatal(err)
	}
	jobs, cache := false, false
	for _, rule := range role.Rules {
		for _, resource := range rule.Resources {
			switch resource {
			case "deployments":
				cache = true
				if !slices.Equal(rule.APIGroups, []string{"apps"}) || !slices.Equal(rule.ResourceNames, []string{taskImageCache}) || !slices.Equal(rule.Verbs, []string{"get"}) {
					t.Errorf("unexpected image cache permissions: %+v", rule)
				}
			case "jobs":
				jobs = true
				for _, verb := range []string{"create", "get", "delete"} {
					if !slices.Contains(rule.Verbs, verb) {
						t.Errorf("missing %s on jobs", verb)
					}
				}
			case "pods/exec", "statefulsets", "statefulsets/scale", "*":
				t.Errorf("unexpected session permission: %+v", rule)
			}
		}
	}
	if !jobs || !cache {
		t.Error("missing Job or image cache grant")
	}
}
