package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// Project configuration is immutable after startup. The list controls new work;
// persisted commands retain their own project and flow when a project is removed.
type projectConfig struct {
	ID            string `json:"id"`
	Flow          string `json:"flow,omitempty"`
	ReviewProfile string `json:"reviewProfile,omitempty"`
}

func parseProjects(list, legacy string) ([]projectConfig, error) {
	if list != "" && legacy != "" {
		return nil, fmt.Errorf("set only KANEO_PROJECTS or KANEO_PROJECT_ID")
	}
	var projects []projectConfig
	if list == "" {
		if strings.TrimSpace(legacy) == "" {
			return nil, fmt.Errorf("KANEO_PROJECTS or KANEO_PROJECT_ID must be set")
		}
		projects = []projectConfig{{ID: legacy}}
	} else {
		dec := json.NewDecoder(strings.NewReader(list))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&projects); err != nil {
			return nil, fmt.Errorf("KANEO_PROJECTS: %w", err)
		}
		if err := dec.Decode(new(any)); err != io.EOF {
			return nil, fmt.Errorf("KANEO_PROJECTS must contain one JSON array")
		}
	}
	if len(projects) == 0 {
		return nil, fmt.Errorf("KANEO_PROJECTS must not be empty")
	}
	seen := make(map[string]bool, len(projects))
	for i := range projects {
		p := &projects[i]
		if strings.TrimSpace(p.ID) == "" || strings.TrimSpace(p.ID) != p.ID {
			return nil, fmt.Errorf("project ID must be nonempty without surrounding whitespace")
		}
		if seen[p.ID] {
			return nil, fmt.Errorf("duplicate project %q", p.ID)
		}
		seen[p.ID] = true
		if p.ReviewProfile == "" {
			p.ReviewProfile = generalReviewProfile
		}
		if p.Flow == "" {
			p.Flow = "default"
		}
		if _, err := resolveFlow(p.Flow, currentFlowVersion); err != nil {
			return nil, err
		}
	}
	return projects, nil
}

// A scope shares the clients, stores, cooldown and synchronization in dispatcher.
// Project-sensitive operations live on this receiver, never on the shared one.
type projectDispatcher struct {
	*dispatcher
	project string
	flow    dispatchFlow
	review  reviewProfile
}

func (d *dispatcher) projectScope(p projectConfig) (*projectDispatcher, error) {
	flow, err := resolveFlow(p.Flow, currentFlowVersion)
	if err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("project ID is empty")
	}
	profile, err := selectReviewProfile(d.reviewProfiles, p.ReviewProfile)
	if err != nil {
		return nil, fmt.Errorf("project %q: %w", p.ID, err)
	}
	return &projectDispatcher{dispatcher: d, project: p.ID, flow: flow, review: profile}, nil
}

// commandScope authenticates the stored execution identity. It deliberately does
// not consult the scheduling allowlist: removing a project must not strand a
// worker which already has a command. The live task is checked by report handling.
func (d *dispatcher) commandScope(id string, command *workerCommand) (*projectDispatcher, error) {
	legacy := command.Project == "" && command.Flow == "" && command.FlowVersion == 0
	if legacy || (command.Prompt != nil && command.Prompt.Payload != "") {
		var payload promptPayload
		if command.Prompt == nil || command.Prompt.Payload == "" || digest(command.Prompt.Payload) != command.Prompt.Digest || json.Unmarshal([]byte(command.Prompt.Payload), &payload) != nil || payload.Task.ID != id || payload.Task.Project == "" || payload.Stage != command.Stage || payload.Repo != command.Repo {
			return nil, blocked("command %s has no trustworthy project identity; inspect and recover it", id)
		}
		if legacy {
			command.Project, command.Flow, command.FlowVersion = payload.Task.Project, "default", 1
		} else if command.Project != payload.Task.Project {
			return nil, blocked("command %s project differs from its frozen prompt", id)
		}
	}
	if command.Project == "" {
		return nil, blocked("command %s has no project identity", id)
	}
	flow, err := resolveFlow(command.Flow, command.FlowVersion)
	if err != nil {
		return nil, err
	}
	return &projectDispatcher{dispatcher: d, project: command.Project, flow: flow}, nil
}

func (d *projectDispatcher) checkCommandScope(id string, command *workerCommand) error {
	scope, err := d.dispatcher.commandScope(id, command)
	if err != nil {
		return err
	}
	if scope.project != d.project || scope.flow.name != d.flow.name || scope.flow.version > d.flow.version {
		return blocked("command project or flow changed for %s", id)
	}
	return nil
}

func (d *projectDispatcher) snapshotPrompt(ctx context.Context, id, repo, stage string) (*commandPrompt, error) {
	return d.flow.snapshotPrompt(ctx, d, id, repo, stage, "", false, nil)
}
