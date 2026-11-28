package main

import (
	"bytes"
	"embed"
	"fmt"
	"io"
	"io/fs"
	"path"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

//go:embed review-profiles/*.yaml
var reviewProfileFiles embed.FS

const generalReviewProfile = "general"
const reviewPanelMarker = "{{review_panel}}"

// Keep the default panel's language-dependent selection unchanged. Custom
// profiles select every listed reviewer, without a separate condition language.
const generalReviewPanel = `Invoke each of these subagents on the diff: go-idioms-reviewer,
   100-go-mistakes-reviewer, pragmatic-programmer-reviewer,
   philosophy-of-software-design-reviewer. (Non-Go repo: the latter two.)`

// Loaded profiles contain only immutable strings. Source reviewer slices are
// validated and rendered once at startup, not shared with command handlers.
type reviewProfile struct {
	name   string
	digest string
	panel  string
}

type reviewerAssignment struct {
	Agent  string `yaml:"agent"`
	Prompt string `yaml:"prompt"`
}

type reviewProfileSource struct {
	Reviewers []reviewerAssignment `yaml:"reviewers"`
}

var profileIdentifier = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)
var promptPlaceholder = regexp.MustCompile(`\{\{([^{}]+)\}\}`)

// This vocabulary matches dispatcher snapshot substitution and the existing
// worker's two local substitutions. Unknown tokens otherwise fail at the worker.
func validateReviewerPrompt(prompt string) error {
	if strings.TrimSpace(prompt) == "" {
		return fmt.Errorf("reviewer prompt is empty")
	}
	for _, match := range promptPlaceholder.FindAllStringSubmatch(prompt, -1) {
		switch match[1] {
		case "task", "repo", "branch", "head_sha", "pr", "board_url", "workspace", "verdict_file":
		default:
			return fmt.Errorf("unsupported reviewer placeholder %s", match[0])
		}
	}
	return nil
}

func loadReviewProfiles(files fs.FS) (map[string]reviewProfile, error) {
	profiles := map[string]reviewProfile{
		generalReviewProfile: {name: generalReviewProfile, digest: digest(generalReviewPanel), panel: generalReviewPanel},
	}
	paths, err := fs.Glob(files, "review-profiles/*.yaml")
	if err != nil {
		return nil, fmt.Errorf("list review profiles: %w", err)
	}
	for _, filename := range paths {
		name := strings.TrimSuffix(path.Base(filename), ".yaml")
		if !profileIdentifier.MatchString(name) || name == generalReviewProfile {
			return nil, fmt.Errorf("review profile %q has an invalid or reserved name", name)
		}
		raw, err := fs.ReadFile(files, filename)
		if err != nil {
			return nil, fmt.Errorf("read review profile %q: %w", name, err)
		}
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true)
		var source reviewProfileSource
		if err := dec.Decode(&source); err != nil {
			return nil, fmt.Errorf("review profile %q: %w", name, err)
		}
		if err := dec.Decode(new(any)); err != io.EOF {
			return nil, fmt.Errorf("review profile %q must contain one YAML document", name)
		}
		if len(source.Reviewers) == 0 {
			return nil, fmt.Errorf("review profile %q has no reviewers", name)
		}
		seen := make(map[string]bool, len(source.Reviewers))
		var panel strings.Builder
		panel.WriteString("Invoke every specialist listed below on the diff, giving each its own assignment:\n")
		for _, reviewer := range source.Reviewers {
			if !profileIdentifier.MatchString(reviewer.Agent) {
				return nil, fmt.Errorf("review profile %q has invalid agent %q", name, reviewer.Agent)
			}
			if seen[reviewer.Agent] {
				return nil, fmt.Errorf("review profile %q repeats agent %q", name, reviewer.Agent)
			}
			seen[reviewer.Agent] = true
			if err := validateReviewerPrompt(reviewer.Prompt); err != nil {
				return nil, fmt.Errorf("review profile %q agent %q: %w", name, reviewer.Agent, err)
			}
			fmt.Fprintf(&panel, "\n   - %s\n", reviewer.Agent)
			for _, line := range strings.Split(strings.TrimSpace(reviewer.Prompt), "\n") {
				fmt.Fprintf(&panel, "     %s\n", line)
			}
		}
		profiles[name] = reviewProfile{name: name, digest: digest(string(raw)), panel: strings.TrimSuffix(panel.String(), "\n")}
	}
	return profiles, nil
}

func selectReviewProfile(profiles map[string]reviewProfile, name string) (reviewProfile, error) {
	if name == "" {
		name = generalReviewProfile
	}
	profile, ok := profiles[name]
	if !ok {
		return reviewProfile{}, fmt.Errorf("unknown review profile %q", name)
	}
	return profile, nil
}

func validateProjectProfiles(projects []projectConfig, profiles map[string]reviewProfile) error {
	for _, project := range projects {
		if _, err := selectReviewProfile(profiles, project.ReviewProfile); err != nil {
			return fmt.Errorf("project %q: %w", project.ID, err)
		}
	}
	return nil
}
