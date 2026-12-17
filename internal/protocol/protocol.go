// Package protocol defines the dispatcher/worker wire contract.
package protocol

import (
	"encoding/json"
	"regexp"
	"strings"
)

const Version = 1

// Payload is a JSON string so its exact hashed bytes survive HTTP/JSON and
// ConfigMap round trips. Never hash a client's reserialization of this JSON.
type Prompt struct {
	Template       string `json:"template"`
	TemplateDigest string `json:"templateDigest"`
	Digest         string `json:"digest"`
	Payload        string `json:"payload,omitempty"`
}

type Task struct {
	ID          string          `json:"id"`
	Project     string          `json:"projectId"`
	Title       string          `json:"title"`
	Description json.RawMessage `json:"description"`
}
type Comment struct {
	Type      string `json:"type"`
	Content   string `json:"content"`
	CreatedAt string `json:"createdAt"`
}

// Reviewer is one required specialist in the frozen merge command.
type Reviewer struct {
	Agent  string `json:"agent" yaml:"agent"`
	Prompt string `json:"prompt" yaml:"prompt"`
	GoOnly bool   `json:"goOnly,omitempty" yaml:"-"`
}

type Payload struct {
	AllowProposal             bool          `json:"allowPrerequisiteProposal,omitempty"`
	SpecialistInstructions    string        `json:"specialistInstructions,omitempty"`
	Reviewers                 []Reviewer    `json:"reviewers,omitempty"`
	VerificationSeconds       int           `json:"verificationSeconds,omitempty"`
	RequiredBase              string        `json:"requiredBase,omitempty"`
	BlockedReviewInstructions string        `json:"blockedReviewInstructions,omitempty"`
	DependencyInstructions    string        `json:"dependencyInstructions,omitempty"`
	Siblings                  []RelatedTask `json:"siblings,omitempty"`
	Version                   int           `json:"version"`
	Task                      Task          `json:"task"`
	Repo                      string        `json:"repo"`
	Stage                     string        `json:"stage"`
	Mode                      string        `json:"mode"`
	// Branch is the only branch this command may check out, push to or
	// look up PRs on. The dispatcher records it once per task; a worker
	// never derives it from the task ID, ticket ID or title.
	Branch         string    `json:"branch"`
	Base           string    `json:"base"`
	BaseSHA        string    `json:"baseSHA"`
	BranchSHA      string    `json:"branchSHA"`
	PR             int       `json:"pr"`
	HeadSHA        string    `json:"headSHA"`
	Reworks        int       `json:"reworks"`
	TimeoutSeconds int       `json:"timeoutSeconds"`
	Result         string    `json:"result"`
	Instructions   string    `json:"instructions"`
	Comments       []Comment `json:"comments"`
}

// Dependency names an existing Kaneo task in the command's project.
type Dependency struct {
	Task   string `json:"task"`
	Reason string `json:"reason"`
}

type RelatedTask struct {
	ID     string `json:"id"`
	Number int    `json:"number"`
	Title  string `json:"title"`
}

type Report struct {
	Dependency   *Dependency `json:"dependency,omitempty"`
	NoteKind     string      `json:"noteKind,omitempty"`
	PromptDigest string      `json:"promptDigest,omitempty"`
	Message      string      `json:"message,omitempty"`
	URL          string      `json:"url,omitempty"`
	Title        string      `json:"title,omitempty"`
	PR           int         `json:"pr,omitempty"`
	SHA          string      `json:"sha,omitempty"`
	Task         string      `json:"task"`
	Command      string      `json:"command"`
	Event        string      `json:"event"`
	RevertPR     int         `json:"revertPR,omitempty"`
}

type Request struct {
	Version int    `json:"version"`
	Task    string `json:"task"`
	Command string `json:"command"`
}
type Command struct {
	Version int    `json:"version"`
	Task    string `json:"task"`
	Command string `json:"command"`
	Repo    string `json:"repo"`
	Stage   string `json:"stage"`
	Prompt  Prompt `json:"prompt"`
}
type Ack struct {
	Version  int    `json:"version"`
	Task     string `json:"task"`
	Command  string `json:"command"`
	Event    string `json:"event"`
	Accepted bool   `json:"accepted"`
}

var taskID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func (d Dependency) Valid() bool {
	return taskID.MatchString(d.Task) && strings.TrimSpace(d.Reason) != "" && len(d.Reason) <= 2048
}
