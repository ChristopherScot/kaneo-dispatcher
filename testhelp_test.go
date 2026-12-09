package main

// Fakes for everything the dispatcher talks to: Kaneo, GitHub and the
// session pods. No cluster, no network, no node.

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"
)

const testSecret = "testsecret"

func sign(body string) string {
	mac := hmac.New(sha256.New, []byte(testSecret))
	_, _ = mac.Write([]byte(body))
	return hex.EncodeToString(mac.Sum(nil))
}

// execCall is one command the dispatcher asked a pod to run.
type execCall struct {
	pod  string
	argv []string
}

// script is what `sh -c` was given.
func (c execCall) script() string {
	if len(c.argv) > 2 {
		return c.argv[2]
	}
	return ""
}

// recorder stands in for the session pods and their StatefulSet. The
// busy probe answers idle unless busy is set; every other exec exits 0;
// a wake succeeds unless wakeErr is set.
type recorder struct {
	mu      sync.Mutex
	calls   []execCall
	order   []string // "wake" and "exec", in the order they happened
	busy    bool
	fail    error // returned from every exec when set: the API is unreachable
	wakeErr error // returned from every wake when set
}

func (r *recorder) exec(_ context.Context, pod string, argv []string) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := execCall{pod, argv}
	r.calls = append(r.calls, c)
	r.order = append(r.order, "exec")
	if r.fail != nil {
		return 0, r.fail
	}
	if r.busy && c.script() == busyProbe {
		return 1, nil
	}
	return 0, nil
}

func (r *recorder) wake(context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.order = append(r.order, "wake")
	return r.wakeErr
}

// all is every exec call so far.
func (r *recorder) all() []execCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]execCall(nil), r.calls...)
}

// actions is everything asked of the cluster, wakes and execs, in order.
func (r *recorder) actions() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.order...)
}

// wakes is how many times the set was woken.
func (r *recorder) wakes() int {
	n := 0
	for _, a := range r.actions() {
		if a == "wake" {
			n++
		}
	}
	return n
}

// launches are the exec calls that started a stage, as opposed to the
// busy probes before them.
func (r *recorder) launches() []execCall {
	var out []execCall
	for _, c := range r.all() {
		if c.script() == launchLine {
			out = append(out, c)
		}
	}
	return out
}

// stubKaneo answers the three API calls the dispatcher makes. Empty
// answers are encoded as [] rather than null, as the real API does.
type stubKaneo struct {
	mu              sync.Mutex
	labels          map[string][]string // task id -> label names
	labelErr        int                 // non-zero: answer every label lookup with this status
	relations       []taskRelation
	activity        map[string][]map[string]string
	boards          map[string]any // optional per-project responses
	boardErrors     map[string]int
	artifacts       []string
	board           any // what /task/tasks/{project} returns
	hits            int
	tasks           map[string]map[string]any
	puts            int
	secondPageTask  string
	createAttempts  int
	loseCreateReply bool
	putStatus       int
}

func (s *stubKaneo) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hits++
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/task/proj":
		s.createAttempts++
		var task map[string]any
		if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
			http.Error(w, "invalid task", 400)
			return
		}
		task["id"], task["projectId"] = "new-task", "proj"
		s.tasks["new-task"] = task
		if s.loseCreateReply {
			http.Error(w, "lost create response", 502)
			return
		}
		_ = json.NewEncoder(w).Encode(task)
	case r.Method == http.MethodPost && r.URL.Path == "/api/label":
		var label struct{ TaskID, WorkspaceID, Name string }
		if err := json.NewDecoder(r.Body).Decode(&label); err != nil || label.WorkspaceID != "workspace" || s.tasks[label.TaskID] == nil {
			http.Error(w, "invalid label", 400)
			return
		}
		s.labels[label.TaskID] = append(s.labels[label.TaskID], label.Name)
		_ = json.NewEncoder(w).Encode(label)
	case r.Method == http.MethodPost && r.URL.Path == "/api/task-relation":
		var rel taskRelation
		if err := json.NewDecoder(r.Body).Decode(&rel); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		s.relations = append(s.relations, rel)
		_ = json.NewEncoder(w).Encode(rel)
	case strings.HasPrefix(r.URL.Path, "/api/task-relation/"):
		id := strings.TrimPrefix(r.URL.Path, "/api/task-relation/")
		rels := []taskRelation{}
		for _, rel := range s.relations {
			if rel.Source == id || rel.Target == id {
				rels = append(rels, rel)
			}
		}
		_ = json.NewEncoder(w).Encode(rels)
	case strings.HasPrefix(r.URL.Path, "/api/label/task/"):
		if s.labelErr != 0 {
			w.WriteHeader(s.labelErr)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/label/task/")
		out := []map[string]string{}
		for _, name := range s.labels[id] {
			out = append(out, map[string]string{"name": name})
		}
		_ = json.NewEncoder(w).Encode(out)
	case strings.HasPrefix(r.URL.Path, "/api/activity/"):
		id := strings.TrimPrefix(r.URL.Path, "/api/activity/")
		// Entries are flat strings; oldStatus/newStatus are served the way
		// Kaneo stores them, as eventData.
		acts := []map[string]any{}
		for _, entry := range s.activity[id] {
			act := map[string]any{}
			event := map[string]string{}
			for k, v := range entry {
				if k == "oldStatus" || k == "newStatus" {
					event[k] = v
				} else {
					act[k] = v
				}
			}
			if len(event) > 0 {
				act["eventData"] = event
			}
			acts = append(acts, act)
		}
		_ = json.NewEncoder(w).Encode(acts)
	case strings.HasPrefix(r.URL.Path, "/api/task/tasks/"):
		project := strings.TrimPrefix(r.URL.Path, "/api/task/tasks/")
		if status := s.boardErrors[project]; status != 0 {
			w.WriteHeader(status)
			return
		}
		if b, ok := s.boards[project]; ok {
			_ = json.NewEncoder(w).Encode(b)
			break
		}
		if s.board != nil {
			_ = json.NewEncoder(w).Encode(s.board)
			break
		}
		page, totalPages := 1, 1
		if s.secondPageTask != "" {
			totalPages = 2
			if r.URL.Query().Get("page") == "2" {
				page = 2
			}
		}
		columns := []map[string]any{}
		for _, status := range []string{"backlog", "to-do", "in-progress", "in-review", "mergeable", "needs-human-review", "done"} {
			tasks := []map[string]any{}
			for _, task := range s.tasks {
				if s.secondPageTask != "" && (task["id"] == s.secondPageTask) != (page == 2) {
					continue
				}
				if task["status"] == status && task["projectId"] == strings.TrimPrefix(r.URL.Path, "/api/task/tasks/") {
					tasks = append(tasks, task)
				}
			}
			columns = append(columns, map[string]any{"slug": status, "tasks": tasks})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"id": project, "workspaceId": "workspace", "columns": columns}, "pagination": map[string]int{"page": page, "totalPages": totalPages, "total": len(s.tasks)}})
	case strings.HasPrefix(r.URL.Path, "/api/task/"):
		id := strings.TrimPrefix(r.URL.Path, "/api/task/")
		if r.Method == http.MethodPut {
			s.puts++
			if s.putStatus != 0 {
				w.WriteHeader(s.putStatus)
				return
			}
			var task map[string]any
			if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			oldStatus, _ := s.tasks[id]["status"].(string)
			newStatus, _ := task["status"].(string)
			s.tasks[id] = task
			s.activity[id] = append(s.activity[id], map[string]string{"type": "status_changed", "createdAt": time.Now().UTC().Format(time.RFC3339Nano), "oldStatus": oldStatus, "newStatus": newStatus})
		}
		_ = json.NewEncoder(w).Encode(s.tasks[id])

	case strings.HasPrefix(r.URL.Path, "/api/comment/"):
		var comment struct{ Content string }
		if err := json.NewDecoder(r.Body).Decode(&comment); err != nil {
			http.Error(w, "invalid comment", 400)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/comment/")
		s.activity[id] = append(s.activity[id], map[string]string{"type": "comment", "content": comment.Content, "createdAt": time.Now().UTC().Format(time.RFC3339Nano)})
		s.artifacts = append(s.artifacts, strings.TrimPrefix(r.URL.Path, "/api/comment/"))
		_, _ = w.Write([]byte(`{}`))
	default:
		http.NotFound(w, r)
	}
}

func (s *stubKaneo) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hits
}

// stubGitHub answers PR lookups, keyed by the head query parameter.
type stubGitHub struct {
	behind int
	mu     sync.Mutex
	prs    map[string][]map[string]any
	fail   int // non-zero: answer everything with this status
	hits   []string
}

func (s *stubGitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hits = append(s.hits, r.URL.RequestURI())
	w.Header().Set("Content-Type", "application/json")
	if s.fail != 0 {
		w.WriteHeader(s.fail)
		return
	}
	switch {
	case strings.Contains(r.URL.Path, "/git/ref/heads/"):
		ref := strings.SplitN(r.URL.Path, "/git/ref/heads/", 2)[1]
		if ref == "main" {
			_ = json.NewEncoder(w).Encode(map[string]any{"ref": "refs/heads/" + ref, "object": map[string]string{"type": "commit", "sha": "base-sha"}})
			return
		}
		for _, list := range s.prs {
			for _, pr := range list {
				head, _ := pr["head"].(map[string]any)
				if head["ref"] == ref {
					_ = json.NewEncoder(w).Encode(map[string]any{"ref": "refs/heads/" + ref, "object": map[string]any{"type": "commit", "sha": head["sha"]}})
					return
				}
			}
		}
		http.NotFound(w, r)
	case strings.Contains(r.URL.Path, "/compare/"):
		_ = json.NewEncoder(w).Encode(map[string]int{"ahead_by": 1, "behind_by": s.behind})
	case strings.HasPrefix(r.URL.Path, "/repos/") && !strings.HasSuffix(r.URL.Path, "/pulls"):
		_ = json.NewEncoder(w).Encode(map[string]string{"default_branch": "main", "full_name": strings.TrimPrefix(r.URL.Path, "/repos/")})
	case strings.HasSuffix(r.URL.Path, "/pulls"):
		prs := s.prs[r.URL.Query().Get("head")]
		if prs == nil {
			prs = []map[string]any{}
		}
		_ = json.NewEncoder(w).Encode(prs)
	default:
		http.NotFound(w, r)
	}
}

func (s *stubGitHub) calls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.hits...)
}

// lockedBuffer collects log lines from the request goroutine and the
// dispatch goroutine without a data race.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// testImage is what the fake task StatefulSet pins: a digest, as the
// updater writes it, so a Job launch is not refused for a mutable tag.
const testImage = "ghcr.io/test/claude-task:latest@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// testNamespace is where the fake cluster's Jobs client is scoped.
const testNamespace = "claude-pods"

// fixture is a dispatcher wired to the fakes above.
type fixture struct {
	t       *testing.T
	d       *projectDispatcher
	kaneo   *stubKaneo
	github  *stubGitHub
	pods    *recorder
	cluster *fake.Clientset // worker Jobs; reactors fake what the controller would do
	log     *lockedBuffer
}

// newFixture builds one. Tests using it must not call t.Parallel(): the
// default logger is process-global, and two fixtures at once would read
// each other's lines.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		t:       t,
		kaneo:   &stubKaneo{tasks: map[string]map[string]any{}, labels: map[string][]string{}, activity: map[string][]map[string]string{}},
		github:  &stubGitHub{prs: map[string][]map[string]any{}},
		pods:    &recorder{},
		cluster: fake.NewSimpleClientset(),
		log:     &lockedBuffer{},
	}
	ks := httptest.NewServer(f.kaneo)
	gs := httptest.NewServer(f.github)
	t.Cleanup(ks.Close)
	t.Cleanup(gs.Close)

	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(f.log, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	profiles, err := loadReviewProfiles(reviewProfileFiles)
	if err != nil {
		t.Fatal(err)
	}
	shared := &dispatcher{
		defaultBackend: sessionBackend,
		reviewProfiles: profiles,
		stateMaps:      workflowStore(t),
		jobs:           f.cluster.BatchV1().Jobs(testNamespace),
		workerImage:    func(context.Context) (string, error) { return testImage, nil },
		owner:          "TestOwner",
		branchPrefix:   "fix/",
		projects:       []projectConfig{{ID: "proj", Flow: "default"}},
		kaneoURL:       ks.URL,
		githubURL:      gs.URL,
		apiKey:         "testkey",
		secret:         []byte(testSecret),
		ghToken:        "ghtoken",
		stale:          4 * time.Hour,
		unclaimed:      15 * time.Minute,
		exec:           f.pods.exec,
		wake:           f.pods.wake,
		client:         &http.Client{Timeout: 5 * time.Second},
	}
	f.d = &projectDispatcher{dispatcher: shared, project: "proj", flow: dispatchFlow{name: "default", version: currentFlowVersion}, review: profiles[generalReviewProfile]}
	return f
}

// serve runs one request through the real route table and waits for
// whatever work it started after answering.
func (f *fixture) serve(req *http.Request) *httptest.ResponseRecorder {
	f.t.Helper()
	w := httptest.NewRecorder()
	f.d.mux().ServeHTTP(w, req)
	f.d.inflight.Wait()
	return w
}

// post delivers a body, with any headers given as name, value pairs.
func (f *fixture) post(path, body string, headers ...string) *httptest.ResponseRecorder {
	f.t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Add(headers[i], headers[i+1])
	}
	return f.serve(req)
}

// signed posts a body with a valid signature.
func (f *fixture) signed(path, body string) *httptest.ResponseRecorder {
	f.t.Helper()
	var event delivery
	if json.Unmarshal([]byte(body), &event) == nil && event.Task.ID != "" {
		if _, ok := f.kaneo.tasks[event.Task.ID]; !ok {
			f.kaneo.tasks[event.Task.ID] = map[string]any{"id": event.Task.ID, "projectId": f.d.project, "status": event.Data.NewStatus, "ticketId": event.Task.TicketID, "createdAt": ago(time.Minute)}
		}
	}
	return f.post(path, body, "X-Kaneo-Signature", sign(body))
}

// move is a task.status_changed delivery for one card.
func move(id, column string) string {
	return `{"event":"task.status_changed","task":{"id":"` + id + `"},"data":{"newStatus":"` + column + `"}}`
}

func (f *fixture) wantLog(substr string) {
	f.t.Helper()
	if !strings.Contains(f.log.String(), substr) {
		f.t.Errorf("log does not contain %q:\n%s", substr, f.log.String())
	}
}

func (f *fixture) wantNoLaunch() {
	f.t.Helper()
	if l := f.pods.launches(); len(l) != 0 {
		f.t.Errorf("a stage was launched: %v", l)
	}
}

// wantUntouched is wantNoLaunch and no wake either: nothing about the
// cluster was changed.
func (f *fixture) wantUntouched() {
	f.t.Helper()
	f.wantNoLaunch()
	if n := f.pods.wakes(); n != 0 {
		f.t.Errorf("the session pods were woken %d times", n)
	}
}

func ago(d time.Duration) string { return time.Now().Add(-d).UTC().Format(time.RFC3339Nano) }

// Cross-repository contracts are checked against the deployed worker source.
func homelabPath(t *testing.T, name string) string {
	t.Helper()
	root := os.Getenv("HOMELAB_CHECKOUT")
	if root == "" {
		t.Skip("set HOMELAB_CHECKOUT to validate worker contracts")
	}
	return filepath.Join(root, name)
}
