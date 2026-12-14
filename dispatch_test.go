package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestUnsignedPostIsRefused(t *testing.T) {
	f := newFixture(t)
	if w := f.post("/", move("t1", "to-do")); w.Code != http.StatusUnauthorized {
		t.Errorf("unsigned POST / = %d, want 401", w.Code)
	}
	f.wantNoLaunch()
}

func TestWrongSignatureIsRefused(t *testing.T) {
	f := newFixture(t)
	body := move("t1", "to-do")
	for _, tc := range []struct{ name, sig string }{
		{"OtherSecret", sign(body + "x")},
		{"NotHex", "zz"},
		{"Short", "abcd"},
	} {
		if w := f.post("/", body, "X-Kaneo-Signature", tc.sig); w.Code != http.StatusUnauthorized {
			t.Errorf("POST / with %s signature = %d, want 401", tc.name, w.Code)
		}
	}
	f.wantNoLaunch()
}

// Node handed a repeated header over as an array, and Buffer.from(array)
// threw - a valid delivery answered 500. Go's Header.Get takes the first
// value, so the case cannot recur; this pins that.
func TestDuplicateSignatureHeaderStillVerifies(t *testing.T) {
	f := newFixture(t)
	body := move("t1", "backlog")
	w := f.post("/", body, "X-Kaneo-Signature", sign(body), "X-Kaneo-Signature", sign(body))
	if w.Code != http.StatusAccepted {
		t.Errorf("duplicated header = %d, want 202", w.Code)
	}
}

func TestBodyOverOneMiBIsRefused(t *testing.T) {
	f := newFixture(t)
	body := strings.Repeat("x", maxBody+1)
	if w := f.signed("/", body); w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized body = %d, want 413", w.Code)
	}
	// Exactly the cap is still read and, being unparseable, still 202.
	body = strings.Repeat("x", maxBody)
	if w := f.signed("/", body); w.Code != http.StatusAccepted {
		t.Errorf("body at the cap = %d, want 202", w.Code)
	}
}

func TestInertColumnIsLoggedNotDispatched(t *testing.T) {
	f := newFixture(t)
	if w := f.signed("/", `{"event":"task.status_changed","task":{"id":"t1","ticketId":"T-1"},"data":{"newStatus":"in-progress"}}`); w.Code != http.StatusAccepted {
		t.Fatalf("inert column = %d, want 202", w.Code)
	}
	f.wantLog(`msg=noop task=T-1 column=in-progress`)
	f.wantNoLaunch()
	if n := f.kaneo.calls(); n != 0 {
		t.Errorf("an inert column looked up labels (%d Kaneo calls)", n)
	}
}

func TestOtherEventsAreIgnored(t *testing.T) {
	f := newFixture(t)
	f.signed("/", `{"event":"task.created","task":{"id":"t1"},"data":{"newStatus":"to-do"}}`)
	f.wantLog("msg=ignore event=task.created")
	f.wantNoLaunch()
}

func TestUnparseableBodyIsAcceptedAndLogged(t *testing.T) {
	f := newFixture(t)
	if w := f.signed("/", "not json"); w.Code != http.StatusAccepted {
		t.Errorf("unparseable body = %d, want 202 (the signature was fine)", w.Code)
	}
	f.wantLog(`reason="unparseable body"`)
}

func TestWebhookUsesTaskIDForWorkAndTicketIDForLogs(t *testing.T) {
	f := newFixture(t)
	f.kaneo.labels["t2"] = []string{"bug", "repo:testrepo"}
	if w := f.signed("/", `{"event":"task.status_changed","task":{"id":"t2","ticketId":"CLA-22"},"data":{"newStatus":"to-do"}}`); w.Code != http.StatusAccepted {
		t.Fatalf("got %d, want 202", w.Code)
	}
	jobs := f.workerJobs()
	if len(jobs) != 1 {
		t.Fatalf("got %d Jobs, want one", len(jobs))
	}
	job := jobs[0]
	want := []string{"author", "t2", "TestOwner/testrepo", job.Labels["kaneo/command"]}
	if args := job.Spec.Template.Spec.Containers[0].Args; !slices.Equal(args, want) {
		t.Errorf("args = %q, want %q", args, want)
	}
	f.wantLog("msg=launched project=proj task=CLA-22 repo=TestOwner/testrepo backend=job job=" + job.Name)
}

func TestOutsideOwnerRepoIsSkipped(t *testing.T) {
	f := newFixture(t)
	f.kaneo.labels["t2"] = []string{"repo:Other/elsewhere"}
	f.signed("/", move("t2", "to-do"))
	f.wantNoLaunch()
	f.wantLog("outside allowed owner TestOwner/*")
}

// Short labels resolve under the configured owner before authorization.
func TestRepoLabelResolvesToOwnerAndName(t *testing.T) {
	f := newFixture(t)
	f.kaneo.labels["short"] = []string{"repo:alpha"}
	f.kaneo.labels["full"] = []string{"repo:Other/gamma"}
	for id, want := range map[string]string{"short": "TestOwner/alpha", "full": "Other/gamma"} {
		got, ok, err := f.d.repoForTask(t.Context(), id)
		if err != nil || !ok || got != want {
			t.Errorf("repoForTask(%s) = %q, %v, %v; want %q", id, got, ok, err, want)
		}
	}
}

func TestRepositoryScopeAllowsNewReposUnderExactOwner(t *testing.T) {
	d := &dispatcher{owner: "ChristopherScot"}
	for repo, want := range map[string]bool{
		"ChristopherScot/new-repo":         true,
		"christopherscot/kaneo-dispatcher": true,
		"ChristopherScot/.github":          true,
		"schoolhouse-world/app":            false,
		"ChristopherScot-other/repo":       false,
		"Other/ChristopherScot":            false,
		"ChristopherScot/":                 false,
		"ChristopherScot/..":               false,
		"ChristopherScot/.":                false,
		"ChristopherScot/../Other/repo":    false,
		"ChristopherScot/repo?x=y":         false,
		"ChristopherScot/*":                false,
	} {
		if got := d.repositoryAllowed(repo); got != want {
			t.Errorf("repositoryAllowed(%q)=%v, want %v", repo, got, want)
		}
	}
	if (&dispatcher{}).repositoryAllowed("ChristopherScot/repo") {
		t.Fatal("missing owner allowed work")
	}
}

func TestCardWithoutExactlyOneRepoLabelIsSkipped(t *testing.T) {
	for _, tc := range []struct {
		name   string
		labels []string
	}{
		{name: "NoLabels"},
		{name: "NoRepoLabel", labels: []string{"bug"}},
		{name: "TwoRepoLabels", labels: []string{"repo:a", "repo:b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.kaneo.labels["t2"] = tc.labels
			f.signed("/", move("t2", "to-do"))
			f.wantNoLaunch()
			f.wantLog(`card="proj: t2: card needs exactly one repo: label"`)
		})
	}
}

// A Kaneo outage must not read as a board full of unlabelled cards.
func TestLabelLookupFailureIsAnErrorNotNoLabel(t *testing.T) {
	f := newFixture(t)
	f.kaneo.labelErr = http.StatusBadGateway
	f.signed("/", move("t2", "to-do"))
	f.wantNoLaunch()
	f.wantLog(`msg="reconcile error" card="proj: t2: GET /api/label/task/t2`)
	f.wantLog("502")
	if strings.Contains(f.log.String(), "exactly one repo") {
		t.Error("a failed lookup was reported as a missing label")
	}
}

// The Kaneo CLI's `{"error": ...}` with exit 0 cost three separate
// fixes. A typed decode makes the same shape from the API a parse error
// rather than an empty list.
func TestNonArrayLabelAnswerIsAnError(t *testing.T) {
	f := newFixture(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/task/tasks/") {
			_, _ = io.WriteString(w, `{"data":{"columns":[{"slug":"to-do","tasks":[{"id":"t2"}]}]}}`)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/task-relation/") {
			_, _ = io.WriteString(w, `[]`)
			return
		}
		_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
	}))
	t.Cleanup(srv.Close)
	f.d.kaneoURL = srv.URL
	f.signed("/", move("t2", "to-do"))
	f.wantNoLaunch()
	f.wantLog(`msg="reconcile error"`)
}

func TestPayloadWithoutATaskIdIsSkipped(t *testing.T) {
	f := newFixture(t)
	f.signed("/", `{"event":"task.status_changed","task":{},"data":{"newStatus":"to-do"}}`)
	f.wantNoLaunch()
	f.wantLog(`reason="payload names no task id"`)
}

func TestWebhookAcceptsAnyPath(t *testing.T) {
	f := newFixture(t)
	f.kaneo.labels["t2"] = []string{"repo:testrepo"}
	if w := f.signed("/kaneo/hook", move("t2", "to-do")); w.Code != http.StatusAccepted {
		t.Errorf("POST /kaneo/hook = %d, want 202", w.Code)
	}
	if len(f.launchedTasks()) != 1 {
		t.Error("a delivery on a sub-path did not dispatch")
	}
}

func TestWorkChangedDuringJobPreparationDoesNotLaunch(t *testing.T) {
	for _, change := range []string{"moved", "started", "backend changed"} {
		t.Run(change, func(t *testing.T) {
			f := newFixture(t)
			f.kaneo.labels["t1"] = []string{"repo:testrepo"}
			f.d.workerImage = func(context.Context) (string, error) {
				f.kaneo.mu.Lock()
				defer f.kaneo.mu.Unlock()
				switch change {
				case "moved":
					f.kaneo.tasks["t1"]["status"] = "backlog"
				case "backend changed":
					f.kaneo.labels["t1"] = append(f.kaneo.labels["t1"], "backend:session")
				case "started":
					f.kaneo.activity["t1"] = []map[string]string{{"type": "comment", "content": "Work started: stage-author", "createdAt": ago(time.Minute)}}
				}
				return testImage, nil
			}
			f.signed("/", move("t1", "to-do"))
			f.wantNoLaunch()
		})
	}
}
