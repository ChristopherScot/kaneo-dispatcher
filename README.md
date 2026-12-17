# kaneo-dispatcher

Schedules cards from configured Kaneo projects as ephemeral Kubernetes Jobs.
Owned by me-myself-and-i.

Kaneo posts a `task.status_changed` webhook here whenever a card changes
column. Three columns start work - see `routes` in `dispatch.go`, which
is the one place that table lives - and every other column is logged as
a `noop`, which is the audit trail of every card movement. A move to `in-progress` cannot trigger the author again.
The dispatcher owns board transitions in `ticket_fsm.go` and `workflow_fsm.go`.

## What a delivery goes through

1. The body is capped at 1 MiB (413 over) and the `X-Kaneo-Signature`
   HMAC-SHA256 over the raw bytes is checked in constant time (401 on a
   mismatch). Nothing runs for an unsigned request.
2. 202 is answered before any work, so Kaneo's delivery health does not
   wait on a pod.
3. The shared queue selects the next eligible card for each stage. Its
   `repo:<name>` label is read back from the Kaneo API - the
   payload carries no labels - resolved to `owner/name`, and checked
   against `NIGHTLY_OWNER` (`ChristopherScot` in production). Every stage accepts
   any repository under that exact GitHub owner, including new repositories.
   Leave the backend label unset or use `backend:job`. A request for any
   other backend holds the ticket.
4. Read the pinned worker image from `Deployment/claude-task-image-cache`
   and prepare the Job. Recheck the project's column, visit, priority,
   repository, workflow gates and worker start signal before launch.
5. Reserve the stage and save the frozen command in `kaneo-commands`
   before creating a Job. The Job runs independently of the dispatcher.
   Its arguments are stage, raw task ID, repository and command ID. The
   human-readable ticket number is for logs and, through the recorded
   task branch below, for branch names; it never identifies a task.

`POST /reconcile`, behind the same signature, checks active and human-review
cards for a merged PR and moves them to Done. It uses the newest matching
same-repository PR, re-reads the card before updating, and verifies the result.
Done is never left, and Backlog is left only by the daily promotion below. Kaneo has no conditional update operation;
a concurrent edit between the final read and PUT can still be overwritten.

Workers execute only dispatcher-issued commands. They report to the synchronous
`POST /worker-events` endpoint, authenticated with the mounted Kaneo API key and
bound to a random command ID. A valid response is HTTP 200 with a matching v1
acknowledgment; an old dispatcher's catch-all 202 is rejected. Workers receive
ticket context with the command; all Kaneo reads and writes, including notes,
mentions and PR links, go through the dispatcher. They never scan the board or
other repositories for work.

Commands persist in the runtime `kaneo-commands` ConfigMap. A started report
moves the ticket through the lifecycle FSM and records the start timestamp only
after the command's stage, repository, dependencies and column visit are checked.

- An issued command without a start signal becomes eligible for retry after
  `RECONCILE_UNCLAIMED` (15 minutes). A started attempt uses
  `RECONCILE_STALE` (4 hours). These are retry delays. A live Job still
  owns its stage even when the retry delay has elapsed.
- Authoring, testing, specialist reviews and final verification run until they
  finish or the worker is cancelled. A confirmed pending post-merge CI run can
  also finish in its own time.
- Moving a card invalidates the old command's visit, even when it returns to the
  same column. A replacement command invalidates the previous command ID.
- Transitional claims and uncertain GitHub merges require explicit recovery;
  time passing never proves a merge successful.

The dispatcher still recognizes historical work-start comments. New workers
send start reports directly to the dispatcher.

## Worker Jobs

Each attempt runs in one Job named `kaneo-<stage>-<lowercase-command-id>`.
Both webhook and reconciliation share this path. A repeated create after a
lost response uses the same name. The Job runs the task image by digest,
clones one authorized repository, and fetches private references from Garage
with a read-only key. The home and workspace are disposable. Code, pull
requests and checkpoints live on GitHub. Loki retains diagnostic logs.

Before replacing an unreported attempt, the dispatcher looks up its Job.
Pending, running and terminating Jobs hold the reservation. For a terminal
Job it requests foreground deletion and waits for a later lookup to confirm
the Job is gone. A failed lookup holds the launch. A stuck pull may need
operator intervention. Normal completed Jobs expire after 24 hours.

### Pause, recovery and rollback

An external operator can pause admission by adding the annotation
`kaneo.home/dispatch-paused` to the runtime `kaneo-commands` ConfigMap.
New reservations check that same object's resource version. A reservation
that wins the race can still launch and must drain. Reports and recovery for
existing commands remain available throughout the pause.

New commands always record `backend: job`. Historical `session` receipts
and records without a backend remain readable. The dispatcher cannot check
old session processes. An unfinished legacy attempt needs operator inspection
before replacement. Unknown backends fail closed.

### Restoring the last dual-backend revision

Keep `KANEO_DEFAULT_BACKEND=job` during rollout. Earlier binaries default
to sessions. This binary rejects any other setting and has no pod exec
or StatefulSet access.

1. From the operator workstation, set the pause annotation. Verify the
   pause, drain all commands and workers, and resolve any uncertain merge or
   revert. Save the runtime ConfigMaps and dispatcher pod UIDs privately.
   Keep admission paused throughout recovery.
2. If the StatefulSets have already been retired, first restore their GitOps
   manifests, worker-capable images and secrets from homelab
   `c2dff268c0a1d49bafa0cfefa6f8691565ad7dbf`. Stop interactive pods and
   verify the six retained volumes are detached before restoring the sets.
   Create both sets at zero replicas. Verify that `claude-task` has the
   intended worker digest and `claude-session` has the old worker executable.
   Never delete the retained claims. Remove the explicit replica count on
   `claude-session` after creation so the legacy controller can scale it.
3. Restore dispatcher source, config and generated manifests from
   `b68126d6fdc79c662c56d411cf08d1240484b31e` through GitOps. Restore the
   Role and ExternalSecret together, including access to the existing
   `claude-pods/repos` Vault properties. Check SecretStore and ExternalSecret
   readiness. Start with the Job default. The prior dispatcher image was
   `ghcr.io/christopherscot/kaneo-dispatcher@sha256:9be429bd6bd42cbf901b08418be6d748774cee3ec37c34b663357ba8c1e40b60`.
   Image Updater tracks `latest`. Verify the live digest against that image
   or the successful recovery build and check its logged Git revision.
4. Confirm Argo CD is Synced and Healthy, all previous dispatcher UIDs are
   gone, and the dispatcher identity can read the pinned task StatefulSet.
   If sessions are needed, change the default only with that compatible
   release and check the new rollout again. Remove the pause and verify a
   disposable unlabelled card, its Job or session receipt, and the existing
   command history. Do not overwrite live state with a stale snapshot.

## Project configuration

`KANEO_PROJECTS` is a manually maintained JSON list in `config.yaml`. All projects
currently use the `default` flow; omitting `flow` selects it. Project order has
no scheduling priority. Replace `KANEO_PROJECT_ID` with this setting; do not set
both:

```yaml
env:
    KANEO_PROJECTS: |
        [
          {"id": "pwz0urubiajnchag39tcbjkl", "flow": "default"},
          {"id": "wof8wnz2oryl18f4o326ki3x", "flow": "default"}
        ]
```

The old `KANEO_PROJECT_ID` remains supported as a single-project configuration.
Empty lists/IDs, duplicate projects, unknown fields/flows and malformed JSON fail
startup. This is an allowlist: a webhook is only a scheduling nudge, and cannot
cause an unlisted project's tasks to run. Creation directly in To Do is picked
up by reconciliation even without a status-change webhook.

Before adding a project, prepare exactly one of each required column **slug**:
`backlog`, `to-do`, `in-progress`, `in-review`, `needs-human-review`, `mergeable`,
`done`. Extra columns are inert. Give executable leaf tickets exactly one
`repo:` label. Parent/child plans and dependencies must remain within the same
project. Configure/verify Kaneo webhook delivery for prompt pickup; the
five-minute sweep also covers every configured project.

Every sweep validates each board before processing its cards. Missing boards,
missing/duplicate required columns and card eligibility errors are reported with
project IDs; another healthy project can still progress. Shared authentication,
API cooldown, command-store uncertainty and stage reservations remain shared. All
projects compete for the same three stage slots using priority then FIFO.

Project-sensitive operations use an immutable scope pointing to the shared
clients, locks and stores. The concrete flow boundary in `flows.go` selects the
existing routes, required columns, ticket transitions, sequential plan decisions
and prompt construction. The `default` flow issues revision 2 commands and accepts revision 1. Future different
flows need explicit implementations; incompatible revisions must retain their
old semantics until outstanding commands finish.

Commands persist their project, flow and revision alongside the frozen prompt.
Reports use that recorded scope and recheck the task's actual project before
writing. Moving a task to another project invalidates the old command. Removing
a project from configuration prevents new scheduling, but its already-issued
commands may finish and still reserve shared stage capacity. Removal is not a
cancellation mechanism.

Legacy commands recover their identity from a valid frozen prompt, then persist
it through the existing guarded command-store update before completion clears
the prompt. A legacy command with no trustworthy identity is held for explicit
inspection/recovery; the dispatcher never guesses the first configured project.
Finished legacy records without a prompt remain historical merge evidence but
cannot authorize new worker reports.

### Rollout and rollback

1. Deploy the new binary with the existing single-project setting. Verify the
   original board and in-flight command reports, and wait until **all older
   dispatcher replicas are gone**. Old binaries can discard new command fields
   when rewriting records.
2. Prepare the new board (currently missing Backlog, Needs Human Review and
   Mergeable), check API-key access and webhook delivery, then replace the old
   setting with the list above and run `homelabctl render`. Keep new work in
   Backlog while validating the rollout. A signed `POST /reconcile?dry` checks
   board compatibility and selection without launching workers or moving cards;
   it does not prove live worker acceptance or the full lifecycle.
3. Move one controlled, repository-labelled ticket to To Do and verify author →
   test → merge, alongside continued processing of the original project.

Once commands exist for additional projects, rollback must retain a
multi-project-capable image until those commands finish or are explicitly
recovered. Removing a project does not discard its commands or release their
reservations. No worker protocol or Claude pod manifest change is required.

## Repository scope

All worker stages operate on `ChristopherScot/*`, configured by `NIGHTLY_OWNER`.
Short labels such as `repo:kaneo-dispatcher` resolve under that owner; explicit
`repo:ChristopherScot/new-project` labels work too. Owner matching is exact and
case-insensitive. Other owners and malformed repository slugs are refused. GitHub repository
identity is rechecked before issuing/starting work and authorizing merges, so
a transferred repository cannot inherit permission from its old label.
There are no per-pod allowlists or unrestricted missing-list fallback.

The dispatcher checks scope before scheduling, issuing commands, serving worker
prompts, accepting starts, and authorizing merges/reverts. Workers clone a
missing assigned repository after their start is authorized, using the existing
GitHub credential. Each test command gets its own clone under
`.nightly/test-checkouts/<command>/` on the workspace volume. The worker
removes its test checkout on exit. After an abrupt stop, the next test reclaims
abandoned checkouts while holding the worker lock. Verdicts and logs stay in
the separate command archive.
Merge reviews use a private clone under `.nightly/merge-checkouts/<command>/`.
Each required specialist runs in its own detached Git worktree at the frozen
PR head. The worker archives its findings separately. A verifier checks every
completed report from the private clone and issues the final verdict.
Up to two specialists run concurrently. An incomplete review posts its
reason to the card and holds the merge. Each fresh Job reads its assigned
repository from GitHub. Repository access still depends on the GitHub token,
including access to private repositories. A conflicting local checkout is
preserved for the lifetime of the pod.

## Task branches

Every task works on exactly one branch, and the dispatcher is the only thing
that names it. The name is decided while the first command for a task is
being snapshotted, before the command is reserved, and recorded under the
raw task ID in the runtime `kaneo-branches` ConfigMap. A command that fails
to issue after that point leaves the record for its retry. Every later read uses that record: the frozen prompt of each
command, the PR lookup behind completion and dependency gates, merge
authorization, revert evidence and operator changes. Editing the title or
the project key afterwards changes nothing.

A new task is named `fix/<project key>-<number>` plus an optional slug of its
title at assignment time, for example `fix/CLA-32-use-readable-branch-names`.
The key and number are what Kaneo shows as the ticket ID and resolves at
`/task/by-ticket-id/`. The slug is the title as lowercase ASCII words joined
by hyphens, at most 40 characters, cut at the last word boundary within
that limit, or at the limit itself when the first word is longer than it. A task Kaneo
cannot number, or whose project key cannot name a Git ref, keeps the legacy
name `fix/<task-id>`. `KANEO_BRANCH_PREFIX` sets the `fix/` prefix.

Tasks worked before branches were recorded live on `fix/<task-id>`. A task
without a record reads as that name, so a merged legacy PR still completes
its card and releases its dependents. When the first new command for such a
task is issued, the dispatcher looks on GitHub for the legacy branch and for
any PR from it; if either exists, the legacy name is recorded and the work
resumes there, with every commit and PR in place. No migration moves commits
or reopens PRs. The record is written once, through a resourceVersion
conditional write, so two replicas issuing the first command agree on one
name.

The contract for workers, including homelab's `claude-pods/worker`: the Job
argv carries the raw task ID and never a branch. The branch is the `branch`
field of the frozen command payload from `POST /worker-command`, and it is
the only branch a worker may check out, push a checkpoint to or list PRs for.
Workers must not derive a branch from the task ID, the ticket ID or the
title. The raw task ID remains the identity in every report, dependency file
and board write. A fresh Job recovers the branch from the payload alone, with
no prior checkout. Preserve `kaneo-branches` with the other runtime maps: a
task whose record is lost reads as its legacy name again, and an unfinished
readable branch then needs its record restored by hand (key: the task ID;
value: the branch as a JSON string) before its next command.

## Priority queues

Status webhooks, worker completion reports, and the five-minute reconciler all
select from the same queues across configured projects. Each worker stage has one slot. Eligible
cards are selected **Urgent → High → Medium → Low → No priority**, with FIFO
within each priority. A priority the dispatcher does not recognise queues after
No priority instead of stopping the sweep. FIFO uses the latest status-change timestamp, or creation
time for a card created directly in its current column. Equal timestamps use
raw task ID as a deterministic tie-breaker; board position and webhook delivery
order do not affect selection.

New cards in To Do, In Review, or Mergeable are eligible immediately, including
when their webhook was missed. Moving away and back puts a card at the back of
its priority's queue. Changing priority retains its current column-entry time
and takes effect at the next selection. A selection already in progress is not
preempted; running workers finish normally. Strict priority can starve lower
priorities while higher-priority work keeps arriving.

Manual cards, unmet dependencies, and inactive workflow children remain gated.
Priority does not reorder a parent's frozen child plan. Stale In Progress cards
share the author queue, retaining the 15-minute recovery grace if no worker
start was recorded. Issued and running commands retain the retry timeouts above.
Unacknowledged stage reservations survive restarts and are checked on ConfigMap CAS retries,
so overlapping dispatcher instances cannot issue fresh commands to the same
slot. The named Job protects an active stage after the worker starts.
An uncertain transitional command or merge holds its stage for recovery.

Slow sweeps are coalesced; changes arriving during one are picked up by the
next webhook or five-minute sweep. A project-local rejection can advance to the
next candidate; an accepted launch, busy worker or uncertain launch consumes the
shared stage slot for that pass. Read failures that prevent ordering hold only
the affected project's stage candidates. Shared command-store uncertainty and
worker reservations still apply across all projects.
Existing PRs or integration statuses do not suppress recovery: the stage owns
resuming unfinished work. Unmerged human-review cards remain parked. Busy
workers are reported as skipped, and failed launches as errors.
`POST /reconcile?dry` performs reads only and reports the next selected cards.
The `kaneo-reconcile` CronJob remains the caller.

## Daily backlog promotion

`POST /promote`, behind the same signature as `/reconcile`, moves at most one
backlog card to To Do per UTC day. The `kaneo-promote` CronJob in `claude-pods/`
calls it once a day; the schedule is the on/off switch. A pass promotes only
when all of these hold, in this order, so only an eligible card triggers a quota
probe.

1. No stage holds an unacknowledged, transitional or unverified-merge command.
   An unreadable command record is an error, not a hold.
2. To Do, In Review and Mergeable are empty on every configured board.
   In Progress may contain workflow parents, which coordinate children without
   running a worker stage. Any other In Progress card holds promotion. Cards
   in Needs Human Review and Done do not count toward worker activity.
3. No promotion has been claimed today.
4. A backlog card qualifies: its Kaneo history shows it never moved past To Do,
   no earlier move of it out of Backlog is unresolved, it passes the launch gate
   (not `workflow:manual`, no unmet dependency, not a workflow parent or child),
   and it has exactly one in-scope `repo:` label. `author-failed` returns cards
   to Backlog, and this rule stops a failing card being retried daily; dragging
   it to To Do still retries it. A card sent back before work started is
   eligible again. "Past To Do" is the flow's column order; a move whose
   destination Kaneo did not record, or into a column the flow does not know,
   counts. Kaneo (v2.48.0) returns a task's full history when no limit is
   requested, and the dispatcher requests none; recheck this when upgrading
   Kaneo, since a truncated history would make a worked card look fresh. A card with an unresolved move is logged at
   Error and passed over, so it cannot hold every later day.
5. The work account has more than `AUTOPROMOTE_MIN_REMAINING` (required and set in
   `config.yaml`) of both its five-hour and seven-day windows left, compared in
   whole basis points.

Cards are checked one priority at a time, highest first. Within a priority,
each card's history is read once, which rules out worked cards and gives the
FIFO order; the remaining checks then run oldest first and stop at the first
card that passes. Lower priorities cost no Kaneo reads on a day a higher one
has an eligible card. The chosen card
is the first across all configured boards by the same Urgent → No priority,
oldest-first order the stage queues use, and moves through `backlog-promoted`.
The author then picks it up through the ordinary webhook and sweep path.

Probing can take minutes. The dispatcher repeats checks 1 and 2 and reads
the chosen card’s launch gate and label again just before the move. The pass then
claims the day, read at that moment, together with the chosen card, in the
`kaneo-promotion` ConfigMap through a resourceVersion-conditional write. A
claim never moves the day backwards, so a replica whose clock lags just past
midnight cannot free today for a second promotion. A
second trigger - a manual Job, a second replica during a rollout - holds instead
of promoting another card. A claim whose move then fails, or whose card someone
moved meanwhile, still counts; tomorrow is the retry. Kaneo has no conditional
writes, so a card dragged in during the final milliseconds can still land
beside the promoted one; the stage queue runs both in turn.

`kaneo-promotion` holds only that claim. It is not a key in `kaneo-commands`
because every dispatcher version reads the command store as commands, and older
replicas must never meet a key they cannot read. Whether a card was worked is
not stored by the dispatcher at all: Kaneo's history is the record, so archiving
`kaneo-commands` or rolling back the dispatcher cannot change it.

The dispatcher launches a short-lived `kaneo-usage-` Job on the same
digest-pinned image as the workers. The probe uses only the work token
and a temporary home. One Haiku request through Claude Code returns a
`rate_limit_event` covering all work-account activity, including interactive
sessions. The dispatcher lists pods by Job UID, verifies ownership and reads
the successful container's termination message. A failed probe, missing
utilization or share outside 0–1 stops promotion. Look for `promotion failed`
in the dispatcher logs. The Job allows 40 minutes including a cold
image pull. The CLI gets two minutes and must return a successful final
result. Kubernetes removes the Job two minutes after it finishes, even if
the dispatcher restarts.

To verify quota access, reopen admission after the rollout. When the board is idle and
a card qualifies, send a signed `POST /promote?dry` and check the log for
both utilization fields. A paused dispatcher accepts the request but holds
before checking quota. The scheduled trigger itself requires a working
CronJob controller.

`POST /promote` answers 202 with the body `promotion accepted`, which the
CronJob checks: a dispatcher from before promotion also answers any POST with
202, through its webhook route, and does nothing. Every outcome is one
`promoted`, `promotion held` (with a reason) or `promotion failed` log line
carrying both utilizations when available. `?dry` runs the same checks without
claiming the day or moving a card. Its `promoted` line, marked
`dry_run=true`, names the card it would have chosen.

## Worker-discovered dependencies

An author, tester or reviewer can report an existing same-project prerequisite from its frozen command. The worker records its task ID and reason in a command-local JSON file. The author publishes any unfinished changes on the original branch before reporting. A failed checkpoint sends the ticket to Needs Human Review.

Authors and testers first look for existing CI, disposable environments and verification scripts and try a real acceptance check. When an independent change in the same repository must merge first, they can propose a prerequisite by writing `__propose__` as the task ID, with a title on the first line of the reason and evidence and acceptance criteria below it. The dispatcher reuses a single open ticket with a matching title (ignoring case and whitespace) in the same project and repository. Otherwise it creates a Backlog ticket with the reporting command's repository label. Multiple matches require an explicit ticket ID. A lost create response is reconciled from a command marker on the created card. If creation cannot be confirmed, the dispatcher holds the source with a reason.

The dispatcher acknowledges the saved report and waits for the reporting Job to disappear. It then records a Kaneo **blocks** relation, comments on the yielding ticket and returns it to To Do. In a sequential workflow it moves only the prerequisite and its unfinished prerequisite siblings ahead of the parked ticket. A standalone prerequisite in the same repository goes to To Do after the source is parked. A prerequisite owned by another parent follows that parent's queue. An ordinary human hold or manual task still needs operator action.

The parked ticket can resume when the prerequisite is Done and its default-branch merge has been verified. The author continues on the existing branch and PR, incorporates a same-repository prerequisite into the branch, and preserves the rework budget. An impossible dependency, including an orchestration parent or a dependency cycle, sends the reporting ticket to Needs Human Review with the reason. A human moving the source to a different visit can supersede an outstanding handoff.

New commands use flow revision 2. The dispatcher can drain revision 1 commands. An older dispatcher rejects revision 2 worker reports during a rolling update or rollback. A worker that reaches the older replica can need normal redispatch. Restore a compatible dispatcher to continue any revision 2 work after rollback.

The command receipt in `kaneo-commands` survives dispatcher restarts. A `yielding` command reserves the source ticket while the rest of the queue continues. The parent plan in `kaneo-workflows` records which To Do visits it parked. The usual one-shot move recovery applies when Kaneo's PUT outcome is uncertain.

## Dispatcher-owned prompts

The dispatcher embeds the Markdown files in `prompts/` and freezes one selected
template, ticket description/comments, repository revisions
and result contract when issuing a command. Author commands explicitly select
fresh work, rework, resume or human review. An existing PR still requires
author execution before a completion report. GitHub lookup
failures hold the task; only a confirmed missing branch means fresh work.

`POST /worker-command` returns the persisted snapshot to the authenticated worker
that names its task and command ID. Fetching is read-only and never rebuilds the
snapshot from current templates or Kaneo. The payload is a JSON **string** whose
exact UTF-8 bytes are hashed with SHA-256; neither side reserializes it to verify
the digest. Template content has a separate digest. Protocol marker 3 prevents
new commands from reaching workers that still choose local templates. The dispatcher
continues to emit the legacy v1 timing fields for older workers during rollout.

The worker verifies identity, version, digest and result format, then renders
`{{workspace}}`, `{{verdict_file}}` and the optional `{{dependency_file}}`. Ticket/comment text is appended as data;
it is never substituted against environment variables. The worker archives the
response, exact payload, final prompt and provenance hashes under
`$STATE_DIR/commands/<command-id>/` before starting. Reusing that directory is
refused. Tool permissions, credentials and Claude invocation remain worker-owned.
The start report acknowledges the frozen digest, and the dispatcher revalidates
the selected GitHub refs/PR before granting work. Workers also revalidate before
checkout, preserve unpublished local changes, and refuse test/review verdicts
if HEAD changed during execution.

Prompt edits require a dispatcher build/rollout, not a worker image change, as
long as the execution/result contract stays compatible. Already-issued commands
keep their original snapshot, including ticket comments; subsequent edits take
effect in newly issued commands. New protocol/result formats require a worker
upgrade and are rejected by old renderers. Existing pre-upgrade commands may
still report results during a quiesced migration.

Snapshots are limited to 64 KiB, including context. Oversized tickets hold explicitly
rather than silently dropping requirements. New snapshots are admitted below a
768 KiB command-store budget; progress metadata can use reserved space up to
1000 KiB, and shrinking writes remain permitted. Finished commands remove their
heavy payload while retaining digests; uncertain commands keep it for recovery.
The latest command record is retained per task; historical exact prompts live
in the worker PVC archive, not an unbounded server-side history.

### Project review profiles

Each project can select a review profile independently of its flow:

```yaml
env:
    KANEO_PROJECTS: |
        [
          {"id": "pwz0urubiajnchag39tcbjkl", "reviewProfile": "general"},
          {"id": "wof8wnz2oryl18f4o326ki3x", "reviewProfile": "pokemon"}
        ]
```

Omitting `reviewProfile` selects the reserved built-in `general` profile, including
with legacy `KANEO_PROJECT_ID`. It retains the existing panel: Go Idioms,
100 Go Mistakes, Pragmatic Programmer and Philosophy of Software Design for Go;
the latter two for other repositories. Profiles affect only merge-stage reviews.
Author/test prompts and flow transitions remain the same.

Add or edit `review-profiles/<name>.yaml` to select specialists and give each an
individual assignment. For example, the included `pokemon` profile starts with:

```yaml
reviewers:
  - agent: pragmatic-programmer-reviewer
    prompt: |
      Focus on user-visible correctness and unnecessary complexity.
      Identify abstractions that make small product changes harder.
  - agent: philosophy-of-software-design-reviewer
    prompt: |
      Focus on whether domain rules are easy to locate and understand.
      Flag changes that spread one business rule across multiple modules.
```

Custom profiles run every listed specialist, with reports presented to the
verifier in profile order. Use installed Claude agent names. Each assignment
supplements the agent's full original charter and required reference material.
The worker checks for a completed report from each selected agent before
starting the verifier. An incomplete panel moves the card to Needs Human Review
with the reason and preserves the author rework budget. After restoring the
missing evidence, return the card to Mergeable to rerun the review.
The command archive retains each specialist's prompt and findings and the
verifier's prompt, including the paths of the reports it received.

Profile and agent identifiers use lowercase letters, digits, `_` and `-`, starting
with a letter or digit. `general` cannot be overridden. Startup rejects unknown
profile references, unknown YAML fields, extra documents, empty assignments and
empty or duplicate reviewer lists. Assignments are trusted templates supporting
`{{task}}`, `{{repo}}`, `{{branch}}`, `{{head_sha}}`, `{{pr}}`, `{{board_url}}`,
`{{workspace}}` and `{{verdict_file}}`; other placeholder names are rejected.
Dollar signs are literal. Ticket/comment text remains separate data.

Profile files are embedded in the dispatcher binary. Build and deploy the dispatcher
after editing them; select the profile in `config.yaml`, run `homelabctl render`,
and deploy the generated configuration. Adding profiles requires the selected agents and references on the worker. The example above is opt-in; the shipped deployment keeps `general`.

For the first profile-capable rollout, keep every project on `general` until all
older dispatcher replicas are gone, then enable custom profiles. Older binaries
can erase `reviewProfile` and `reviewProfileDigest` when rewriting a command,
although the frozen prompt remains intact. Before rolling back to a pre-profile
image, remove profile selections from configuration, settle outstanding custom
reviews, and archive their command metadata if it must be retained.

An issued merge command freezes the assembled instructions and records
`reviewProfile` and `reviewProfileDigest` in its `kaneo-commands` entry. These fields
survive payload cleanup. The profile digest hashes the exact YAML bytes (the
built-in panel text for `general`); `templateDigest` hashes the assembled template,
and `digest` hashes the full payload. Fetches and retries of an existing command
keep that snapshot after configuration changes or restarts. Newly issued commands
use the new selection. Installed charter/reference contents are not snapshotted.

## Go worker

Each Job runs one foreground command through `cmd/kaneo-worker` on the task image.

```sh
kaneo-worker <author|test|merge> <task-id> <owner/repository> <command-id>
```

`internal/protocol` defines the wire types shared by the dispatcher and worker.
`internal/worker` owns admission, exact prompt archives, checkout protection,
Claude execution, result parsing and reports. The task entrypoint execs the
binary as PID 1. Git, GitHub CLI and Claude remain subprocesses. Only the
dispatcher owns board transitions.

The worker holds the existing pod lock and passes its descriptor to supervised
tools, so a worker crash cannot mark a surviving tool idle. Normal completion
and cancellation clean up each tool's process group. The model availability probe is bounded. Each account
attempt uses the worker cancellation context and receives the same frozen prompt. Output and credential-redacted attempt records are bounded and archived.
A nonzero exit or error result cannot produce a passing test/review verdict.

### Execution output

The worker logs each event once as JSON on stdout and keeps a temporary copy
at `$NIGHTLY_STATE_DIR/<stage>-<command>.log`. Every line carries `task`,
`stage`, `command`, `backend` and `host`. The Job template supplies
`KANEO_WORKER_BACKEND=job`. Failed Claude attempts are
logged with their attempt identity before any fallback, and the command's
own failure is logged once more when the last attempt fails. Claude lines add `attempt` (`probe`,
`work`, `personal` or `login`), `account` and `model`.

Claude runs with `--output-format stream-json`, so its assistant text, tool
calls and tool results are logged as they happen, clipped to short previews,
alongside stage progress: checkout, model and account fallback, author
checkpointing, verdicts, CI polling, every dispatcher report and every
failure. Redaction happens on whole lines, so a credential split across two
pipe reads is still removed. A single output line is capped at 1 MiB, and an
attempt whose whole stream passes 64 MiB is stopped and fails. Only the
final `result` event decides the run, exactly as before: an earlier event, a
missing result, a cancelled or nonzero exit, or an error result all fail the
attempt, and the archived `claude-<attempt>.result.json` keeps that final line
rather than the whole stream. Loki collection of these lines is CLA-24's work;
the dispatcher never reads them, and recovery does not depend on their presence.

A running Job keeps its original digest and command when a new build lands.
Test verdict files live in the command archive, outside the repository.
Worker Claude invocations set `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1`, so a
tool timeout stops the command instead of moving it into the background.
Headless Claude otherwise waits for background jobs after its final answer,
which can keep the worker occupied after a verdict has already been written.
Testers must settle their processes before writing a verdict and must fail
unmet ticket requirements even when a defect predates the PR. Execution and
verdict errors appear in both the GitHub report and the dispatcher note.

The Job worker receives SIGTERM directly. During graceful shutdown the author
commits dirty work as a `stash:` checkpoint, pushes it and reports the branch
and SHA. Returning the card to To Do resumes from GitHub. A tester posts its
GitHub status and comment before reporting the interruption. A failed push
is reported, and any unpushed changes are lost when the pod disappears.
Before staging or pushing, a conservative path check refuses known credential
and runtime paths: `.env`/`.env.*` (except example/sample/template), credential
dotfiles and key files, private tool directories, caches, `node_modules`,
`.venv`, `.terraform`, `.nightly`, `books`, `downloads`, and `references`.
It checks non-ignored new files, tracked changes, and authored commit history,
including files deleted by a later commit. A refused checkpoint leaves the
entire index, working tree, and local commits intact and reports the offending
path. No remote recovery is promised until the private material is removed
from unpublished history/index and local-only files are ignored. This is a
path policy, not a secret scanner: repositories still need appropriate ignore
rules, and credentials must never be embedded in source files.
A cancellation that lands during the brief reporting tail is not budgeted; the
stale timeout reclaims that command. A cancelled merge review reports nothing:
the running command holds its slot until the stale timeout and is then
reissued, and a merge already authorized stays held for explicit recovery.

Merge authorization precedes a durable intent, then the exact-head GitHub merge
request. The confirmed merge SHA is archived before any completion report.
Post-merge verification queries that commit, and uncertain writes are never
replayed. Inspect `merge-intent.json`, `merge-completed.json`, `revert-intent.json`
and `revert-merge-completed.json` with GitHub before manually recovering a held
command. Archive directories and records are synced before work depends on them.

Workers send structured rework notes; the dispatcher formats the historical
receipt that its retry counter recognizes. Workers no longer know the receipt
headline. Before merge, unknown, incomplete or truncated CI observations move
the card to Needs Human Review with a recovery note instead of repeatedly
running the same test. Pending CI still holds the command for a later retry.
Repositories must run independent CI on every eligible PR and its merge commit,
including documentation-only changes; the worker's own integration status is
not independent CI. Post-merge uncertainty still requires explicit recovery.

Build with `make worker`; the companion homelab Dockerfile builds this command
from a reviewed source commit. Deploy the service before the matching worker
image. Protocol marker 3 refuses older Bash workers, which cannot send the new
structured reports. Quiesce existing runs first; inspect old repository-local
`.nightly-verdict` scratch files and dirty checkouts before enabling commands.
The Go worker preserves existing work and does not silently clean a checkout
left by an older worker.

Bash remains only for entrypoints and best-effort disk/cache housekeeping.
The separate account helper still used by desloppify is unchanged. Go execution
and failure-path tests live with the worker; image entrypoint and maintenance
checks remain in homelab. No CI tool version is pinned by this migration.

## Board and command state machines

`looplab/fsm` owns all automated column transitions in `ticket_fsm.go`, including
worker starts/outcomes, child activation, parent completion and observed merges.
The command FSM owns `issued → starting → running → reporting → finished`.
Guards and durable compare-and-swap writes run outside FSM callbacks.

![Ticket lifecycle](docs/ticket-fsm.png)

![Worker commands](docs/command-fsm.png)

Kaneo commits manual UI/CLI changes before sending a webhook. The operator
observation FSM accepts all seven known destinations, including pausing and
reopening work; it cannot veto or undo a user's saved drag. Automation rereads
the card and applies its own gates. [Operator transition graph](docs/operator-fsm.png).
`make graph` uses the library's `fsm.Visualize` on the production factories for
all four graphs, including the parent queue below.

Before a merge or revert, workers request authorization for the exact assigned
PR and reviewed head. Merge authorization is persisted before GitHub is called.
The card stays Mergeable while the worker checks runs for the exact merge commit
and base branch; only verified success reports Done. Missing/unknown CI stays
held. Reconciliation and dependency checks cannot turn an unverified commanded
merge into completion, even after four hours. A human's separately merged PR
can still be reconciled after default-branch verification.

Revert authorization records the original PR as invalidated *before* GitHub is
called. This survives a lost final report. A confirmed revert returns the card
to To Do; the invalidated PR cannot release dependencies. Replacement work needs
a newer qualifying PR. The worker verifies/compensates only its command's PR,
never a daily list of unrelated merges.

### Recovering an uncertain command

Command and move intent entries use the task ID and `move.<task-id>` keys in
`kaneo-commands`. Revert evidence uses `reverted.<task-id>` and must survive
command replacement. Kubernetes resource versions protect competing writers;
unrelated metadata conflicts are retried without replaying a board PUT.

When a merge worker reports successful CI on the merge commit, the dispatcher
records its command ID in the Done move intent. If the move lands and the
final acknowledgment is interrupted, the next reconciliation checks the
current repository, merged PR and authorized head, revert evidence, and the
exact Mergeable-to-Done visit. It finishes the matching command and releases
the merge slot. This recovery only reads the external systems.

Older move intents without a command ID, mismatched evidence, and other
uncertain `starting` or `reporting` commands require operator recovery:

1. Pause admission and confirm the old worker and its tools have exited.
   Inspect the card activity and the command's exact PR/head,
   merge commit, CI runs, and any revert PR. Save a copy of `kaneo-commands`.
2. Use `kubectl edit configmap kaneo-commands -n claude-pods`. For work that did
   not merge, remove only that task's command and `move.<task-id>` entries, then
   explicitly return the card to the appropriate work column. Preserve other
   tasks and every `reverted.*` record.
3. For a confirmed, healthy merge, retain its PR/head binding and set the task's
   command to `phase: finished`, `outcome: merge-succeeded`; then reconcile or
   mark Done. Do this only after checking CI for the actual merge commit.
4. For an actual revert, preserve `reverted.<task-id>`, remove that task's command
   and movement claim, and return it to To Do for replacement work. A tentative
   revert invalidation may be removed only after proving no revert landed and
   verifying the original merge remains the intended healthy result.

The ConfigMaps are runtime data, not Argo-managed manifests. Their size is
bounded by Kubernetes' ConfigMap limit; archive finished records deliberately
before growing this beyond a small board. Never delete unresolved claims or
revert evidence as routine cleanup. Kaneo still lacks conditional writes, so a
manual edit racing the final API read/write remains a limitation.

## Sequential subtasks

A card with Kaneo `subtask` relations is a parent queue. Move it to To Do:
its plan is saved, it moves to In Progress, and only its first child moves
from Backlog to To Do. The parent is never sent to a worker. The existing
minute sweep advances the queue after each selected child is **Done and its
newest exact-branch, same-repository PR is merged into the default branch**.
A closed PR or a card manually marked Done is insufficient. The parent becomes
Done after the last child meets that condition.

Children are ordered by structured `blocks` dependencies, with ticket number
breaking ties. This order is saved when the parent starts; board position does
not reorder a running queue. External prerequisites must also be Done with a
merged PR, but the dispatcher never starts them. Cycles, shared/nested subtasks,
missing tasks, changed plans, reopened completed children, and later children
outside Backlog block progress. Both webhook and reconcile launches enforce
these gates, including a final check before command reservation. Removing a relation cannot
turn a saved child or parent into unrestricted standalone work.

An active child joins its stage priority queue and retains the 15-minute
issued-command / four-hour started retry policy. A child returned to Backlog or parked for human review holds its
place; subsequent children remain untouched. Retry a failed child explicitly
by moving that child to To Do. Pause a parent by moving it to Backlog; this
prevents new launches, but does not cancel an already-running worker. Resume
by moving the parent to To Do (or In Progress).

Label a task `workflow:manual` to exclude it from **all** worker stages,
including a direct drag to Mergeable. Complete/review/merge that task manually,
then mark it Done; its queue verifies the merge before advancing. This is a
manual gate, not an approval token: removing the label enables automation and
must be a deliberate operator decision. CLA-27 uses this gate for cutover.
The dispatcher does not infer approval from ticket prose or worker comments.
Stage entrypoints require a dispatcher-issued command ID and have no sweep
mode. Manually executing a worker does not bypass dispatcher authorization.

The parent queue uses [looplab/fsm](https://github.com/looplab/fsm) for its phase transitions:

| Phase | Meaning | Next transition |
| --- | --- | --- |
| `ready-child` | The selected child has not been activated by the queue. | Claim its activation after dependency and manual gates pass. |
| `awaiting-child` | Activation was claimed or an explicit start was observed. | Wait for Done plus a qualifying merge, then select the next child. |
| `children-complete` | Every child met the completion gate. | Claim the parent's move to Done. |

![Sequential child workflow](docs/workflow-fsm.png)

The red node is the initial phase. Both merge events require Done **and** a
qualifying merged PR. The `ready-child` self-loop handles a child completed
before the dispatcher observed its activation. `child-activated` means an
activation was claimed or an explicit start observed; worker-start receipts
still control the separate four-hour grace period.

Run `make graph` with Graphviz installed to regenerate the DOT and PNG. The
build-only generator calls `fsm.Visualize(newWorkflowFSM(readyChild))` using
the production transition table in `workflow_fsm.go`.

A separate pending move records the task, source/target columns, and observed
column visit. `nextWorkflow` selects library events without I/O; its executor saves the
proposed state with CAS before performing a newly claimed move. A loaded pending
move is observed and acknowledged, never replayed. Pauses, manual flags, and
unmet dependencies are live guards rather than additional stored states. Parent
identity and eligibility checks are shared with direct-child dispatch. Ordering
includes dependency paths through external tickets without activating them.

The runtime ConfigMap `claude-pods/kaneo-workflows` stores one JSON value per
parent. It is created by the service, has no secrets, and is deliberately not
an Argo-managed manifest. Kubernetes resource versions protect competing
selections and one-shot movement claims during rolling deployments. Preserve
this map across restarts/deployments; deleting it discards progress and the
record of attempted moves. Its RBAC is in `rbac.yaml`; no new environment
settings or Vault secrets are needed.

Kaneo has no conditional PUT. Each automatic transition is claimed durably
**before** its PUT to prevent duplicate deliveries overwriting newer worker
state. If the process dies or an API call fails after that claim, the next
sweep observes the result but does not blindly repeat the write. If the card
never moved, inspect the workflow log and recover explicitly: move the selected
child to To Do, a starting parent to In Progress, or a fully completed parent
to Done after verifying its children. A concurrent human edit between the final
GET and PUT remains subject to Kaneo's existing API limitation. To change a
saved plan, pause the parent and settle any worker first; restore the original
relations to resume, or deliberately reset that parent's saved state after
reviewing every child's status. Do not delete the whole map to reset one queue.

For the migration backlog, the order is CLA-22 → CLA-23 → CLA-24 → CLA-25 →
CLA-26 → CLA-27. CLA-23 additionally waits for CLA-20; CLA-27 stays manual.
These cards remain in Backlog until CLA-28 is activated after this service
change is deployed.

## Layout

```
main.go        process lifecycle: logging, timeouts, shutdown
server.go      routes, metrics middleware, the bounded signed read
dispatch.go    the column table, label lookup, launch gates and command issuance
job.go         Job label checks, rendering, creation and cleanup
worker-job.yaml the worker Job, copied from homelab's claude-pods/worker/job.yaml
queue.go       priority/FIFO ordering and durable stage admission
http.go        authenticated JSON requests and response validation
reconcile.go   the sweep, and the GitHub questions it asks
branches.go    the one recorded branch per task, and how a new task gets its name
promote.go     the daily backlog promotion and its gates
usage.go       the work account’s quota check in usage-job.yaml
workflow.go    dependency gates and durable sequential parent queues
workflow_fsm.go looplab/fsm transition table, also used by make graph
kube.go        Kubernetes clients and worker image cache lookup
rbac.yaml      Job, quota, runtime ConfigMap and image cache permissions
config.yaml    what this service is, for homelabctl
deploy/        Kubernetes manifests, rendered from config.yaml
```

Startup configuration comes from the environment, and every
secret in it is a key under `secrets:` in `config.yaml`, read from Vault.
The Vault role that allows those reads is derived from the same file:

```sh
homelabctl vault          # print the policy and role
homelabctl vault --apply  # write them
```

## Build and test

```sh
make test                 # go vet, go test -race. What CI runs.
make build
```

The tests use fake Kaneo, GitHub and Kubernetes clients. Set
`HOMELAB_CHECKOUT` to a homelab checkout to verify the complete Job spec
and the output of the operator's launcher against the dispatcher renderer.

## Deploy

CI builds the image. Argo CD Image Updater tracks its
digest and the `kaneo-dispatcher` Application syncs it. The Service
answers on 80 (what the generated Ingress routes to) and on 8080, which
is the port Kaneo's webhook integration and the reconcile CronJob post
to: `http://kaneo-dispatcher.claude-pods.svc.cluster.local:8080`.

`deploy/` is rendered from `config.yaml`. Adjust it with `patches` there,
keyed by resource kind, rather than editing the manifests. `homelabctl register` publishes `deploy/kaneo-dispatcher/argocd.json` into the homelab repository.

### Command protocol rollout

Before changing an incompatible command protocol, pause new reservations
and drain existing attempts. Deploy compatible workers and dispatcher
through GitOps. Confirm Argo CD sync, the running dispatcher revision, the
image pinned on the task cache, signed dry reconciliation, and the strict
v1 worker acknowledgment. Preserve `kaneo-commands`, `kaneo-workflows`,
`kaneo-promotion` and `kaneo-branches` across upgrades and rollbacks. Exercise an unlabelled
disposable card through author, test and merge. Check that a gracefully
interrupted author pushes a checkpoint and that a fresh Job resumes its SHA.

The original scaffold was generated with
`homelabctl init kaneo-dispatcher --runtime go-service --no-spec` at `521e1db`.

### Worker Job verification

For homelab PRs touching the worker verification workflow or `claude-pods/`,
the test command includes the `worker-job-evidence` artifact from the
repository's Verify worker Job PR workflow. The dispatcher checks the repo, PR,
head, workflow path and verifier source, artifact identity, digest and named
results. The reviewer receives the test's frozen receipt and can inspect its
Actions link. A changed head or ticket title/description requires a fresh test.
Missing or unusable evidence holds the ticket with an explanation; a verified
failing required check cannot authorize a merge. Changes to the verifier itself
need independent review. Reading private workflow artifacts requires Actions
read access for the dispatcher's GitHub credential.

### Keeping a PR current with its base

Before testing, panel review and merge authorization, the dispatcher checks
whether the PR head contains the current default-branch commit. A stale head
returns to To Do for the author to merge the base into the existing branch,
resolve conflicts, run checks and push. Testing and the panel run on the
updated head. The dispatcher records the repair separately from product
defects. Two automatic base updates are available in a continuous repair
chain. Further base drift goes to Needs Human Review. If a signed revision needs a base
update, the dispatcher holds it for a new operator decision.

### Request a revision from Needs Human Review

Use a GitHub SSH authentication key registered to the dispatcher's configured
repository owner. The dispatcher verifies the SSH signature against that
account's public keys. It refreshes the first 100 keys at most once per
minute. The operator keeps the private key locally. This route works with the
existing worker image and the normal author, test and specialist review stages.

A manual move to Needs Human Review can precede worker shutdown. Submitting
a revision while that Job is active or terminating returns HTTP 409 and
preserves the original command. Retry the signed request once the Job has
disappeared if the visit, criteria and PR head are unchanged.

Prepare a decision for the task's internal Kaneo ID. This captures its current
human-review visit, command, ticket criteria, PR and head. Inspect the ticket,
original panel finding and PR before editing the decision.

```sh
scripts/operator-change prepare ~/.ssh/id_ed25519 TASK_ID | jq . > decision.json
```

Edit the following four fields. For a repeat of the worker credential finding
on homelab PR #218, a decision might contain the following values. Use the
actual filenames for the target revision.

```json
{
  "change": "Mount the in-cluster token only in the worker container. Verify the reference init container has no token.",
  "paths": ["claude-pods/worker/job.yaml"],
  "workflows": ["verify-worker-job.yml"],
  "mergeWhenVerified": true
}
```

Set `mergeWhenVerified` to false to have the panel return the
revised PR to a human following a pass.

```sh
scripts/operator-change submit ~/.ssh/id_ed25519 decision.json
```

Submit the same file again if the response is lost. The dispatcher retains
one decision per hold and posts progress on the ticket. Each workflow must
produce a successful pull-request run on the revised head. The specialist
panel reviews that same revision before merge. A changed scope, failed
condition or new material risk returns the card to a human. The existing
parent workflow releases its next child after a confirmed merge.
