# Multi-project dispatch implementation plan

## Outcome and scope

One dispatcher accepts a manually maintained list of Kaneo projects, all initially
using the existing `default` flow and sharing the existing worker capacity.
Implement and validate the code and deployment configuration in a branch. Do not
merge, deploy, change live boards, or start real worker jobs as part of development.

## Configuration and flow boundary

- Add `KANEO_PROJECTS`, a strict JSON array of `{ "id": "...", "flow": "default" }`.
  An omitted flow means `default`. Reject unknown fields, duplicate/empty IDs,
  empty arrays, malformed input, unknown flows, and simultaneous old/new settings.
- Keep `KANEO_PROJECT_ID` as a single-project compatibility input when the new
  variable is absent. Parse configuration before initializing Kubernetes clients.
- Give the current flow a named code boundary for routes, required columns,
  ticket transitions, sequential parent/child behavior, and prompt selection.
  No configurable workflow engine, new stage types, or worker protocol changes.
- Keep deployment configuration on the original project for the first rollout;
  document the exact two-project configuration as the second rollout step.

## Project ownership and shared state

- Introduce a project-scoped dispatcher facade embedding a pointer to the shared
  dispatcher. It carries immutable project ID and flow identity. Never copy or
  mutate the shared dispatcher to switch projects: its mutexes, API cooldown,
  wait group, client and Kubernetes stores remain shared.
- Remove the shared receiver's project field and move every project-sensitive
  method to the facade; promoted Go methods do not dynamically dispatch overrides.
- Use a concrete flow definition, initially `default` revision 1. Retain revision
  semantics for issued commands; future incompatible flows need a new revision.
- Scope task reads, prompt snapshots, dependency/parent checks, launch rechecks,
  and board writes to that exact project, not merely any allowed project.
- Keep cross-project relations unsupported and fail them closed.
- Extend persisted commands with project ID and flow identity. Resolve reports
  and prompt retrieval from their stored command identity, not the webhook or
  current project order. Check live task ownership before effects.
- Legacy commands with a frozen prompt can recover project ID from that prompt
  after validating its digest and task identity. Missing identity must never be
  guessed from the first configured project: fail closed with an actionable error.
  Preserve compatibility with finished historical records that no longer have a
  prompt, where they are only evidence rather than authorization for a new effect.
- Persist recovered legacy identity through guarded CAS before terminal handling
  clears the prompt. Test a migrated completion followed by a command-scoped note.
- Removing a project stops new scheduling. Already-issued identified commands may
  finish under their recorded default flow; no next-stage work is scheduled for
  removed projects. Do not reinterpret running commands under a different flow.

## Reconciliation and scheduling

- Retain one sweep lock. Read each configured board sequentially, validate its
  required column slugs, and collect eligible cards into one queue before launches.
- Queue entries carry their project scope. Sort globally by existing priority,
  then column-entry/creation time, then task ID. Configuration order has no priority.
- Preserve shared stage reservations, CAS retries and physical pod locks across
  projects, restarts and overlapping dispatcher replicas.
- Missing/incompatible/unreadable boards produce project-qualified errors and do
  not prevent healthy projects from being scanned. Existing shared credential,
  API cooldown and command-store uncertainty remain conservative; do not weaken
  shared reservations to work around a project error.
- Card eligibility errors suppress selection only for that project's stage;
  shared command-store reservations and pod conflicts remain global. Test a bad
  card in A beside a valid same-stage card in B, not only a missing board.
- Webhooks remain scheduling nudges to the same global sweep; only allowlisted
  boards are scanned. Keep the five-minute reconciliation fallback.
- Include project identity in diagnostics and launch logging. Validate boards on
  each sweep so manual column changes are observed without stale caching.

## Validation

- Extend the Kaneo fake to return boards filtered by project.
- Behavioral tests: both configured projects work; unlisted projects do not;
  global priority/FIFO and one shared stage reservation; bad-board isolation;
  project-specific prompts and report transitions; moved-card rejection;
  cross-project relations rejected; legacy command compatibility; removed-project
  in-flight completion without new scheduling; strict config parsing.
- Preserve all existing workflow, command/recovery, race, and worker tests.
- Add a barrier-synchronized race between two project scopes issuing the same
  stage; exactly one reservation wins and retains its own project identity.
- Run `make test` (vet plus race tests), dispatcher and worker builds, and generated
  manifest consistency checks using the repository's existing tooling.

## Review and rollout

1. Review this plan with Go Idioms, 100 Go Mistakes, and Systems Engineering.
2. Incorporate findings before implementation.
3. Implement, test, and have the same specialists review the final diff. Fix valid
   findings and ask the affected reviewers to re-review.
4. Prepare a reviewable branch/PR; keep live rollout separate. First run the new
   binary with only the original project, verify existing in-flight recovery,
   then add the new project after board/webhook preparation and a dry sweep.
5. New board requires `backlog`, `to-do`, `in-progress`, `in-review`,
   `needs-human-review`, `mergeable`, and `done`. The new board currently lacks
   backlog, needs-human-review and mergeable. Test a controlled full lifecycle
   only during the separately authorized production rollout.
6. All old dispatcher replicas must drain before enabling project two: old code
   can discard new command fields on rewrite. Once project-two commands exist,
   rollback must use a multi-project-capable image until they finish or are
   explicitly recovered. Removing a project never removes its stage reservations.

## Progress

- [x] Inspect current source and establish isolated branch.
- [x] Plan reviews and revisions (Go Idioms, 100 Go Mistakes, Systems Engineering).
- [x] Implementation and behavioral tests.
- [x] Final reviews and validation.
- [x] Reviewable delivery and rollout instructions.

## Results

Go Idioms, 100 Go Mistakes, and Systems Engineering reviewed the plan before
implementation and the completed diff. Plan findings were incorporated above.
The final systems review caught an outdated queue-description paragraph; it was
corrected and re-reviewed. All three final reviews have no remaining findings.

Validation passed: `HOMELAB_CHECKOUT=/Users/chris/homelab make test` (vet and all
race tests), `make build worker`, `homelabctl check deploy`, and regeneration
with `homelabctl render` leaving `deploy/` unchanged. Focused tests also cover
the second-project lifecycle, project removal with an outstanding reservation,
legacy completion followed by an artifact report, and command identity errors.

Production rollout remains separate. The committed configuration retains only
the original project; README contains the two-project configuration and board
preparation/rollout/rollback procedure. No live board or workload was changed.
