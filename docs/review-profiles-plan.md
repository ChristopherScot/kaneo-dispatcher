# Project-specific reviewer prompts

## Outcome

Allow a Kaneo project to choose a named review profile independently of its flow.
Each profile selects specialist agent names and supplies an individual assignment
for each specialist. This changes the merge-stage review coordinator's prompt;
author/test prompts, lifecycle transitions, and final verdict parsing stay intact.

## Implementation

1. Add optional `reviewProfile` to `KANEO_PROJECTS` entries. Omission selects
   `general`, which preserves the current Go/non-Go reviewer panel selection.
   Keep `general` as a reserved built-in profile to avoid inventing a conditional
   rules language just to reproduce existing behavior.
2. Embed custom `review-profiles/*.yaml` alongside existing prompt assets. Files
   contain `reviewers: [{agent, prompt}]`; filenames identify profiles. Parse with
   strict YAML fields, rejecting extra documents, empty/duplicate reviewers,
   malformed identifiers, missing assignments, and unknown project references.
   Validate the catalog before Kubernetes client setup; treat it as immutable.
   Include the proposed `pokemon` example, but do not change live configuration.
3. Replace the hardcoded panel section in `prompts/review.md` with a panel marker.
   Reviewer assignments are trusted templates supporting the existing dispatcher
   placeholders (`task`, `repo`, `branch`, `head_sha`, `pr`, `board_url`) and worker
   placeholders (`workspace`, `verdict_file`). Reject unknown `{{...}}` tokens
   during catalog load. Dollar signs remain ordinary text; ticket/comment data
   stays literal. Existing workers render local placeholders across all instructions.
   Shared instructions tell the coordinator to read each full original charter and its
   required references, preserve each charter, and return NO-MERGE if a required
   reviewer cannot run, including the general panel. Do not substitute a reviewer
   or silently skip one. Preserve the general panel's existing non-Go exclusion.
4. Carry the selected immutable profile on the project scope used for new command
   issuance. Assemble the full prompt before the existing size limit/digest and
   persist it in the command snapshot. Record profile name and content digest on
   the dispatcher-owned command record, retaining them after prompt cleanup.
   Do not add fields to the worker wire protocol: existing workers receive the
   same prompt schema and final verdict contract.
5. Command fetch/start/completion/retries use the persisted snapshot and identity,
   never re-resolve a profile against current project configuration. Old commands
   without profile metadata remain supported. New commands use updated profiles.
   Profile snapshots cover supplemental assignments, not installed charter contents.
6. Document where to add/edit files, select profiles, rebuild/deploy, and inspect
   recorded metadata. The coordinator still orchestrates specialists; enforcing
   machine-readable completion receipts for every reviewer is outside this change.

## Validation

- Default assembled review instructions retain today's Go/non-Go panel.
- Different projects produce different reviewer assignments for the same stage;
  author and test modes remain unchanged; unknown profile references fail startup.
- YAML/schema failures are rejected, including duplicate/empty reviewers,
  unrecognized fields, extra YAML documents, and path-like identifiers.
- A command issued under profile A can be fetched and completed after the configured
  profile/catalog changes; its snapshot/digest/metadata survive restart and cleanup.
- Test the composed profile prompt through the actual worker renderer, including
  supported dispatcher/local placeholders and literal dollar signs. Unknown
  placeholders fail catalog loading; oversized composed prompts fail issuance.
- Run vet/race suite, dispatcher/worker builds, and manifest consistency checks.
- Review the plan before implementation; review the code with Go Idioms,
  100 Go Mistakes, and Systems Engineering, fix findings and re-review affected work.

## Delivery

Prepare a reviewed PR from the current main branch. No production deployment,
board edits, reviewer charter edits, or new review-engine protocol in this task.

## Progress

- [x] Inspect current implementation and specialist charters/descriptions.
- [x] Plan reviews (Go Idioms, 100 Go Mistakes, Systems Engineering).
- [x] Implementation and tests.
- [x] Code reviews (Go Idioms, 100 Go Mistakes, Systems Engineering); fixed and
  re-reviewed mixed-version rollout documentation.
- [x] Full validation: vet/race suite with homelab contract, dispatcher/worker
  builds, deploy validation and clean manifest regeneration.

The branch is ready for PR delivery; merging and production rollout are separate.
