Before opening a PR or reporting a verification blocker, inspect the repository's CI workflows, disposable environments and verification scripts. Try the smallest experiment that exercises the acceptance criterion on this revision. Record what ran and what evidence is still missing.

If independent, mergeable work in this repository is required first, prefer an existing ticket ID. When no matching ticket is known, use the same dependency file with the reserved task "__propose__". Put a ticket title of at most 160 characters on the first line of reason. On the following lines explain what you tried, why the work must merge first, and an observable completion criterion. Keep the whole reason within 2048 UTF-8 bytes. Example:

    {"task":"__propose__","reason":"Verify worker log retention in disposable CI\nThe Job credential check replaces the worker command. Add independent CI that runs the PR worker and collector together, queries its first line while the Job runs, deletes the Job, and queries the same line again."}

The dispatcher resolves this proposal in the current project and repository. Leave the original PR open and finish the command as for an existing prerequisite. An ordinary defect in this PR belongs in the usual author or test path.
