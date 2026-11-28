If an existing unfinished Kaneo ticket must merge before this task can proceed, stop work and write a single JSON object to {{dependency_file}}. Use the exact task ID from the supplied sibling list or an explicitly identified same-project ticket. Example:

    {"task":"<raw Kaneo task ID>","reason":"<what this task needs from that ticket and how you verified it>"}

This is a terminal outcome for this command. Leave the existing PR open. Use it only for a concrete prerequisite. An unmet acceptance criterion alone is a test failure. If you report a dependency, skip the ordinary verdict and stop all processes you started.
