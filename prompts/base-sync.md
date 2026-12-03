Update the existing PR #{{pr}} in {{repo}} with the pinned base {{base_sha}}.
Keep the existing commits and merge the base into {{branch}}. Resolve only
conflicts required by that merge, preserving the intent of both sides.
Run the repository checks on the combined tree and push the result to the
existing PR. If choosing a resolution would change the ticket's requirements,
stop and explain the decision needed. The tester and panel will check the new head.
