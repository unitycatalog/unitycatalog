<!--
Thanks for the pull request. Before you open it:
- Title: `[Component] What this PR does`, for example `[Server] Validate storage paths on create`.
  Components: Server, Spark, Hadoop, Client, Python, UI, CLI, API, Helm, Docs, Build, Docker (see "Contribution workflow" in AGENTS.md).
- A change over 100 lines (not counting tests), or one that changes user-facing behavior, needs a GitHub issue agreed first (see CONTRIBUTING.md). Small patches and bug fixes do not need one.
- Open the pull request as a draft until it is ready for review.
- Keep this description in sync with the diff as the pull request changes.
-->

## What changes were proposed in this pull request?

<!--
A short list of the changes. Link the design document if there is one.
For a stacked pull request, list the stack and say which pull request this one depends on.
-->

## Why are the changes needed?

<!--
What is broken or missing without this change. For a bug, how to reproduce it.
Link the issue with "Closes #1234" so it closes on merge.
-->

## Does this PR introduce any user-facing change?

<!--
Anything a user, operator or client can see: the REST API or OpenAPI spec, server properties and configuration,
the CLI, the UI, error codes and messages, the database schema, connector behavior.
If yes, show the behavior before and after, and call out any break with a released version and its migration path.
If no, write "No".
-->

## How was this patch tested?

<!--
The tests you added or changed, and the commands you ran, for example `build/sbt "server/testOnly <Suite>"`.
Say which databases (H2, PostgreSQL, MySQL) or storage the tests ran on when it matters.
If you tested by hand, give steps a reviewer can copy and run. If you added no test, say why.
-->

## Checklist

- [ ] The sections above are filled in, and a related issue, if any, is linked.
- [ ] Tests cover the change, or the testing section says why not.
- [ ] Docs under `docs/` are updated for a feature change, and an API change includes the regenerated `api/` docs.
- [ ] Commits are signed off (`git commit -s`) and the code is formatted (for Java, `build/sbt javafmtAll`; for other code, see "Formatting and lint" in CONTRIBUTING.md).
- [ ] I understand every line of this change and can explain it in review (see AI_POLICY.md), and the non-obvious parts have comments.
