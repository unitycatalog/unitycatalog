# Local finding

- **Title**
- **Kind** — Conformance failure, exploratory finding, or simulation
- **Context** — Charter ID or qualified scenario ID, run ID, checkout and product revision, environment, browser, fixture
- **Steps and inputs**
- **Expected behavior** — Link the charter or contract
- **Actual behavior and user impact**
- **Reproduction** — Reproduced, intermittent, not reproduced, or retest blocked. Include successes out of attempts, and any blocker.
- **Severity and rationale** — High for data loss, corruption or a core workflow blocked without a workaround. Medium for functional degradation with a workaround or limited scope. Low for usability friction with the workflow still available.
- **Evidence** — Sanitized UI, RPC and independent backend observations with timestamps and paths. Mark unavailable layers explicitly.
- **Suspected component and confidence** — First observed disagreement, hypothesis, and a check that could confirm it.
- **Duplicate check** — Repository, date, queries, open/closed matches and links, or unavailability. State candidate status.

## Local issue draft

For a new product issue candidate, use the repository's [bug report template](../../../../.github/ISSUE_TEMPLATE/bug_report.md). Put the actual behavior and impact under **Describe the bug**, minimal steps under **To Reproduce**, the contract under **Expected behavior**, and environment under **System**. Include sanitized evidence, reproduction frequency and duplicate-search results in **Additional context**. Supply links a human reviewer can assess. Findings with simulated evidence, a known duplicate, or an incomplete duplicate check stay in the local report.
