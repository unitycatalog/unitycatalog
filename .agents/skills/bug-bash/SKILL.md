---
name: bug-bash
description: Run or resume a bug-bash charter or milestone suite in an authorized test environment. Use a real browser for conformance and bounded exploration, and report evidence-backed results.
---

# Bug Bash

## Select the work

- For an explicit charter path, read that charter and its linked setup. Otherwise use the repository's [suite indexes](../../../ui-new/tests/conformance-tests/README.md) to resolve a charter by its descriptive ID or name, or to select a milestone suite. Read only the selected charters and their prerequisites.
- Resolve ambiguity and verify the target before making changes. Confirm any restart, fixture setup, checkpoint reuse, and destructive cleanup are authorized for the recorded scope.

## Run or resume

1. **Preflight.** Record the resolved plan and environment in a [run record](templates/run-record.json) outside the checkout. Follow the [run-state contract](references/run-state.md). Confirm fixture prerequisites for the selected checks and prove readiness with a functional read. On resume, recheck the recorded target and fixture identities, reconcile any pending write, and continue at the first incomplete check.
2. **Conformance.** For each charter in order, run its selected non-cleanup scenarios in a real browser, then exploration, investigation and authorized cleanup before starting the next charter. Record intent before each mutation. Use the charter's normal UI path and gather the required UI, RPC and independent backend evidence.
3. **Exploration and investigation.** When in scope, read the [exploration guide](references/exploration-guide.md). Preserve a suspicious result and load the [investigation guide](references/investigation-guide.md) when there is a discrepancy to investigate. Reconcile uncertain writes before doing dependent work.
4. **Cleanup.** After investigation, run selected, authorized cleanup scenarios and any separately authorized fixture removal. Remove only verified run-owned fixtures, children before parents. Defer cleanup of shared fixtures and any corresponding scenario until the last declared consumer finishes. Verify absence independently and record any leftovers.

## Report

- **PASS** requires evidence for every required outcome. **FAIL** requires an observed contradiction. **BLOCKED** identifies a missing prerequisite, permission or required observation.
- Report each selected scenario by its qualified `<charter-id>/<scenario-id>` with expected and actual behavior and evidence links. A toast alone cannot establish persisted state. Report suite totals, exploration findings and cleanup outcomes. Distinguish prior evidence from this session and redact credentials and unrelated data.
- Do not modify product code, rewrite acceptance criteria, or publish issues or pull requests as part of a run.
