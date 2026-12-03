---
name: bug-bash
description: Run or resume a named bug-bash charter in an authorized test environment. Use a real browser for conformance and bounded exploration, and produce evidence-backed results and local findings.
---

# Bug Bash

## Select the charter

- For UC-001, read [the Catalog lifecycle charter](references/uc-001.md). For another charter, use the instructions supplied for that charter.
- Resolve unclear scope or target before changing state. Confirm any restart and destructive cleanup are explicitly authorized for this run.

## Run or resume

1. **Preflight.** For a fresh run, copy [the run record](templates/run-record.json) into a persistent directory outside the checkout. Record the revision, target, environment, browser and selected scenarios. Prove readiness with a functional read before acting.
2. **Resume.** Load the existing record and evidence. Recheck revision, target and fixture identities with independent reads. Keep supported results and continue with the first incomplete selected scenario. Reconcile an interrupted write before retrying. A missing record alone does not prove a request never committed. If ownership or the outcome is uncertain, report BLOCKED for the affected action.
3. **Conformance.** Follow the charter in a real browser, using the normal UI path and observable state. Before each mutation, save the intended action and ownership or absence evidence in `last_action`. After checking its outcome, update that entry, the scenario and any fixture IDs. Keep evidence paths relative to the run record and replace the record only after the new snapshot is complete.
4. **Exploration.** When in scope, read [the exploration guide](references/exploration-guide.md) and run bounded probes. For a suspicious result, read [the investigation guide](references/investigation-guide.md) to reproduce, investigate and prepare a local finding.
5. **Cleanup.** For explicitly authorized cleanup, confirm the target and exact run-owned resource identity immediately before deletion. Use the charter's normal UI path and verify absence independently. Record leftovers and why they remain.

## Report

- **PASS** requires evidence for every required outcome. **FAIL** records an observed contradiction. **BLOCKED** identifies a missing prerequisite, permission or required observation.
- For each selected scenario, record expected and actual behavior with relevant UI, RPC and independent backend evidence. A toast alone cannot establish persisted state. Distinguish prior evidence from this session and redact credentials and unrelated data.
- Report exploratory observations and their reproducibility separately. Include cleanup status and unresolved questions in the final report.
- Do not modify product code, rewrite acceptance criteria, delete unowned resources or publish issues or pull requests as part of the run.
