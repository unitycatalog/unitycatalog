# Run state and recovery

Use one writer and one [run record](../templates/run-record.json). Save evidence first, then atomically replace the record. Use paths relative to the record for evidence and record timestamps with a timezone.

## Required records

- **Plan and environment.** Record the ordered charter IDs and paths, their checkout and revision, selected IDs using the [charter and scenario naming convention](../../../../ui-new/tests/conformance-tests/README.md#charter-and-scenario-ids), product checkout and revision where available, target, backend, browser, and auth mode. Use `environment.setup` for the identity and settings required by the selected setup guide. Reconcile recorded inputs before resuming.
- **Scenario results.** Key by selected scenario ID. Include `status` (PASS, FAIL, BLOCKED), `expected`, `actual`, and `observations`. Each observation has `at`, `session_id`, and `evidence` paths. For a blocker before product observation, record when and where it was identified and link to the diagnostic or preflight evidence. Label source-derived evidence. Preserve prior attempts on retry.
- **Fixtures.** Record `type`, qualified `name`, owning `charter`, `run_marker`, backend `id`, `status` (present, deleted, unresolved), and `ownership_evidence` once verified. For a child, record `parent` with its qualified name and verified backend ID. Track each additional fixture created during setup, exploration, or investigation. Keep unverified intended creations in the pending mutation until reconciled.
- **Pending mutations.** Before each write, including setup, exploration, investigation and cleanup, record `activity_id`, `phase`, `operation`, qualified `target`, intended `payload` without secrets, `run_marker`, `at`, `session_id`, and `precondition_evidence`. Include the expected backend ID or observed absence and, for a child, the parent name and verified ID. Record both names for a rename. Use the qualified scenario ID for conformance and a separate descriptive activity ID for auxiliary work. Add `request_correlation` when available, such as the request ID or method and bounded time window. After independent reconciliation, record the outcome and its evidence in `last_mutation`, then clear the pending entry.
- **Cleanup.** Record status as pending, verified, or blocked. Include remaining fixture identities, reasons, and evidence paths for refused or deferred cleanup, plus independent absence evidence for completed deletions. Use one deletion as evidence for both the fixture ledger and a selected cleanup scenario.

Before executing, verify the selection contains unique IDs defined in the resolved charters and that prerequisites are met. Before reporting, verify that every selected ID has one result, there are no unselected results, and every referenced evidence file exists and supports its claim. Check that timestamps and session IDs are present, cleanup reconciles with the fixture ledger, and each unresolved mutation or leftover is visible. Older records can supply evidence. Reconcile any missing identity or outcome before authorizing writes from them.

## Scoped authorization

Record each explicit grant as an entry with `scope` (the action's covered environment, scenario, fixture or checkpoint as applicable) and `source` (a message or approval reference, or the relevant approval text). A scope can name run-owned resources to be created later, such as the dedicated parent of a selected charter. On resume, recheck the target and the identities against the recorded scope. A legacy boolean does not establish a scoped grant. If the grant or its applicability cannot be verified, mark the affected action BLOCKED.

| Entry | What the scope must identify |
| --- | --- |
| `restart` | The recorded environment that may be restarted. |
| `cleanup` | The selected cleanup scenarios and run-owned fixtures they may delete. |
| `fixture_setup` | The charter and run-owned resources that may be created or prepared as setup. |
| `fixture_removal` | The run-owned resources that may be removed as separate housekeeping, including setup and exploration fixtures. |
| `checkpoints` | The checkpoint and fixtures approved for reuse. Reuse does not authorize additional writes or cleanup. |

## Recover a pending mutation

First verify the recorded environment and any parent ID. Establish ownership with an independent read of the backend ID and evidence of creation during the run or explicit authorization naming that fixture. Check that ID again before any mutation or cleanup.

- **Create.** If the name exists, adopt it only when the recorded pre-write absence, matching payload and unique run marker, and a correlated successful request or authoritative server record tie that attempt to the observed backend ID. A name match alone never proves ownership. A missing marker or missing correlation that prevents attribution keeps the create pending.
- **Rename.** Read both names. If the old name is absent and the new name has the original ID, the expected parent ID and the intended values, recover the committed state. Update the fixture name and keep both names in the action evidence. A new name with a different ID or inconsistent reads stays unresolved.
- **Delete.** Re-read the target by qualified name with the parent identity still intact, when applicable. Recover absence only from a successful independent lookup returning the expected not-found result and a complete list without that fixture. Correlate with the delete attempt before crediting scenario success. A different ID at the name, a missing or changed parent, or an unavailable backend leaves the write unresolved. Never delete a replacement.

Replay only with authoritative evidence that the earlier request reached a terminal non-commit outcome and that the original preconditions still hold. Examples include an explicit validation rejection tied to the attempt or a server record that proves rollback. A timeout, disconnect, or absence alone does not qualify. Keep unresolved entries, mark the affected operations BLOCKED, and leave fixtures for recovery. Independent reads may continue. An unresolved entry blocks further writes in that run, including cleanup. A recovered commit does not replace missing UI or RPC evidence for a scenario.
