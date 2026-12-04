# Local Console conformance

Milestone indexes are the `README.md` files in this directory's version subdirectories. If only one milestone exists, it can be used for an unqualified charter name or ID. If a selection still matches several charters or suites, resolve the intended milestone before acting. An explicit charter path can be used directly.

Run selected charters serially in index order in one isolated Compose project. For each independent charter, finish selected non-cleanup checks, bounded exploration when requested, any investigation, and authorized cleanup before starting the next charter. Check IDs for uniqueness and verify each declared dependency occurs earlier. If a prerequisite is missing, block dependent checks and continue independent work where safe. If a later selected charter declares a shared fixture, retain it and defer its authorized cleanup scenario until its last consumer finishes. Report PASS, FAIL and BLOCKED totals by charter and suite, with unselected scenarios, exploratory findings and cleanup accounted for separately.

For individually selected scenarios, use the charter's prerequisite table and verify fixture identities before use. Run only expressly allowed fixture setup. If a prerequisite is missing, record BLOCKED and explain what is needed. Do not run an unselected scenario as implicit setup or cleanup. Independently authorized housekeeping of run-owned fixtures is recorded as cleanup activity and does not add a scenario verdict.

## Charter and scenario IDs

Use concise, descriptive lowercase words separated by hyphens. Each charter has one ID across all milestones. Different charters have different IDs. A scenario ID is unique within its charter. Use the qualified form `<charter-id>/<scenario-id>` in requests, run records and reports, for example `catalog-lifecycle/create` or `schema-lifecycle/rename`. Use a short action or outcome for the scenario ID.

Keep IDs stable when a charter or scenario moves to another milestone, changes order, or receives wording edits. Assign a new ID when introducing a distinct charter or check. Retired IDs stay reserved. Keep the milestone and revision as separate fields.

### Historical ID mapping

Historical evidence and checkpoints retain their original IDs. Use this mapping to compare records and cite the original evidence under its recorded ID. Keep an older run on its recorded revision and plan when resuming.

| Historical ID | Current ID |
| --- | --- |
| `UC-001` | `catalog-lifecycle` |
| `UC-002` | `schema-lifecycle` |
| `UC-001/T01` | `catalog-lifecycle/open-list` |
| `UC-001/T02` | `catalog-lifecycle/create` |
| `UC-001/T03` | `catalog-lifecycle/reject-duplicate` |
| `UC-001/T04` | `catalog-lifecycle/reject-empty-name` |
| `UC-001/T05` | `catalog-lifecycle/reject-invalid-name` |
| `UC-001/T06` | `catalog-lifecycle/revisit` |
| `UC-001/T07` | `catalog-lifecycle/restart-persistence` |
| `UC-001/T08` | `catalog-lifecycle/delete` |
| `UC-002/S01` | `schema-lifecycle/create` |
| `UC-002/S02` | `schema-lifecycle/reject-duplicate` |
| `UC-002/S03` | `schema-lifecycle/rename` |
| `UC-002/S04` | `schema-lifecycle/revisit` |
| `UC-002/S05` | `schema-lifecycle/delete` |

Setup and exploratory activities are separate from conformance scenarios. For historical auxiliary activities, associate the charter prefix using the mapping and retain the activity ID recorded by that run.

## Local Compose setup

Read [ui-new/AGENTS.md](../../AGENTS.md) and the [Containers instructions](../../README.md#containers) in the product checkout. Use Docker Compose v2 with BuildKit and network access to the Buf Schema Registry for builds. Use a local engine, a unique project with its own volumes, and unused loopback ports. The `storage-init` job updates fixed names on its target server.

Record the Docker context and inspected endpoint, project name and directory, absolute Compose files and env files in order, and non-secret settings that affect resolution, including ports, auth, profiles and image overrides. Use the same explicit flags and settings for every Compose call, including config, logs, ps, exec, down and up. Preserve any needed secret inputs in the local environment and record only non-secret evidence. Do not rely on the current Docker context, working directory, implicit Compose files or an ambient `.env`.

Example Bash invocation for a new isolated stack. Replace the example settings with the recorded values, and append a flag for every recorded Compose file or environment file in order.

```bash
uc_compose=(docker --context "$uc_context" compose
  --project-name "$uc_project" --project-directory "$uc_checkout/ui-new"
  --env-file /dev/null --file "$uc_checkout/ui-new/docker-compose.yaml")
export BIND_ADDRESS=127.0.0.1 UI_AUTH_ENABLED=false
export UI_PORT=13000 UC_PORT=18080 POSTGRES_PORT=15432
export RUSTFS_API_PORT=19000 RUSTFS_CONSOLE_PORT=19001
"${uc_compose[@]}" config --quiet
"${uc_compose[@]}" up --detach --build  # new, isolated project only
"${uc_compose[@]}" ps --all
```

Verify the context endpoint, project and service container labels, loopback mappings for the Console and Java, and the intended volumes before using the stack. Record the resolved service image references and the image IDs of the project containers, including completed init services. Record the named volumes and mounts. Confirm `config-init`, `upgrade-schema` and `storage-init` exited `0` and services with health checks are healthy. Check Console `/healthz`, Console `/config` with `authEnabled: false`, Java's effective runtime setting `server.authorization=disable`, and a direct Java catalog list. Save only the relevant auth flags.

Use the real browser against the recorded Console origin. Capture Connect requests with browser network tools or timestamped `web` access logs through the same explicit Compose invocation. Label method/status evidence separately from payload evidence. Use independent REST reads at the recorded Java origin under `/api/2.1/unity-catalog`. Follow `next_page_token` via `page_token` before concluding list membership or absence.

## Ordered restart

Before any disruptive operation or destructive cleanup, verify the recorded environment still matches the live target. Before restart, compare the resolved service references against the baseline and inspect each local image reference in the recorded Docker context. The reference must resolve to the same image ID as the corresponding recorded and current project container. Verify project labels, mounts, named volumes and loopback ports before taking anything down. If the target, resolution, image IDs or ownership drift, or identity cannot be verified, report BLOCKED before acting.

Only restart with explicit authorization. Use the [documented order](../../README.md#containers) with the exact recorded invocation and settings. Preserve every named volume. If down fails, stop and inspect state before proceeding.

```bash
"${uc_compose[@]}" down && "${uc_compose[@]}" up --detach --no-build --pull never
```

Afterward, repeat preflight, including a fresh Java runtime authorization read. Compare the container starts, image IDs, named volumes and mounts with the recorded baseline, then make the charter's independent metadata comparisons.

## Investigation

When evidence warrants investigation, open the relevant entry in the [Console workflow map](console-workflows.md).
