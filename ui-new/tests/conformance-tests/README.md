# Local Console conformance

Milestone indexes are the `README.md` files in this directory's version subdirectories. If only one milestone exists, it can be used for an unqualified charter name or ID. If a selection still matches several charters or suites, resolve the intended milestone before acting. An explicit charter path can be used directly.

A suite runs selected rows serially in index order in one isolated Compose project. Check IDs for uniqueness and verify each declared dependency occurs earlier. Only require the declared fixture or prerequisite from a dependency. If it is missing, block the dependent checks and continue independent work. Do not add unselected prerequisite charters without clarifying scope. Report selected PASS, FAIL and BLOCKED totals by charter and across the suite, with unselected scenarios, exploratory findings, and cleanup accounted for separately.

## Local Compose setup

Read [ui-new/AGENTS.md](../../AGENTS.md) and the [Containers instructions](../../README.md#containers) in the checkout being tested. Use Docker Compose v2 with BuildKit and network access to the Buf Schema Registry for builds. Use the local Compose file, a unique project with its own volumes, and unused loopback ports. The `storage-init` job updates fixed resource names in its target server.

Set `uc_checkout` to the checkout path and `uc_project` to the chosen project name. These ports are examples. On resume use the same recorded files, project, settings and services. Only start an existing stack when needed.

```bash
cd "$uc_checkout/ui-new"
git rev-parse HEAD
test -f docker-compose.yaml
export BIND_ADDRESS=127.0.0.1 UI_AUTH_ENABLED=false
export UI_PORT=13000 UC_PORT=18080 POSTGRES_PORT=15432
export RUSTFS_API_PORT=19000 RUSTFS_CONSOLE_PORT=19001
docker compose -p "$uc_project" up --detach --build  # fresh environment only
docker compose -p "$uc_project" ps --all
```

Confirm `config-init`, `upgrade-schema` and `storage-init` exited `0`, and services with health checks are healthy. Check Console `/healthz`, Console `/config` with `authEnabled: false`, and the Java runtime setting `server.authorization=disable`. Verify a direct Java catalog list succeeds. Collect the relevant auth flags without dumping configuration or storage credentials.

Use the real browser against the Console origin. Capture Connect RPCs with browser network tools or timestamped `web` access logs for the recorded Compose project. Use the Java origin for independent REST reads under `/api/2.1/unity-catalog`. Follow `next_page_token` via `page_token` before concluding list membership or absence. Read both origins after a restart.

## Ordered restart

Only restart the recorded isolated stack with explicit authorization. Keep the same project, Compose files, settings, images and named volumes. Use the [documented restart order](../../README.md#containers).

```bash
docker compose -p "$uc_project" down
docker compose -p "$uc_project" up --detach --no-build --pull never
```

Record container start information, image IDs and volume identities and mounts before and after. Repeat preflight and any charter-specific independent metadata comparisons.

## Investigation

When evidence warrants investigation, open the relevant entry in the [Console workflow map](console-workflows.md).
