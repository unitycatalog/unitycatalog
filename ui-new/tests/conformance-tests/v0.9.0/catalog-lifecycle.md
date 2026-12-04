# Test the Catalog lifecycle in the local Console

Charter ID `catalog-lifecycle`.

In the real `ui-new` browser, create a catalog, verify that invalid and duplicate names are rejected, revisit the catalog after refresh and restart, and remove the run-owned fixture. See [issue #1952](https://github.com/unitycatalog/unitycatalog/issues/1952) and [the local Compose setup in PR #2368](https://github.com/unitycatalog/unitycatalog/pull/2368). The original pilot used `1c38fe9423efb680e14bd72bb006ccb73a55ac61`. Record the SHA and observations for each new run.

Use the [local no-auth Compose setup](../README.md#local-compose-setup).

## Run inputs and evidence

- Use a unique run ID containing only letters, digits and underscores. For `create`, use `bugbash_<run_id>_catalog` and the comment `catalog-lifecycle <run_id>`. Leave **Storage root** blank. Record the environment, fixture name, comment and evidence location before creation, then record the backend ID as soon as it is independently verified.
- Read Connect requests at the Console origin under `POST /uc.v1.CatalogService/`. Capture browser network evidence or use `"${uc_compose[@]}" logs --no-color --timestamps web` with the shared invocation. Use scenario time windows to distinguish repeated calls.
- At the Java origin (for example `http://127.0.0.1:18080`), use `GET /api/2.1/unity-catalog/catalogs` for the independent list and append the URL-encoded name for detail. Record status and relevant fields. Follow `next_page_token` via `page_token` before concluding that a catalog is absent or unique.
- Count cards in the main Catalogs list. The sidebar also links to catalogs. On resume, match the fixture against the recorded name and ID before any further mutation. Save evidence outside the checkout in a location available to the next session.

## Scenario prerequisites

`open-list`, `create`, `reject-empty-name` and `reject-invalid-name` need a ready environment. Verify the intended input names are absent before create attempts, except the duplicate in `reject-duplicate`. `reject-duplicate`, `revisit`, `restart-persistence`, and `delete` require a verified run-owned Catalog with its recorded ID and comment. If `create` is unselected, recover that fixture from an authorized checkpoint or mark the affected scenarios BLOCKED. `restart-persistence` additionally requires restart authorization and `delete` requires cleanup authorization.

## Deterministic scenarios

### `open-list` · Open Catalogs

Open `/` at the Console origin in the browser. Wait for **Catalogs** to render and for its load to settle. The main pane must show the catalog cards or **No catalogs yet.**, and **Create catalog** must be available. Existing catalogs are valid. Record the loaded UI, a successful `ListCatalogs` RPC, and the independent Java list. This step performs reads only.

### `create` · Create and inspect

Before submitting, verify the fixture name is absent in Java and record the intended create. Click **Create catalog**, fill **Name** and **Comment** using the run inputs, leave **Storage root** blank, and click **Create** in the dialog. Verify a successful `CreateCatalog` RPC and exactly one matching card in the main list. Open it and verify its name and **Overview** comment. Read the catalog directly from Java and record its name, comment and ID. The verified read is the checkpoint for resuming after creation.

| ID | Browser steps and required evidence |
| --- | --- |
| `reject-duplicate` | Submit the fixture name with a different comment. Capture the duplicate rejection and actual RPC result. The typed bridge normally returns `409 already_exists`. Reopen the original and confirm one matching record with the original ID and comment through independent Java reads. |
| `reject-empty-name` | Click **Create** with **Name** blank using the normal form. Verify rejection and absence of an empty-name catalog in Java. Record the rejecting layer. For the current native `required` field, capture browser validity and verify the attempt added no `CreateCatalog` RPC. If a request is sent, capture its actual result. |
| `reject-invalid-name` | Submit separate names containing a space and exactly 256 ASCII characters. Use the run prefix for both and pad the second to the specified length. Capture each rejection and the actual RPC result, normally `400 invalid_argument` at the bridge. Confirm the UI remains usable and neither name exists in Java. |
| `revisit` | Reload the detail URL and verify the original name and comment. Then use the **Catalog** breadcrumb and reopen the card. Verify the same name and comment and compare with Java GET. Record the reload document and read RPCs. Keep the stack running for this scenario. The in-app revisit can use cached data. |
| `restart-persistence` | With restart authorized, record the full Java detail, container start information, image IDs, and volume identities and mounts. Use the shared ordered restart and repeat preflight. Reopen the Console, verify fresh read RPCs and the original name and comment, and check the **Catalog ID** under **Details**. Compare the full Java detail and volume evidence before and after. Report BLOCKED if restart prerequisites are missing. |
| `delete` | With cleanup authorized, verify the fixture ID in Java and open **Delete catalog** on its detail page. Type the exact fixture name in the confirmation and click **Delete permanently**. Verify successful `DeleteCatalog` and list reads, no matching main-list card, Java detail `404 CATALOG_NOT_FOUND`, and absence from the complete Java list. Record any leftover fixture. |

For `restart-persistence`, use the shared [ordered restart](../README.md#ordered-restart) with the same checkout, images, Compose project, files and settings. Preserve all volumes, including the configuration and PostgreSQL volumes.

`delete` runs in the cleanup phase, after any exploration and investigation. Its one deletion supplies both the scenario verdict and the cleanup record.

## Optional exploration

Time-box the selected probe. Explore field clarity, recovery after rejection, rapid navigation around list refresh, or how the UI displays long names and comments. Record the input and steps, actual behavior and reproducibility. Report usability observations separately from deterministic results.
