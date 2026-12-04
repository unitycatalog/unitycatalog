# Test the Schema lifecycle in the local Console

Charter ID `UC-002`.

Use the [local no-auth Compose setup](../README.md#local-compose-setup). Run independently or in the milestone suite. This charter covers schemas with a run-owned parent and no child objects.

## Fixture setup and evidence

- Pick unique names `bugbash_<run_id>_schema_parent`, `bugbash_<run_id>_schema`, and `bugbash_<run_id>_schema_renamed`, with a run-specific comment. Before creating the parent, verify its name is absent independently. Create it using the [Catalog creation flow](catalog-lifecycle.md#t02--create-and-inspect) with the parent name and a blank **Storage root**. Record its Java ID and creation evidence. If parent setup fails, block dependent checks. This setup does not run the Catalog charter or count its results.
- Capture Console `POST /uc.v1.SchemaService/<Method>` calls. At the Java origin, read `GET /api/2.1/unity-catalog/schemas?catalog_name=<parent>` and `GET /api/2.1/unity-catalog/schemas/<parent>.<schema>` with the full name URL-encoded as one path segment. Follow all list pages. Use Java `schema_id` and the UI **Details** → **Schema ID**. Check entries in the main **Schemas** section of the parent **Overview**. A row's accessible name also contains its comment when present.
- Before any retry on resume, independently verify the parent ID and reconcile the recorded original and renamed names. Block writes if a name resolves to a different ID.

## Deterministic scenarios

| ID | Browser action and required evidence |
| --- | --- |
| S01 | Open the fixture parent, confirm the intended schema name is absent in Java, and choose **Create schema**. Enter **Name** and **Comment**, then **Create**. Verify successful `CreateSchema`, exactly one matching row under **Schemas**, the comment in schema **Overview**, and the matching parent, full name, comment and ID in Java. |
| S02 | Create the same schema name with a different comment. Verify UI rejection and Connect `already_exists` (normally HTTP 409). Java's native `SCHEMA_ALREADY_EXISTS` maps to HTTP 400 at its own endpoint. Do not send a second write to Java. Verify one match with the original ID and comment using independent list and detail reads. |
| S03 | Confirm the new name is absent. On the original detail page choose **Edit**, change the name and comment, and choose **Save**. Verify successful `UpdateSchema`, navigation to the renamed detail, and a parent list with the new name only. Verify the new comment and original ID in UI and Java, and Java detail for the old name returns `404 SCHEMA_NOT_FOUND`. |
| S04 | Reload the renamed detail URL and confirm the ID and comment after the read settles. Separately navigate to the parent through the breadcrumb and reopen the renamed row. Compare both observations with an independent Java GET and record the read RPCs that occurred. The in-app revisit may use cached data. Keep the stack running. |
| S05 | During authorized cleanup, independently verify the schema and parent IDs. Open **Delete schema**, type the current exact schema name, and choose **Delete permanently**. Verify successful `DeleteSchema` with `force: false`, no matching row, Java detail `404 SCHEMA_NOT_FOUND`, and absence from the complete Java list. Then use the Catalog delete UI for the verified parent and independently confirm absence. If child deletion or identity verification fails, leave the parent and record both relevant leftovers. |

If rename could not be completed, do not mark the planned renamed-resource checks as passed. When authorized, clean up the original fixture only after reconciling both names and verifying its ID. Record cleanup evidence separately from any blocked scenario. If exploration is selected, use independent run-owned fixtures for writes so the deterministic schema remains available for its final checks.
