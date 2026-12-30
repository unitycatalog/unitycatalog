# Breaking changes and upgrade notes

When upgrading across several releases, read every section after your current version through your target version.
For database preparation and rollback, see [Upgrading the database schema](upgrades.md). For other changes and full
release details, see the [GitHub release notes](https://github.com/unitycatalog/unitycatalog/releases).

## 0.9.0

### Breaking changes

**Repeated JSON keys are rejected.**

- The Unity Catalog, auth and SCIM APIs, and the `delta/preview/commits` route, now return HTTP 400
  `INVALID_ARGUMENT` when a request body repeats a JSON key inside one object. Before, the server kept the last value.
  Fix clients that send the same key twice in one object. The same key in different objects is still accepted.
- The Iceberg REST and `/delta/v1` APIs are unchanged and do not reject repeated keys.

**Locations that overlap managed storage in a different spelling are refused.**

- On S3, GCS and Azure, two locations can be written differently and still name the same storage, for example
  `s3://bucket/data/%61` and `s3://bucket/data/a`. An existing external table or volume that overlaps managed storage in
  this way no longer gets credentials. Managed storage includes the managed Iceberg tables that were registered at their
  existing location. The files and the stored location of the external table or volume are not changed. Move its data to
  a location outside managed storage and create the table or volume again there.
- For such a table or volume, these requests return `PERMISSION_DENIED`: temporary table, volume and path credentials,
  the table credentials of the `/delta/v1` API, and `loadTable` and `loadCredentials` of the Iceberg REST API.
  `loadTable` returns the metadata and the credentials together, so an Iceberg client can't open the table at all.
  OpenSharing recipients get no credentials for it either.
- Creating such an external table or volume now returns `INVALID_ARGUMENT`. So does creating a catalog, schema, managed
  table or registered model whose managed storage would overlap an existing table, volume or model stored in a different
  spelling.
- Before you upgrade, check stored locations that contain `%`, `?` or `#`, have a trailing slash, a repeated slash or a
  dot segment, or name an Azure host with capital letters.

**Delta commits with an empty schema are rejected.**

- `POST /delta/preview/commits` now returns HTTP 400 `INVALID_ARGUMENT` for a new commit whose
  `metadata.schema` has no columns. Before, such a commit with a description or properties deleted
  the table's columns. Omit `metadata.schema` to leave columns unchanged. For requests with a
  description or properties, taken versions still settle before this check: retained commits match
  by file name (200 replay or 409 conflict), and pruned versions compare file contents (200, 409,
  or 500 `COMMIT_STATE_UNKNOWN` if a file cannot be read).

## 0.8.0

### Breaking changes

**Upgrade the database schema before starting the new server.**

- Stop all servers, back up the database, and run `bin/start-uc-server --check-schema` followed by
  `bin/start-uc-server --upgrade-schema`. Helm runs the upgrade in an init container.
- A database from before 0.7.0 must first be started on 0.7.0. Do not run 0.7.0 and 0.8.0 servers together;
  restore the backup to go back. See [schema upgrades](upgrades.md).

**User emails are lower case and unique.**

- Schema step V33 lower-cases `uc_users.email` and adds a unique key. The upgrade refuses, and changes nothing, while
  two or more users share an email address ignoring case. This includes exact duplicates and groups of three or more.
  Stop all servers, run `bin/start-uc-server --fix-duplicates` to rename all but one user of each group, then run
  the upgrade again. See [schema upgrades](upgrades.md#steps-that-add-a-unique-key). If that command renamed a
  user, rotate the token signing key before you start the servers, because tokens name the user by email.
- Responses show the stored lower-case address. Only `uc_users.email` is lower-cased: existing `owner`,
  `created_by` and `updated_by` values keep the case they were stored with.
- With OPA authorization, the caller's email in the decision input (`input.principal.email`) is the stored,
  lower-case address. Policy data that names a user by a mixed-case email (`Bob@x.com`) no longer matches it:
  lower-case those emails before you upgrade, or compare them with `lower(...)` in the policy.

**Some older databases need repair before upgrading.**

- H2 databases with nullable `name` columns, older quickstart databases, and databases first created by 0.1.0 may need
  repair. See [repairing older H2 databases](upgrades.md#the-name-columns-and-the-index-of-an-older-h2-database).
- On H2, PostgreSQL, and MySQL, check whether the function type constraints still allow only values 0 through 20.
  Repair those constraints before upgrading. See [repairing an older database](upgrades.md#repairing-a-database-from-before-070).

**Permission checks are stricter by default.**

- Review grants and clients, including Iceberg credential access, table metadata reads, and volume and model renames.
- As a temporary migration measure, set `server.authorization.strict-privilege-checks=false`.
  See [permission-check migration](auth.md#permission-check-migration).

**Column-mapping updates are validated more strictly.**

- `set-columns` on column-mapped tables must include the mapping identity of retained columns. Missing, malformed, or
  duplicate identities now return HTTP 400.

**Authentication clients may need configuration changes.**

- Set `server.allowed-jwks-uris` for identity providers whose keys use another origin. Cookie login and
  cookie-authenticated writes when authorization is enabled require `X-Requested-With: XMLHttpRequest`.
- The server no longer writes `etc/conf/token.txt`; use `bin/uc-admin-token`. See
  [authentication upgrades](auth.md#upgrading) for key and rollback guidance.

**Credential creation requires a purpose.**

- Set `purpose` to `STORAGE` when creating storage credentials. The generated Python client also requires it.

### Behavior changes

**GCS tokens no longer allow listing sibling paths.**

- Listing is allowed only under the granted `path/` prefix. Update clients that list a broader prefix.

**Secrets in properties files produce deprecation warnings.**

- Move them to the corresponding `UC_` environment variables. See [secrets](configuration.md#secrets).

**Credential and external location updates can transfer ownership.**

- An update that includes `owner` now transfers ownership. Review clients that previously sent this field.
  See [ownership transfer](auth.md#ownership-transfer).

**The AI sandbox memory limit counts only additional memory.**

- `EXECUTOR_MAX_MEMORY_LIMIT` limits virtual memory beyond what the child process inherits. Review existing limits
  if total process memory matters.

## 0.7.0

### Breaking changes

**Client and connector libraries no longer include a logging binding.**

- Applications using `unitycatalog-client`, `unitycatalog-hadoop`, or `unitycatalog-spark_*` that relied on the
  bundled Log4j binding must add their own. The server and CLI are unchanged.

**Token exchange rejects the bootstrap `admin` subject.**

- Exchange external tokens for a real enabled user instead. The bootstrap admin token is unchanged.

**Local paths used by external Iceberg tables must be explicitly allowed.**

- Create them under an external location or under a configured `server.external-local-roots` directory, and use
  canonical local paths. Some malformed local URLs are now rejected on all APIs. See
  [server configuration](configuration.md#configuration).

### Behavior changes

**Native Iceberg tables are enabled by default.**

- To retain the previous behavior, set `server.iceberg-table.enabled=false`.

**Files of dropped managed tables, volumes, and models are deleted.**

- Cleanup starts after `server.storage-cleanup.initial-delay`, which defaults to seven days. The delay is not a
  recovery window; check that nothing outside Unity Catalog still reads those paths.
- To effectively disable cleanup, set a very long delay such as `P36500D`.

## 0.6.0

### Breaking changes

**Access tokens issued by token exchange now expire.**

- Clients must refresh or re-exchange tokens using `expires_in`. The default lifetime is 24 hours.
- Set `server.access-token-timeout` or Helm's `auth.accessTokenTimeout` to extend it during migration. Bootstrap
  admin service tokens are unchanged.

**SCIM user listing and lookup require metastore ownership.**

- Regular users receive HTTP 403 from these endpoints. Use `/api/1.0/unity-control/scim2/Me` for the current user's
  profile; user administration requires a metastore owner.

## 0.5.0

### Breaking changes

**The Spark connector uses separate artifacts for each Spark version.**

- Switch to the artifact for Spark 4.0 or 4.1 and use Delta 4.3.0 with this release. See the
  [Spark integration guide](../integrations/unity-catalog-spark.md) for current version compatibility.

**Iceberg REST requests require metastore ownership.**

- When authorization is enabled, clients that previously accessed Iceberg REST without this grant must use a
  metastore owner for this release.

### Behavior changes

**The credential-scoped file system is enabled by default for Spark.**

- To opt out, set `spark.sql.catalog.<catalog-name>.credScopedFs.enabled=false`.

## 0.4.1

### Breaking changes

**Identity tokens require issuer and audience validation.**

- With authorization enabled, configure both `server.allowed-issuers` and `server.audiences` before upgrading.
  See [issuer and audience validation](auth.md#issuer-and-audience-validation).

## 0.4.0

### Breaking changes

**Some Spark table operations now fail rather than run on a best-effort basis.**

- Delta table replacement, create-or-replace, and dynamic partition overwrite now fail; Delta create-table-as-select
  is atomic. For non-Delta tables, these operations and create-table-as-select fail.
- Review affected jobs before upgrading. Later releases may support additional operations.

**External table and volume creation checks storage locations and permissions.**

- With authorization enabled, locations cannot overlap existing tables, volumes, or models. Where a registered
  external location covers the path, the caller needs ownership or the appropriate create privilege on it.

### Behavior changes

**Spark credential renewal is enabled by default.**

- To opt out, set `spark.sql.catalog.<catalog-name>.renewCredential.enabled=false`.

## 0.3.1

### Breaking changes

**Server configuration is validated at startup.**

- Invalid property values can now prevent startup even if the setting is not used. Correct the reported values
  before restarting.

## 0.3.0

### Breaking changes

**The Spark connector moves to Spark 4.0, Delta 4.0, and Scala 2.13.**

- Applications using the older Scala 2.12 connector must update their Spark, Delta, and Scala dependencies.

**The current-user endpoint has changed.**

- Replace calls to `/api/1.0/unity-control/scim2/Users/self` with `/api/1.0/unity-control/scim2/Me`.

## 0.2.1

### Breaking changes

**Iceberg REST clients must bind their catalog to a Unity Catalog catalog.**

- Set the Iceberg catalog's `warehouse` to the Unity Catalog catalog name, then address tables as
  `<spark-catalog>.<namespace>.<table>` without repeating the Unity Catalog catalog name.

**Creating a model version requires `source`.**

- Include `source` in model version creation requests.

## 0.2.0

### Breaking changes

**The server requires Java 17.**

- Upgrade the server's Java runtime before upgrading Unity Catalog.

**Object names accept a narrower set of characters.**

- New names may contain only ASCII letters, digits, underscores, hyphens, and `@`. Update clients that create
  objects with other characters.

## 0.1.0

This was the first Unity Catalog release; there are no earlier versions to upgrade from.
