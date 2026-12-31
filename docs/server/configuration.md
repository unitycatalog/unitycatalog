# Unity Catalog Server Configuration

This is the  Unity Catalog server implementation that can be run in the cloud or started locally.

## Running the Server

To run against the latest main branch, start by cloning the open source Unity Catalog GitHub repository:

```sh
git clone git@github.com:unitycatalog/unitycatalog.git
```

To run Unity Catalog, you need **Java 17 or later** installed on your machine; Java 17, 21 and 25 are tested. You can
always run the `java --version` command to verify that you have the right version of Java installed such as the
following example output.

```sh
% java --version
openjdk 17.0.12 2024-07-16
OpenJDK Runtime Environment Homebrew (build 17.0.12+0)
OpenJDK 64-Bit Server VM Homebrew (build 17.0.12+0, mixed mode, sharing)
```

Change into the `unitycatalog` directory and run `bin/start-uc-server` to instantiate the server. Here is what you
should see:

```console
################################################################### 
#  _    _       _ _            _____      _        _              #
# | |  | |     (_) |          / ____|    | |      | |             #
# | |  | |_ __  _| |_ _   _  | |     __ _| |_ __ _| | ___   __ _  #
# | |  | | '_ \| | __| | | | | |    / _` | __/ _` | |/ _ \ / _` | #
# | |__| | | | | | |_| |_| | | |___| (_| | || (_| | | (_) | (_| | #
#  \____/|_| |_|_|\__|\__, |  \_____\__,_|\__\__,_|_|\___/ \__, | #
#                      __/ |                                __/ | #
#                     |___/           v<version>           |___/  #
###################################################################
```

!!! note "Server version string"
    `<version>` is the version you are running. Released builds display the release version (for
    example `v0.8.0`), while builds from the `main` branch append `-SNAPSHOT` (for example
    `v0.9.0-SNAPSHOT`).

The server can be started by issuing the below command from the project root directory:

```sh
bin/start-uc-server
```

!!! note "Running Unity Catalog Server on a specific port"
    To run the server on a specific port, use the `-p` or `--port` option followed by the port number:

    ```sh title="Use -p or --port to specify your port"
    bin/start-uc-server -p <port_number>
    bin/start-uc-server -port <port_number>
    ```

    If no port is specified, the server defaults to port **8080**.

## Configuration

The server config file is at the location `etc/conf/server.properties` (relative to the project root).

- `server.env`: The environment in which the server is running. Accepted values are `dev`, `prod`, or `test` (default `dev`).
    - `dev` and `prod` load database properties from `etc/conf/hibernate.properties` (which defaults to the local H2
      file `etc/db/h2db.mv.db`, or connects to PostgreSQL or MySQL as configured in
      [Deployment](deployment.md#configuring-the-database)), falling back to an in-memory H2 database with a warning
      only if `etc/conf/hibernate.properties` is missing.
    - `test` ignores the database URL in `etc/conf/hibernate.properties` and starts an isolated in-memory H2 database
      for the lifetime of the server instance.
- `server.external-local-roots`: A comma-separated list of local directories (plain paths or `file:` URLs) under
    which external Iceberg tables may be created through the Iceberg REST catalog without an external location. The
    server creates these tables' directories and writes their metadata itself
    (see [Local file system storage](#local-file-system-storage)), so it accepts a local location only when the
    location is under an external location or strictly under one of these roots (the root itself is not accepted).
    Unset by default: a local external Iceberg table then needs an external location. No securable governs a root, so
    any principal who can create a table can use it. Each entry must be a local path; an entry such as an `s3://` URL
    fails server startup. As with `storage-root.*`, a relative path containing `/` (for example `./uc-external`) is
    resolved against the server's working directory, and a directory that does not exist yet is accepted.
- `server.token-signing-private-key-file`: The RSA private key the server signs and checks its own tokens with: an
    unencrypted RSA private key with CRT fields in PKCS #8 PEM or DER, or PKCS #1 PEM. The server derives the public
    key from it once, at startup. A file that is set must exist. Use the same key on every server instance. The
    server only reads the file, so it can be a read-only mount of a Kubernetes Secret. Create a key with:

    ```sh
    openssl genrsa -out private_key.pem 2048
    ```

    !!! warning "Deprecated: the generated signing key"
        When the key file is not set, the server signs with a key it keeps in `etc/conf`
        (`private_key.der`, `public_key.der`), generating the private key on first start. For CRT keys it derives
        the public key and creates `public_key.der` only if missing; an existing non-CRT private key requires its
        matching public key. With authorization enabled it logs a warning at each start. This still works, but is
        deprecated; set the key file setting instead. A newly generated private key is readable by its owner only.
        A dangling `private_key.der` symlink fails startup; the message names the path and the missing target. No key is generated in its place.
        Generating the folder key uses a hard link. A failed hard link fails startup with the underlying error; set
        `server.token-signing-private-key-file` to an operator-provided key instead.
        Before rolling back to an earlier version, verify that `public_key.der` contains the public key for
        `private_key.der`; see
        [Upgrading](auth.md#upgrading) in the authentication docs.
        The compatibility public_key.der is published without a hard link. If it cannot be written, startup continues with a warning and the file stays absent, so create it before rolling back to an earlier version.
- `server.iceberg-table.enabled`: Turns on the write endpoints of the [Iceberg REST catalog](../usage/api/iceberg.md),
    such as creating, committing to, renaming and dropping tables. Defaults to `true`. Set it to `false` to reject
    namespace and table changes through the Iceberg REST catalog. Tables that were already created stay readable.
- `server.managed-table.enabled`: Enables managed table operations. Defaults to `true`. Iceberg table
    registration requires this setting and `server.iceberg-table.enabled` to be `true`.

    Storage allocations share a lock on the metastore row across namespaces and server instances,
    including when registration is disabled on an instance. Local filesystem identity checks run
    while this lock is held. A slow check can delay unrelated allocations; an unreadable stored
    path can block local allocations until its access is restored. See the
    [storage allocation guidance](../usage/api/iceberg.md#register-an-existing-table).
- `server.shutdown-timeout`: How long the server waits for in-flight requests when it stops, for example on SIGTERM.
    Defaults to `PT5S`. Stopping takes longer than this: up to 5 seconds more if a storage cleanup attempt is
    running, plus about 2 seconds to stop the HTTP server. With the default, give `docker stop` 15 seconds or more
    (`--time`, or `--stop-timeout` on `docker run`), and keep Kubernetes' `terminationGracePeriodSeconds` above it
    too; raise both when you raise this setting.

!!! note "Local `file:` locations"
    A local `file:` location must name one plain path. The server rejects with `400` a location that has an encoded
    `/` or NUL (`%2F`, `%00`), an encoded dot segment (`%2e`, `%2e%2e`, in either case), or a `..` above the root
    (`file:///../etc`), since the file system would read it as a different path, and a location with a query or
    fragment, which a local path does not have.
    A host is read as the first directory (`file://tmp/x` is `/tmp/x`) and is checked the same way. Other escapes
    are kept as sent. External Iceberg creates and registration must also use only the escapes a path needs
    (`my%20table`, `a%25b`, `caf%C3%A9`); a location with an escape it does not need (`table%41` for `tableA`,
    lowercase hex, raw non-ASCII) is rejected with `400`, and an external location whose URL has such an escape
    cannot hold one.

!!! note "Registration storage and Azure upgrade checks"
    Iceberg registration requires canonical local URLs and cloud paths without queries or fragments.
    Azure paths must contain neither percent escapes nor characters that require them.
    These restrictions apply to registration, including embedded metadata paths. See the
    [registration contract](../usage/api/iceberg.md#register-an-existing-table).

    Creating an Azure external location or changing its URL fails with `INVALID_ARGUMENT` if its
    path is equal to, above, or below another external location's Azure path, including through an
    alias. Examples include switching `abfs` and `abfss`, changing host case, or using a percent-encoded
    spelling of the same path.

    An external location using an `azure_service_principal` credential requires an
    `abfss://<container>@<account>.dfs.core.windows.net/<path>` or
    `abfss://<container>@<account>.z<nn>.dfs.storage.azure.net/<path>` URL with a lowercase host
    and no port, query, or fragment. The path must contain neither percent escapes nor characters
    that require them. Both `/café` and `/caf%C3%A9` are rejected on create and update.

    Before upgrading, check all stored Azure external locations for equal or nested paths. This includes
    same-scheme pairs and pairs that overlap through the `abfs`/`abfss` scheme alias. The server refuses
    to start with `FAILED_PRECONDITION` if it finds such a pair, and names both locations. The startup
    check compares URLs as stored, without lowercasing the host or decoding percent escapes, so a pair
    that differs only in one of those spellings must be found by inspecting the stored URLs. Stop affected
    clients and use the earlier server to retain one covering location with the intended credential
    and grants. Remove the other location. Do not merge grants without checking their scope.
    Changing a storage setting or external location does not move files or rewrite stored resource locations.

### Secrets

Any setting can also come from an environment variable named `UC_`, then the key in upper case, with `_` for each
character that is not a letter or digit. For example, `s3.region.0` is `UC_S3_REGION_0`. Set secrets this way, not in
`server.properties` or `hibernate.properties` (from `hibernate.properties`, only the password can come from the
environment):

| Key | Environment variable |
| --- | --- |
| `server.client-secret` | `UC_SERVER_CLIENT_SECRET` |
| `aws.secretKey` | `UC_AWS_SECRETKEY` |
| `s3.secretKey.<n>`, `s3.sessionToken.<n>` | `UC_S3_SECRETKEY_<n>`, `UC_S3_SESSIONTOKEN_<n>` |
| `adls.clientSecret.<n>` | `UC_ADLS_CLIENTSECRET_<n>` |
| `server.credential-encryption-key` | `UC_SERVER_CREDENTIAL_ENCRYPTION_KEY` |
| `server.credential-encryption-previous-keys` | `UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS` |
| `hibernate.connection.password` (in `hibernate.properties`) | `UC_HIBERNATE_CONNECTION_PASSWORD` |

```sh
export UC_S3_SECRETKEY_0='<secret key>'
bin/start-uc-server
```

A variable takes precedence over the same key in `server.properties`, and `UC_HIBERNATE_CONNECTION_PASSWORD` over
`hibernate.properties`. A variable named exactly as the key comes before the `UC_` one. An empty `UC_` variable is
ignored, and line breaks at the end of its value are dropped, as a Kubernetes Secret made from a file often ends with
one. The prefix keeps variables that runtimes set for their own use, such as `AWS_REGION`, from changing settings. The
server logs the name of each environment variable it uses for a setting, never its value. `server.client-secret` is
read by `bin/uc auth login`, not by the server. The Helm chart passes each S3 and ADLS credential to the server
container from its Kubernetes Secret, in `UC_S3_ACCESSKEY_<n>` and `UC_S3_SECRETKEY_<n>`, or `UC_ADLS_TENANTID_<n>`,
`UC_ADLS_CLIENTID_<n>` and `UC_ADLS_CLIENTSECRET_<n>`. With `server.db.type: postgresql` or `mysql`, it also passes
`UC_HIBERNATE_CONNECTION_PASSWORD` if that database's `passwordSecretName` is set. With any database, if
`server.credentialEncryptionKeySecret.name` is set, it passes `UC_SERVER_CREDENTIAL_ENCRYPTION_KEY` from that Secret's
`server.credentialEncryptionKeySecret.key` (by default `encryptionKey`). `azure_service_principal`,
`gcp_service_account_key`, and `s3_compatible_access_key` credentials need it: without a key the
server cannot create or replace them, or read their secret, so it cannot use them for its own
storage access or vend their keys; an `endpoint-only` client vend of an `s3_compatible_access_key`
credential, which reads no secret, still works. Whenever a key is set, the server refuses to start
with a malformed one. To rotate the key, see
[Rotate the credential encryption key](s3-compatible.md#rotate-the-credential-encryption-key). For
the S3-compatible setup, see [S3-compatible storage](s3-compatible.md). See the chart's
[README](https://github.com/unitycatalog/unitycatalog/blob/main/helm/README.md#storage-credentials-that-need-an-encryption-key) for a
complete example.

!!! warning "Deprecated: secrets in properties files"
    Secrets in `server.properties` and the password in `hibernate.properties` still work, but this is deprecated. The
    server logs a warning at startup for each one set in a file that no environment variable or system property
    supplies (for the database password, only `UC_HIBERNATE_CONNECTION_PASSWORD` counts), and always for
    `server.client-secret`. Move them to environment variables. The server never reads `hibernate.connection.password`
    from `server.properties`; unless `UC_HIBERNATE_CONNECTION_PASSWORD` is set, it logs a warning that the line is
    ignored.

#### Upgrading

- A `UC_` variable that is already set in the server's environment now takes precedence over the same key in
  `server.properties`, and `UC_HIBERNATE_CONNECTION_PASSWORD` over `hibernate.properties`.
- `bin/uc auth login` reads `UC_SERVER_CLIENT_SECRET` before `server.client-secret` in `etc/conf/server.properties`.
- Helm: use the server image from the chart's release, which is the default. An older server image doesn't read these
  variables, so S3 and ADLS lose their secrets, and the server can't log in to a PostgreSQL or MySQL database that
  needs a password (`passwordSecretName` set).
- Helm: the rendered `server.properties` no longer holds `server.client-secret` or the S3 and ADLS credentials
  (`s3.accessKey.<n>`, `s3.secretKey.<n>`, `adls.tenantId.<n>`, `adls.clientId.<n>`, `adls.clientSecret.<n>`). The
  init container has `S3_ACCESS_KEY_<n>`, `S3_SECRET_KEY_<n>`, `ADLS_TENANT_ID_<n>`, `ADLS_CLIENT_ID_<n>`,
  `ADLS_CLIENT_SECRET_<n>` and, with `auth.enabled`, `OAUTH_CLIENT_SECRET` only when `server.config.override` or
  `extraProperties` is set, so a template that uses them still gets them; that is deprecated. The server container's
  `UC_` variables still take precedence over the template's values. A container added through `extraInitContainers`
  or `extraContainers` that needs these secrets must read them from the Kubernetes Secret itself.
- Helm: the rendered `hibernate.properties` no longer holds the password, and the init container no longer has
  `DB_PASSWORD`. A container added through `extraInitContainers` or `extraContainers` that needs the password must
  read it from the Secret named by the database's `passwordSecretName`. In a `server.db.overrideConfig`
  template, remove the line `hibernate.connection.password=${DB_PASSWORD}`.

## Storage location limits

The server rejects a location with `INVALID_ARGUMENT` when its database column or its cloud storage can't hold it:

- Column widths: catalog and schema storage roots, table and volume locations, and model version sources are stored in
  columns of 2,048 characters, registered model and model version locations in 4,096, and external location URLs in
  255. A location given in a request is checked against its column in characters, counted the way the database counts
  them.
- Storage roots: a location the server builds, such as a managed table location, is checked against its column in
  UTF-8 bytes. Managed table and volume locations are built under a catalog or schema storage root, so a catalog storage
  root can be at most 1,942 bytes in UTF-8 and a schema storage root at most 1,943.
- Object names: a location that holds files has to leave room for one under it: a storage root, an external location, a
  volume, and a Delta or Iceberg table. An external Delta table has to leave room for its first commit
  (`_delta_log/00000000000000000000.json`, 37 characters and 2 path segments more), which every Delta table has. A
  managed Delta table uses V2 checkpoints, so it has to leave room for the temporary file of a checkpoint sidecar
  (`_delta_log/_sidecars/.<version>.checkpoint.<part>.<parts>.<uuid>.parquet.<uuid>.tmp`, 162 characters and 3 path
  segments more). An Iceberg table has to leave room for the manifest list each commit writes
  (`metadata/snap-<snapshot id>-<attempt>-<uuid>.avro`, 78 characters and 2 path segments more with a 19 digit
  snapshot id on the first attempt). A table in another format, such as CSV, may be a single file. On Azure an object
  name is at most 1,024 characters and 254 path segments, and on GCS at most 1,024 bytes, whatever the server is
  configured with. On S3 it is at most 1,024 bytes for a location whose storage credential is an `aws_iam_role`, or on a
  bucket the server is configured for without a custom credential generator. S3-compatible storage is not checked. A
  client may write a path as given or decode its percent escapes, so an escape counts as the three characters it is
  written with, and an escaped slash (`%2F`) starts a new path segment.
- Vended credentials: for those same S3 locations, the AWS STS session policy the server sends has to fit 2,048
  characters when it assumes a role. Every location can be vended credentials to write to it, so managed locations,
  external locations, external tables and external volumes are all checked with the read and write policy. On a GCS
  bucket the server is configured for without a custom credential generator,
  the access boundary it builds has to fit its limit.
- When an S3 or GCS location is covered by an external location whose storage credential was force-deleted, the checks
  that depend on the credential are skipped, since a vend then fails on the missing credential: the S3 object key and
  session policy limits, and the GCS access boundary. The column width and the GCS object name limit are still
  checked. A location that no external location covers still gets the applicable cloud checks.
- Changing only the storage credential of an external location checks only the limits that depend on the credential,
  the AWS STS session policy of an S3 location on AWS. The column width and object name limits depend on the URL
  alone, so they aren't checked again.

On an Azure storage account with a hierarchical namespace, a path has at most 63 segments, counting the account and
container. Nothing the server is given says whether an account has one, so it doesn't check that limit. Under a
catalog or schema storage root, a managed table location adds 5 segments and a managed model version location adds 7,
before the names of the files in it.

## Local file system storage

Unity Catalog can store data on the server's local file system, which is convenient for development and single-machine
setups. The server reads and writes local storage only where an administrator configures it:

- a server storage root with a local path, such as `storage-root.tables` or `storage-root.models`;
- an external location with a `file:` URL, and the catalogs, schemas, tables, and volumes under it;
- the roots in `server.external-local-roots`, for external Iceberg tables.

For local locations, the server reads, writes, and deletes some files itself, with its own operating-system identity:
for example, the metadata of tables created through the Iceberg REST catalog, and the directories of managed tables,
volumes, and models. Clients that share the file system read and write data files with their own identity. So the
server acts on behalf of every principal that can write those directories:

- Make local storage directories writable only by principals you trust with the server's file access.
- For table reads, writes, and individual file deletion, the server checks for symbolic links at or below
    the table's location. It does not check directories above that location. Those checks are separate from
    file access; a link created after a check can redirect access.
- Recursive cleanup of an adopted table starts at the original storage boundary saved during registration.
    Below that boundary, cleanup uses secure directory handles where the filesystem supports them. Other
    filesystems check ancestors before each deletion; those checks are separate from file access. A missing
    saved boundary leaves cleanup pending. Keep the boundary and its parents trusted.

For a deployment shared by users who should not have each other's file access, use cloud storage, where the server
vends credentials scoped to each location.

### Storage credential cache

When the server vends temporary cloud storage credentials, it can reuse a recently vended credential
for the same location, privileges, and credential binding instead of calling the cloud provider again
on every request. The cache is disabled by default. The database binding for a location is always
re-read, so changing its role or external ID changes the cache lookup on the next request. For
per-bucket configuration (any cloud), the cache lookup uses the location and privileges.

For AWS storage credentials, UC includes the stored external ID in both the cache key and the
`AssumeRole` request. Updating a UC storage credential to a different IAM role ARN generates a new
external ID, while an update that repeats the stored role ARN keeps the stored one. After a new
external ID, the next request uses the new binding and cannot reuse credentials cached under the
previous external ID. Ensure the AWS role's trust policy allows the newly returned external ID
before requesting new credentials. Temporary credentials already vended under the previous external
ID stay valid until they expire. See [AWS credential setup](aws.md) for
configuring the external ID in the role's trust policy.

The cache is controlled by these keys:

| Property | Default | Description |
| --- | --- | --- |
| `server.storage-credential-cache.enabled` | `false` | Whether to reuse vended credentials. When `false`, every request vends a fresh credential from the cloud provider. |
| `server.storage-credential-cache.max-size` | `1000` | The maximum number of distinct credentials to keep. |
| `server.storage-credential-cache.max-age` | `PT5M` | The longest a vended credential is reused. It is counted from when the credential was vended, and serving the credential from the cache does not extend it. A cached credential is handed out with its remaining lifetime, so clients receive at least the credential's lifetime minus the max age (55 minutes for a 1-hour credential with the default); lower it if clients need more. A credential is never reused within one minute of its expiry, and one that lives one minute or less is not cached. Keep it short so that a cloud-side change, such as a trust-policy update, takes effect for new requests within this time. |

Durations use the ISO-8601 format (for example `PT1M` is one minute, `PT5M` is five minutes).

### Audit records

The server can write an audit record for each storage credential it issues, each permission change,
and each storage cleanup it queues when a managed table, volume, model, or model version is
dropped. Audit records are off by default. Set `server.audit.sink` to turn them on:

| Property | Default | Description |
| --- | --- | --- |
| `server.audit.sink` | (unset) | The class that receives audit records. `io.unitycatalog.server.audit.FileAuditSink` writes them to `etc/logs/audit.log`. When unset, no records are written. |

Each record is one JSON line. Fields that don't apply to a record are left out:

```json
{"time":"2026-10-20T10:02:00.000Z","action":"ISSUE_CREDENTIAL","user":"bob@example.com","request_id":"a1b2c3d4","purpose":"CLIENT","location":"s3://bucket/root/tables/7f3a1c2e-5b6d-4e8f-9a0b-1c2d3e4f5a6b","access":"READ","expires_at":"2026-10-20T11:02:00.000Z"}
```

- `time`: when the record was made, in ISO 8601 UTC.
- `action`: `ISSUE_CREDENTIAL`, `GRANT`, `REVOKE`, `CLEAR_RESOURCE_GRANTS` (a dropped object's
  grants), `CLEAR_PRINCIPAL_GRANTS` (a deleted user's grants), or `QUEUE_CLEANUP` (a dropped
  object's storage is queued for deletion).
- `user`: `system:storage-cleanup` on `CLEANUP` records, whether or not authorization is on. On other
  records, the caller's identity from the token (`sub`): the user's email, or `admin` for the
  bootstrap admin token. It is `system:server` for work the server does outside a request,
  such as the admin grant made at first start, and absent when authorization is off.
- `purpose`: `CLIENT` for a credential returned to the caller, `SERVER` for one the server uses
  itself while handling the request, and `CLEANUP` for the background storage cleanup.
- `resource_id`: on a permission change, the object whose grants changed (absent for
  `CLEAR_PRINCIPAL_GRANTS`). On a `QUEUE_CLEANUP` record and on a `CLEANUP` credential, the ID of the
  dropped object, so match the two on `resource_id`; they can be written in either order. Other
  credential records do not carry it. A `CLEANUP` record can have no matching `QUEUE_CLEANUP`
  record, for example when the drop was queued before audit records were turned on. Cleanup of
  local `file:` storage vends no credential, so it has no `CLEANUP` record.
- `principal_id`: on `GRANT`, `REVOKE` and `CLEAR_PRINCIPAL_GRANTS`, the ID of the user whose grants
  changed.
- `privilege`: on `GRANT` and `REVOKE`, the privilege name, for example `USE CATALOG` or `OWNER`.
  Creation records an `OWNER` grant. Ownership transfer records `OWNER` revokes and the new grant.
- `request_id`: the ID of the request being served, the same as `request_id` in the `server.log` lines of
  that request. It is absent on records not made while serving a request: `CLEANUP` records and
  `system:server` records.
- `location`: the storage location, with scheme, authority and path only. The query string and
  fragment are removed. User info is removed too, except that for ABFS the part before the `@` is
  kept when it looks like a container name (3 to 63 lowercase letters, digits and hyphens) and is
  replaced by `[REDACTED]` otherwise.
- `access` is `READ` or `READ_WRITE`: the access the request asked for. A static credential, such as
  configured S3 keys, is returned as configured and can allow more. `expires_at` is when the
  credential expires. An `s3_compatible_access_key` key pair does not expire: its `expires_at`, an
  hour after the vend, tells clients that renew when to fetch it again. Like any expiry, it also caps
  reuse from the credential cache, which `server.storage-credential-cache.max-age` and the one-minute
  expiry margin usually end sooner. An `endpoint-only` response carries the same time and is built without
  the cache. Records never contain credential values.

A record is written for every credential issued, including ones served from the credential cache.
For local `file:` storage there is no credential to issue. A request for credentials, through the
temporary-credentials endpoints, the Delta API or the Iceberg REST catalog, still writes a record of
the access the server granted, without `expires_at`. The server's own reads and writes of `file:`
storage, and its background cleanup, write no record.

Permission changes are recorded only when authorization is on. A `GRANT` is recorded when it adds a grant.
`REVOKE` and the two `CLEAR_*` actions are recorded once the server has run them without an error, whether or
not they removed a grant. If the database delete fails, the request fails and nothing is recorded.
Audit records are best effort: one can be lost when the sink fails, or when a request is still running as
the server shuts down.

There are two ways to send records:

- `FileAuditSink`, shipped with the server, writes each record to the Log4j `audit` logger. As
  shipped, that logger writes to `etc/logs/audit.log`, but you can point it at any Log4j appender,
  for example one that ships records to a cloud service.
- Your own class that implements `io.unitycatalog.server.audit.AuditSink`, for example one that
  sends records to Kinesis or SQS. It needs a public no-arg constructor and must be on the server
  classpath; the server does not start if it can't be loaded. `record` is called concurrently, so
  it must be thread-safe, and should queue records instead of sending them inline. See the
  `AuditSink` Javadoc for the full contract.

`FileAuditSink` needs the `audit` logger in `etc/conf/server.log4j2.properties`, set to
`additivity = false` and a level that enables `INFO`. Neither the Log4j configuration nor the `audit` logger may
have a filter, and the link to the appender (`logger.audit.appenderRef.*`) may have neither a filter
nor a level above `INFO`, because any of these drops records silently. A file or console appender
must also set `ignoreExceptions = false` and have no filter; other appenders are not checked. The
shipped configuration meets all of this. If a requirement is not met, for example in a custom or
copied log configuration without the `audit` logger, the server does not start.

`audit.log` rolls over with the same settings as `server.log` in the default distribution. The Helm
chart has no `server.log` file and rolls `audit.log` the same way. Ship it continuously to your log or
security service to keep the records longer.

## Logging

The server logs are located at `etc/logs/server.log`. The log level and log rolling policy can be set in log4j2 config
file: `etc/conf/server.log4j2.properties`.

With the default log4j2 config, the log rolls over every hour, and within an hour each time it reaches 10MB. Each
rolled-over file is compressed into `etc/logs/server-<yyyy-MM-dd-HH>-<n>.log.gz`, where `<n>` numbers the archives of
that hour, starting at 1, up to 20. At each rollover, archives last written more than 7 days ago are deleted, and so are
the oldest archives once all archives together exceed 1GB.

With the default log4j2 config, each log line names the host that wrote it. A line written while serving a request
also carries an ID the server generates for that request, as `request_id=<id>`, so all the lines one request writes
can be found together. To add them to a log format of your own, use `${hostName}` and `%X{request_id}`.

At `INFO` level, the server logs the HTTP method and path (for example, `GET /api/2.1/unity-catalog/catalogs`) when
each request on the API port starts, including requests that are rejected or match no endpoint, with that
`request_id`. The query string, headers, and body are not logged; paths can include catalog, schema, table, and volume
names. In the default distribution, these lines share the rotation limits of `server.log`. With the Helm chart they
go to the console with the other server logs and follow `server.logLevel`. Requests to the observability port are not
logged.

These lines are written by the logger `io.unitycatalog.server.request`. In the default distribution, to reduce or
silence them without changing the level of other server logs, set its level in `etc/conf/server.log4j2.properties`
(`warn` drops them; `off` turns the logger off):

```properties
logger.request.name = io.unitycatalog.server.request
logger.request.level = warn
```

## Authentication and Authorization

Please refer to [Authentication and Authorization](./auth.md) section for more information.
