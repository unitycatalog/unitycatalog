# UC Iceberg REST API

Unity Catalog serves an Apache Iceberg REST catalog at `/api/2.1/unity-catalog/iceberg`. Iceberg clients such as
Apache Spark, Trino and PyIceberg can connect to it and work with Unity Catalog tables through the standard Iceberg
REST protocol.

In this API a Unity Catalog catalog is the Iceberg `warehouse`, and a Unity Catalog schema is an Iceberg `namespace`.

## Connecting a client

Point the client at `/api/2.1/unity-catalog/iceberg` and set `warehouse` to the name of a Unity Catalog catalog. Do
not put `catalogs/<catalog>` in the URI yourself.

On startup the client calls `GET /v1/config?warehouse=<catalog>`. The server answers with a `prefix` override of
`catalogs/<catalog>`, and the client adds it to every later request, so a call to list namespaces goes to
`/v1/catalogs/<catalog>/namespaces`. If the URI already ended in `catalogs/<catalog>`, the prefix would be added twice
and the requests would fail.

## Read and write access

The read endpoints are always available. You can use them to read native Iceberg tables and
[UniForm](../tables/uniform.md) tables.

The write endpoints (creating, updating, renaming and dropping namespaces and tables, and registering and unregistering tables)
are on by default. To turn them off, set this in `etc/conf/server.properties` and restart the server:

```properties
server.iceberg-table.enabled=false
```

When writes are off, an authorized write request returns HTTP 400 with the message `Iceberg table writes are currently disabled.
To enable them, set 'server.iceberg-table.enabled=true' in server.properties`. Tables that were already created stay
readable. `GET /v1/config` only lists the endpoints the server supports, so the list it returns changes with this
setting.

## Old metadata files

Each commit that changes the table writes a new metadata file and keeps the last `write.metadata.previous-versions-max`
earlier ones in the table's metadata log. A commit that changes nothing writes no file. When the table property
`write.metadata.delete-after-commit.enabled` is `true` (it defaults to `false`), the server deletes the metadata files
that a commit drops from the log, since an Iceberg client leaves this to a REST catalog. This applies to managed and
external tables alike, and the setting in effect is the one the commit stores, so a commit that turns the property on
already deletes the files it drops. The deletion is best effort and never fails the commit. Only files named like
Iceberg metadata files under the table location are deleted, and a file the new log still names, in any spelling, is
kept. Any other entry a commit drops from the log is kept and logged by the server, so you can remove it yourself. On
an object store this includes an entry spelled with a segment such as `metadata/./`, since its key differs from that of
its normalized form. A local table deletes such an entry by its normalized path.

If the server can't confirm that a commit was stored, it deletes nothing, so if that commit did succeed, the files it
dropped from the log stay in storage. The cleanup runs before the server prepares its response, so an error while
preparing or sending the response can come after the files were deleted.

## Endpoints

All paths below are relative to `/api/2.1/unity-catalog/iceberg`. The Operation column is the operation name in the
[Iceberg REST catalog spec](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml).

### Config

| Method | Path         | Operation   | Description                                                                                      |
|--------|--------------|-------------|--------------------------------------------------------------------------------------------------|
| GET    | `/v1/config` | `getConfig` | Returns the `prefix` override and the supported endpoints. Needs `warehouse` (the catalog name). |

### Namespaces

| Method | Path                                                       | Operation               | Description                         | Write |
|--------|------------------------------------------------------------|-------------------------|-------------------------------------|-------|
| GET    | `/v1/catalogs/{catalog}/namespaces`                        | `listNamespaces`        | List namespaces                     |       |
| POST   | `/v1/catalogs/{catalog}/namespaces`                        | `createNamespace`       | Create a namespace                  | Yes   |
| HEAD   | `/v1/catalogs/{catalog}/namespaces/{namespace}`            | `namespaceExists`       | Check if a namespace exists         |       |
| GET    | `/v1/catalogs/{catalog}/namespaces/{namespace}`            | `loadNamespaceMetadata` | Load a namespace and its properties |       |
| DELETE | `/v1/catalogs/{catalog}/namespaces/{namespace}`            | `dropNamespace`         | Drop an empty namespace             | Yes   |
| POST   | `/v1/catalogs/{catalog}/namespaces/{namespace}/properties` | `updateProperties`      | Set or remove namespace properties  | Yes   |

### Tables

| Method | Path                                                                       | Operation         | Description                                                                                                                     | Write |
|--------|----------------------------------------------------------------------------|-------------------|---------------------------------------------------------------------------------------------------------------------------------|-------|
| GET    | `/v1/catalogs/{catalog}/namespaces/{namespace}/tables`                     | `listTables`      | List tables                                                                                                                     |       |
| POST   | `/v1/catalogs/{catalog}/namespaces/{namespace}/tables`                     | `createTable`     | Create a table. Set `stage-create` to `true` to stage the create; the table is not registered until a commit with `assert-create` arrives. | Yes   |
| POST   | `/v1/catalogs/{catalog}/namespaces/{namespace}/register`                   | `registerTable`   | Register an existing metadata file as a managed Iceberg table, without moving or rewriting files. | Yes   |
| HEAD   | `/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}`             | `tableExists`     | Check if a table exists                                                                                                         |       |
| GET    | `/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}`             | `loadTable`       | Load table metadata                                                                                                             |       |
| POST   | `/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}`             | `updateTable`     | Commit changes to a table                                                                                                       | Yes   |
| DELETE | `/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}`             | `dropTable`       | Drop a table                                                                                                                    | Yes   |
| POST   | `/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/unregister`  | `unregisterTable` | Remove a managed Iceberg table from the catalog and preserve all its files                                                       | Yes   |
| GET    | `/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/credentials` | `loadCredentials` | Get temporary storage credentials                                                                                               |       |
| POST   | `/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/metrics`     | `reportMetrics`   | Report scan or commit metrics                                                                                                   |       |
| POST   | `/v1/catalogs/{catalog}/tables/rename`                                     | `renameTable`     | Rename a table                                                                                                                  | Yes   |

### Views

| Method | Path                                                         | Operation  | Description                    |
|--------|--------------------------------------------------------------|------------|--------------------------------|
| GET    | `/v1/catalogs/{catalog}/namespaces/{namespace}/views/{view}` | `loadView` | Always returns 404 (see below) |

## Register an existing table

Send the table name and the path of its current Iceberg metadata file:

```json
{
  "name": "orders",
  "metadata-location": "s3://warehouse/existing/orders/metadata/v1.metadata.json"
}
```

Use `POST /v1/catalogs/{catalog}/namespaces/{namespace}/register`. Local absolute paths and
`file://` URLs are also accepted when they are inside configured storage.

The metadata file must contain a valid `table-uuid` in standard UUID form, including for format-v1 tables. A file without it
returns HTTP 400 before the table is registered. Registration does not add a UUID or rewrite the file.

The metadata file must be inside the table directory declared by the metadata. That directory must
be below an external location, the destination catalog or schema's assigned `storage_location`, or
the server's default managed table directory under `storage-root.tables/__unitystorage`. Paths under
a configured `storage_root` but outside its assigned `storage_location` use the covering external
location and require its privileges. A different catalog or schema's assigned managed directory
cannot be used through a covering external location.
The `tables`, `volumes`, `models`, `catalogs`, and `schemas` directories directly under a managed
storage boundary are reserved for UC allocation. Registration cannot adopt them or their children,
including directories of resources whose cleanup has completed.
These local directories are reserved by filesystem identity, including case aliases, even when no
table, volume, model, or cleanup task remains at the path.
Legacy Azure percent escapes are compared by their decoded storage identity when checking occupied
resources and cleanup reservations. A conflicting spelling must be reconciled before registration.
Registration also rejects a table directory that contains the default managed table or model
allocation directory, even when a covering external location grants access to it.

All retained manifest lists and manifests must be inside the table directory, as must the live data
and delete files they reference. Previous metadata files and statistics files must also be strict
descendants of the table directory. Configured data directories may equal the table directory or be
below it. Configured metadata directories must be below it. Registration reads
the retained snapshots' manifests to check these paths and rejects layouts that need access outside
the table directory.
Bucket-root and container-root external locations are supported; the metadata read uses a child
directory within that boundary.
Cloud locations, including the request's `metadata-location`, must preserve their object-key spelling:
dot segments, repeated path separators, queries, and fragments are rejected. Directory properties may
have a trailing slash.

The caller needs `USE_CATALOG` on the destination catalog and `USE_SCHEMA` plus `CREATE_TABLE` on the
destination schema. Ownership satisfies the corresponding catalog or schema tier. For an external
location, the caller must also own the location or hold all three privileges: `CREATE_MANAGED_STORAGE`,
`READ_FILES`, and `WRITE_FILES`. UC checks these privileges before reading the metadata file.

UC resolves the storage boundary before it can check external-location privileges. A caller with
the destination namespace privileges can receive an occupancy or boundary error for the requested
path before that external-location check. These resolution errors do not name other locations.

Registration rejects directory overlaps with tables, volumes, models, uncommitted staging tables,
pending storage cleanup, and retired registered directories. It also rejects shared storage roots
and directories that contain them. The discovered table root is checked before manifest traversal
and is checked again in the write transaction.
Table, volume, model, catalog, and schema storage allocation checks active registered tables and their
pending or completed cleanup reservations under a shared database lock, including when authorization
is disabled. This is a server-wide allocation lock on the metastore row: storage allocations serialize
across namespaces and server instances that share the database, even when registration is disabled. This
keeps a later registration from racing an allocation; it can reduce allocation throughput.
On local storage, a slow filesystem identity check holds this lock and can delay allocations on
other server instances. An unreadable stored local path can block unrelated local allocations until
the operator restores access; UC cannot exclude filesystem aliases by their URL prefix alone.
Overlap checks treat `abfs` and `abfss` URLs for the same account, container, and path as one location,
including URLs stored before registration was supported.
This also applies to external-location create/update, path authorization, credential lookup, and
external table and volume overlap checks.
Registration accepts these Azure scheme aliases in embedded file paths and directory properties too.
S3 and GCS paths retain literal percent sequences in table roots, metadata directories, file names,
and partition keys. Credential policies use the same literal object keys as Iceberg: `sales%20data`
names a key containing `%20`, not a space. Existing S3/GCS namespace roots with percent sequences
continue to support child allocation and do not need a migration.
Cloud storage allocation and path-credential requests reject queries and fragments, including when
registration or authorization is disabled. New Azure storage paths reject percent escapes because
Azure credential and cleanup paths decode them. Raw non-ASCII characters, such as `café`, are also
rejected. These rules apply when external-location URLs,
namespace roots, external table and volume locations, managed model and staging locations, and the
deprecated `storage-root.*` properties are written. Azure registration rejects percent escapes in
all embedded paths and rejects raw non-ASCII characters there too. Lookups and path credentials
retain stored Azure spellings such as `%20` or
`%2D`. Credential requests reject escapes that change path segments or resolve to a different
storage resource, and also check the decoded identity for cleanup reservations. Stored roots with a
query or fragment still resolve for resource lookups; those suffixes remain invalid in path-credential
requests.

Before upgrading, check existing cloud storage roots for query/fragment suffixes and Azure roots for
percent escapes or raw non-ASCII characters, such as `abfss://c@a.dfs.core.windows.net/café`.
If either deprecated `storage-root.tables` or `storage-root.models` has one of these
values, the server refuses to start with `INVALID_ARGUMENT`; change the setting to a supported root
before upgrading, including any environment override. See [server configuration](../../server/configuration.md#configuration).
For roots stored on catalog/schema or external-location rows, the Azure spelling restrictions apply
to new allocation and registration. Stored roots keep their spelling for resource lookup and path
credentials, subject to the request restrictions above. Before upgrading, reconcile external locations
that overlap through the `abfs`/`abfss` scheme alias; startup refuses ambiguous pairs and names both locations. Keep one covering location
with the intended credential and grants, using the earlier server while affected clients are stopped.
Changing a deprecated default root does not
move files or rewrite stored resource locations. Do not decode a percent escape or remove a suffix
to guess a replacement, because that can name different cloud objects. If affected data
must move, use its engine's supported copy/export workflow to a namespace with a supported storage
root, and verify reads before retiring the old namespace. UC cannot change a catalog or schema's
managed location in place. Updating a covering external location does not move files or rewrite the
stored namespace locations or table metadata. Keep S3/GCS percent sequences unchanged.
Local allocation URLs must use their canonical spelling. Registration and later allocation also
check filesystem aliases, including case aliases on case-insensitive filesystems and existing
ancestors of new directories. Registration rejects an overlap with a legacy local URL whose spelling
differs from the filesystem path. Recreate affected storage entries with canonical URLs where needed;
occupied directories still cannot be adopted. Missing paths below the same resolved ancestor are
reserved without distinguishing case, including after cleanup removes a registered directory.

The current schema must use types supported by UC's Iceberg schema conversion. For example, a
`TIME` column returns HTTP 400 before insertion. Registration does not rewrite unsupported types.

Registration keeps the metadata file, table UUID, snapshots, schema, and properties. UC assigns a
separate catalog table ID. The table becomes `MANAGED`: dropping it schedules deletion of its original
directory after the normal storage cleanup delay. Stop other catalogs and writers from using this
directory before registering it. Registration does not copy files or coordinate with another catalog.
Registration retains the destination IDs and storage boundary while it validates the table. A
namespace rename or location change before insertion requires a new attempt. For cloud storage,
UC uses the checked credential snapshot for metadata reads and response credentials. A changed
cloud credential binding requires a new attempt. Local storage uses the server's filesystem identity
and captures no credential binding. The same FileIO serves metadata and manifest reads. Cancellation is
checked between storage operations and before persistence; it does not abort an in-flight cloud call.
When authorization is enabled, the table, owner grant, and schema hierarchy link are saved in one
database transaction.
For local cleanup, UC saves the original storage boundary. It uses secure directory handles below
that boundary where the filesystem supports them; other filesystems check ancestors before each
deletion. Keep the boundary and its parents trusted. A detected link change or a missing saved boundary
leaves cleanup pending. Without secure directory streams, path checks are not atomic with filesystem
access, as for local reads and writes. UC does not infer a missing original boundary from the current filesystem.
After cleanup completes, UC permanently reserves the registered directory. Do not reuse it for
another table, volume, model, or managed namespace: a storage delete from an expired cleanup attempt
may still be in flight. Completed reservations are not retried by the cleanup worker.
They do not keep the covering external location in use after cleanup completes. A new catalog or
schema can use a parent raw storage root if its generated storage directory is disjoint. This also
applies when cleanup below the raw root is still pending; the root itself grants no path access. Path
credentials remain blocked for the retired directory and its ancestors and descendants, because
credentials for an ancestor could allow writes into the retired directory.
Path credentials also reject ancestors and descendants of pending cleanup for every resource type,
including volumes. These checks apply with authorization enabled or disabled.

External Iceberg creates check directory overlaps under the allocation lock before storage writes
or staged credential vending. External staged writes have no durable reservation. Stop these writers,
and any writers outside UC, before registration. Dropping a committed external table preserves its
files and permits later registration after other writers stop.

Malformed metadata or manifests return HTTP 400. Wrapped transport I/O failures return HTTP 503 so
clients can retry. A captured namespace, storage boundary, or credential that changes during
registration also returns HTTP 503; retry the request to authorize and read the current binding.
The default partition spec and sort order must resolve to entries in the metadata;
an unknown ID returns HTTP 400 before insertion. Legacy format-v1 metadata with embedded manifest paths
remains supported.
Registration obtains the response credentials before it saves the table. A credential-vending error
therefore leaves no registered row. An authorization refresh or response can still fail after the save;
check whether the table
exists before retrying; an occupied name returns HTTP 409. Unregister preserves the adopted files.
An unreadable local filesystem identity fails closed with HTTP 500; the server log identifies the path.

A taken table name returns HTTP 409. `overwrite=true` returns HTTP 400; use normal Iceberg commits to
update a registered table. Both `server.iceberg-table.enabled` and `server.managed-table.enabled` must
be enabled.
The config response advertises registration only when both flags are enabled.

## Unregistering a managed Iceberg table

`POST /v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/unregister` removes a managed
Iceberg table from the catalog without deleting data or metadata files or scheduling storage cleanup.
This includes tables adopted by `registerTable`; unregister preserves their original files without
creating a retired-directory reservation.
It returns HTTP 200 with `metadata-location` and `metadata` for the table's final committed state.
Commits after unregister fail because the table no longer exists in this catalog.

This operation requires the same privileges as dropping a table and is disabled when
`server.iceberg-table.enabled=false`. It applies only to native Iceberg tables with table type `MANAGED`;
external tables and Delta tables, including UniForm tables, return HTTP 400. A missing table returns HTTP 404.
If the server cannot read the final metadata, it leaves the table registered and returns HTTP 500.
The server reads metadata before the delete transaction, then checks the table UUID and metadata pointer
under the commit lock. If either changed during the read, or the lock cannot be acquired, it leaves the table
registered and returns HTTP 503. Retry the unregister request to read the current metadata.

After unregister, the caller is responsible for the retained files and access to them. Unity Catalog does not
schedule storage cleanup for these files. Deleting the catalog or schema with `force` also leaves them in place.
Storage lifecycle or expiration policies can still delete the files, so exclude the table's folder if the data
is still needed.

After the table registration is removed, temporary path access can use an external location that covers the
folder. Reads require `READ_FILES`; read/write access requires both `READ_FILES` and `WRITE_FILES`. The external
location's `OWNER` can perform either operation. While the table is registered, access to its folder and files
is authorized against the table and its parent catalog and schema. Access to a path above the table's folder,
such as the external location root, is refused. The unregister response does not contain storage credentials.

A retry after a successful unregister returns HTTP 404 and does not recover the metadata from the first response.
This also applies if the successful response was lost. The `dropTable` operation and its storage cleanup behavior
are unchanged.

## Limitations

- **Views are not supported.** The load view endpoint exists only because Iceberg clients look for a view when a
  table is not found. It always returns 404.
- **Nested namespaces are not supported.** A namespace maps to one Unity Catalog schema, so it can only have one level.
- **Renaming a table into another namespace is not supported.** The source and destination namespace must be the same.
- **UniForm tables are read-only here.** Commits, drops, renames and unregister work only on native Iceberg tables.
  Change UniForm tables through the [Unity Catalog REST API](index.md).
- **`purgeRequested` does not delete files of external tables.** Dropping an external table removes it from the
  catalog but leaves its data and metadata files in place, even when the client asks for a purge. Dropping a managed
  table schedules its storage directory for removal by the storage cleanup worker, after
  `server.storage-cleanup.initial-delay` (default `P7D`).
- **Local tables get no credentials.** `loadCredentials` returns an empty list for a local `file://` table. A caller
  without access to the table gets a permission error.
- **Metrics reports are accepted but not stored.**

## Quickstart

Start a local Unity Catalog server:

```sh
bin/start-uc-server
```

The sample UniForm table expects its files under `/tmp`, so copy it there first (see
[UniForm](../tables/uniform.md)):

```sh
cp -r etc/data/external/unity/default/tables/marksheet_uniform /tmp/marksheet_uniform
```

Set the base path and get the config for the `unity` catalog:

```sh
export UC_ICEBERG="http://localhost:8080/api/2.1/unity-catalog/iceberg"

curl -s "$UC_ICEBERG/v1/config?warehouse=unity" | jq .
```

List the namespaces and the tables in `default`:

```sh
curl -s "$UC_ICEBERG/v1/catalogs/unity/namespaces" | jq .
curl -s "$UC_ICEBERG/v1/catalogs/unity/namespaces/default/tables" | jq .
```

Load the sample table:

```sh
curl -s "$UC_ICEBERG/v1/catalogs/unity/namespaces/default/tables/marksheet_uniform" | jq .
```

## Engine and tool integrations

- [Spark](../tables/uniform.md#setting-up-rest-catalog-with-apache-spark)
- [Trino](../../integrations/unity-catalog-trino.md)
- [OLake Go](../../integrations/unity-catalog-olake.md) - replicate databases into Iceberg tables via this API
