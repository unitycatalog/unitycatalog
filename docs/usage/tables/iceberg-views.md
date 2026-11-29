# Spark SQL views through the Iceberg REST catalog

The experimental view API supports create, load, exists, and drop for ordinary Spark SQL views
created through IRC. Each view is a native UC `VIEW` object and can also be read or deleted through
the native `/tables` API. Supported UC-created views are readable through IRC as described below.

## Configuration

View support defaults to disabled. Enable it in `etc/conf/server.properties`:

```properties
server.iceberg-view.enabled=true
```

Upgrade all servers that write to the same catalog database, then enable views on all of them.
With views enabled, table and view creates and renames lock the parent schema before checking
a name. Existing duplicate names still require manual resolution.

UC stores each view's identity, SQL, columns, properties, and grants in the catalog database.
Iceberg responses include the metadata inline. Their `metadata-location` is an opaque `uc://`
identifier derived from the canonical definition and its stored revision. Back up the
catalog database to preserve the views.

## API

The base URI is `/api/2.1/unity-catalog/iceberg`. Obtain `{prefix}` from
`GET /v1/config?warehouse={catalog}`.

| Operation | Method and path relative to the base URI |
| --- | --- |
| Create | `POST /v1/{prefix}/namespaces/{namespace}/views` |
| Load | `GET /v1/{prefix}/namespaces/{namespace}/views/{view}` |
| Exists | `HEAD /v1/{prefix}/namespaces/{namespace}/views/{view}` |
| Drop | `DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}` |

Use standard Iceberg REST models with exactly one SQL representation and dialect `spark`.
The engine supplies valid SQL and its output schema; UC does not execute or analyze SQL. Views
require at least one output column. The server assigns metadata locations and reserves `view.*`
properties for native Spark context. Resolution namespaces have at most one level.
An absent default catalog resolves against the reader's catalog registration name. An explicitly
supplied catalog takes precedence. The server assigns the initial version ID, timestamp, summary,
and schema IDs when projecting the stored definition. IRC-created views retain their SQL verbatim.
An omitted `properties` map is treated as empty, matching the Iceberg client's serializer.
When a view declares column names different from its SELECT outputs, Spark sends the query
names in `spark.query-column-names` so the UC connector can resolve the view. Clients that omit
this property must use the SELECT output names in the view schema. Use explicit SELECT aliases
for query output names that contain commas.

Create checks authority on the parent schema. Load and exists use native metadata visibility;
drop uses the native deletion policy. A view grants no credentials or access to its base tables.
Create persists the view and its native columns and properties in one database transaction.
Drop removes the catalog object and its grants.

## Reading native UC views

Iceberg REST can read ordinary UC views created through the tables API without saved Spark
session settings. Spark 4.2 SQL `CREATE VIEW` captures ANSI mode and session time zone, even
when they have their default values. Iceberg's Spark reader evaluates SQL in its own session
and cannot apply those saved settings. Loading such a view through Iceberg returns HTTP 400.
Query these views through the UC Spark connector.

Supported UC views are exposed with dialect `spark`, their canonical UUID and output schema, and
their saved catalog and namespace context. The querying engine must have any saved catalog name
configured. Without a saved context, unqualified names resolve in the view's UC schema under the
catalog used to load the view. The engine evaluates the SQL and obtains each base table's
credentials as the caller.

IRC selects the saved query output names in their original order. When no query names were
saved, it uses the declared column names. This keeps a view over `SELECT *` bound to the same
columns after its source table is reordered. Query output names must be distinct ignoring case
and contain only letters, digits, or underscores. Spark can interpret quoted punctuation as a
regular expression depending on the reader's settings. The SQL may include one trailing semicolon.
Other semicolons, including those in strings and comments, and Spark variable substitutions
(`${...}`) are rejected.

For views with the default `COMPENSATION` schema mode, the projected SQL converts `INT` and
`BIGINT` outputs to their declared types. A null stays null, and an out-of-range value raises
an error even when the reader disables ANSI mode. Other output types use Iceberg's safe
upcasts. Other saved schema modes and non-default string collations return HTTP 400.

Reads leave the stored UC definition and grants unchanged. The metadata is projected inline
from one database snapshot. Its `metadata-location` changes with the definition and remains stable
across repeated reads. Snapshots represent the current definition and do not expose native
version history.

Native types without an exact Iceberg representation, including `byte`, `short`, and `char`,
return HTTP 400. Metric views are excluded. An authorized Iceberg DROP of a UC-created view
returns HTTP 400. Delete it through the UC `/tables` API.

Listing, replacement, property updates, rename/register, and secure or definer-rights execution
are outside the scope of this release.
