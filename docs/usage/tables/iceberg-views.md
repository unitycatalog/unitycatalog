# Spark SQL views through the Iceberg REST catalog

The experimental view API supports create, load, exists, and drop for ordinary Spark SQL views
created through IRC. Each view is a native UC `VIEW` object and can also be read or deleted through
the native `/tables` API. Supported UC-created views are readable through IRC as described below.

## Configuration

View support defaults to disabled and is independent of `server.iceberg-table.enabled`. Enable
it in `etc/conf/server.properties`:

```properties
server.iceberg-view.enabled=true
```

Upgrade all servers that write to the same catalog database, then enable views on all of them.
With views enabled, table and view creates and renames lock the parent schema before checking a
name. Existing duplicate names still require manual resolution. Disabling the view flag also
removes this coordination for table and view creates and renames across all APIs.

UC stores each view's identity, SQL, columns, properties, and grants in the catalog database.
Iceberg responses include the metadata inline. Their `metadata-location` is an opaque `uc://`
identifier derived from the canonical definition and its stored revision. Back up the catalog
database to preserve the views. The server records IRC creation in a private property scope,
separate from user properties. Copying a native property map does not copy this origin.

## API

The base URI is `/api/2.1/unity-catalog/iceberg`. Obtain `{prefix}` from
`GET /v1/config?warehouse={catalog}`.

| Operation | Method and path relative to the base URI |
| --- | --- |
| Create | `POST /v1/{prefix}/namespaces/{namespace}/views` |
| Load | `GET /v1/{prefix}/namespaces/{namespace}/views/{view}` |
| Exists | `HEAD /v1/{prefix}/namespaces/{namespace}/views/{view}` |
| Drop | `DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}` |

Use standard Iceberg REST models with exactly one SQL representation and dialect `spark`. The
engine supplies valid SQL and its output schema; UC does not execute or analyze SQL. Views
require at least one output column. The server assigns metadata locations and reserves `view.*`
properties for native Spark context. Resolution namespaces have at most one nonempty level;
use an empty namespace array for zero levels. Output
schemas support at most 32,768 columns. Column names and property keys must fit in 255 UTF-16
units, which is portable to H2, MySQL, and PostgreSQL. Property keys must be distinct ignoring
case. View comments and text also satisfy the supported databases' byte limits; these
view-specific limits do not restrict Iceberg table create or commit. The shared schema converter
quotes nested field names containing punctuation or backticks in `type_text`. Existing table
schemas are unchanged; their next Iceberg metadata write uses that quoted form.
Geometry and geography output types, including nested fields, are unsupported for IRC views
and return HTTP 400. Iceberg table support for these types is unchanged.

An absent default catalog resolves against the reader's catalog registration name. The optional,
response-only `view_creation_context` field in UC table metadata describes an ordinary view's
creation catalog and namespace. For UC-created views it is derived from saved Spark context, or
from the view's schema when no context was captured. For IRC-created views it comes from private
catalog state. Native GET, LIST, CREATE, and ownership PATCH responses preserve user properties.
Clients cannot set the response-only field. It requires full metadata visibility, is omitted from
BROWSE-only responses, and is not used for metric views.

New connectors prefer this field. When reading an older server, they fall back to the released
Spark context properties. An explicitly empty or incomplete saved native context leaves the
field absent, so the connector preserves its existing context handling. New servers do not infer
IRC context from user properties or from unreleased intermediate row formats.

For IRC-created views, the server assigns initial version ID 1 and retains the writer's version
summary and timestamp in private state for both CREATE and LOAD.
Both readers select the saved query-output names in their creation-time order, including after
source-column reordering. When `spark.query-column-names` is absent from a create request, the
declared schema column names are used and must match the SQL's output names. Output names must
be nonempty and distinct ignoring case. Spark supplies query-output names separately when a
view declares output aliases. All IRC-created views use `BINDING`, which rejects source type
changes that require compensation.

## Reading native UC views

Iceberg REST can read ordinary UC views created through the tables API without saved Spark
session settings. Spark 4.2 SQL `CREATE VIEW` captures ANSI mode and session time zone, even
when they have their default values. Iceberg's Spark reader evaluates SQL in its own session
and cannot apply those saved settings. Loading such a view through Iceberg returns HTTP 400.
Query these views through the UC Spark connector.

Supported UC views are exposed with dialect `spark`, their canonical UUID and output schema, and
their saved catalog and namespace context. The querying engine must have any saved catalog name
configured. When the saved context count key is absent, unqualified names resolve in the view's
UC schema under the catalog used to load the view. The engine evaluates the SQL and obtains each
base table's credentials as the caller.

IRC selects the saved query output names in their original order. When the query-name count key
is absent, it uses the declared column names. Explicit zero counts are rejected by IRC for both
query names and creation context. This keeps a view over `SELECT *` bound to the same columns
after its source table is reordered. Query output names must be distinct ignoring case and
contain only letters, digits, or underscores. Spark can interpret quoted punctuation as a
regular expression depending on the reader's settings. The SQL may include one trailing
semicolon. Other semicolons, including those in strings and comments, and Spark variable
substitutions (`${...}`) are rejected.

For native UC views with the default `COMPENSATION` schema mode, the projected SQL converts scalar outputs
to their declared types, including `FLOAT`, `DECIMAL`, and `DATE`. Nulls stay null, and failed
conversions raise an error even when the reader disables ANSI mode. Native complex outputs
(`ARRAY`, `MAP`, and `STRUCT`) return HTTP 400; read those views through the UC Spark connector.
This restriction avoids incomplete casts that could change positional struct semantics or lose
nested nullability. All views created through IRC use `BINDING` and are not compensated by these casts.
Other saved schema modes and non-default string collations return HTTP 400. The UC connector
preserves a non-default string collation from either `type_text` or `type_json`, retains JSON
nullability, metadata and comments, and rejects differing non-default collations or other type
disagreements. A default SQL string collation preserves the JSON collation.
Both Spark reader families apply this validation; rows with conflicting types that previously
loaded through the Spark 4.2 JSON-only path now return an error. Spark 4.0 and 4.1 retain the SQL-type fallback for older rows without JSON.

Loading a native UC view through IRC preserves its SQL, user properties, identity and grants. It maintains private
version bookkeeping in the catalog database, so the database connection must allow those writes.
After the caller's metadata access is checked, the loader locks the same view UUID and reads the
response's canonical metadata and private state in one transaction. Repeated and concurrent loads
retain the same version ID and timestamp. A change to effective context, including a parent schema
rename or a rename back, allocates a new monotonically increasing version ID. Owner changes do not
change version content. HEAD checks do not allocate versions.

The server's projection revision is 3. An exact SQL/schema fixture pins that revision; future
projection changes must advance it and will allocate new native version IDs. Private state tracks
the current projection's identity and timestamp, rather than durable history of older definitions.
The opaque `metadata-location` changes with metadata and remains stable across repeated reads.

Native types without an exact Iceberg representation, including `byte`, `short`, `char`, and
`varchar` (also when encoded in Spark field metadata), return HTTP 400. The stored SQL type,
JSON type, type name, and any decimal precision/scale must agree when present. Conflicting
representations return HTTP 400. `DEC` and `NUMERIC` are accepted decimal aliases; an omitted
precision/scale means `(10,0)`, and an omitted scale means zero. Native user properties do not configure the Iceberg snapshot's
history size. Metric views are excluded. An authorized Iceberg DROP of a UC-created view returns
HTTP 400. Delete it through the UC `/tables` API.

Listing, replacement, property updates, rename/register, and secure or definer-rights execution
are outside the scope of this release.
