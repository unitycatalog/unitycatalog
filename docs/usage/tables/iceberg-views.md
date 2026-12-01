# Spark SQL views through the Iceberg REST catalog

The experimental view API supports create, load, exists, and drop for ordinary Spark SQL views
created through IRC. Each view is a native UC `VIEW` object and can also be read or deleted through
the native `/tables` API. Native-created views are not exposed through IRC in this release.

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
separate from user properties. Copying a native property map does not copy this origin. A
user-supplied `view.iceberg` property is ignored as proof of origin.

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

An absent default catalog resolves against the reader's catalog registration name. UC stores
this context privately and returns it in the optional, response-only `iceberg_view_context`
field of native table metadata. Native GET, LIST, CREATE, and ownership PATCH responses preserve
user properties; a user property cannot select this server-owned context. Metric views do not
use it. The field requires full metadata visibility and is omitted from BROWSE-only responses.

Use the matching UC Spark connector release to preserve catalog-relative namespaces. Older
connectors ignore the new field. New connectors reading an older server use the existing native
context rules and never interpret a user `view.iceberg.defaultNamespace` property as IRC context.
Complete saved Spark context takes precedence. The server assigns the initial version ID,
timestamp, summary, and schema IDs when projecting the stored definition. IRC-created views
retain their SQL verbatim and use Spark's `BINDING` schema mode in the UC connector, matching
Iceberg's safe upcasts. Native views keep their saved schema mode.

An omitted `properties` map is treated as empty, matching the Iceberg client's serializer. When
a view declares column names different from its SELECT outputs, Spark sends the query names in
`spark.query-column-names` so the UC connector can resolve the view. Clients that omit this
property must use the SELECT output names in the view schema. Use explicit SELECT aliases for
query output names that contain commas.

Create checks authority on the parent schema. Load and exists require full native metadata
visibility; catalog `BROWSE` alone does not grant access. Drop uses the native deletion policy.
A view grants no credentials or access to its base tables. Create persists the view and its
native columns and properties in one database transaction. Drop removes the catalog object and
its grants.

Listing, replacement, property updates, rename/register, and secure or definer-rights execution
are outside the scope of this release.
