# Spark SQL views through the Iceberg REST catalog

The experimental view API supports create, load, exists, and drop for ordinary Spark SQL views
created through IRC. Each view is a native UC `VIEW` object and can also be read or deleted through
the native `/tables` API. UC-created views are not exposed through IRC in this release.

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

Listing, replacement, property updates, rename/register, and secure or definer-rights execution
are outside the scope of this release.
