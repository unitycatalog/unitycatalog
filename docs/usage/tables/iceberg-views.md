# Spark SQL views through the Iceberg REST catalog

The experimental view API supports create, load, exists, and drop for ordinary Spark SQL views
created through IRC. Each view is a native UC `VIEW` object and can also be read or deleted through
the native `/tables` API. Native-created views are not exposed through IRC in this release.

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

Listing, replacement, property updates, rename/register, and secure or definer-rights execution
are outside the scope of this release.
