# Tags

**Associated Github issue for discussions: https://github.com/unitycatalog/unitycatalog/issues/2508**

## Overview

A **tag** is a catalog-managed key/value annotation on a Unity Catalog securable or column.
Tags are catalog metadata, not table state: a server **must not** write them into a table's
`metadata.json` or version them with table history.
They classify objects (`sensitivity=restricted`, `domain=finance`, `owner=data-platform`)
and support discovery.

This RFC defines **free-form** tags: any key may be used, its value is optional, and there
is no predefined vocabulary. It proposes a native tag surface as an addition to
[`api/all.yaml`](https://github.com/unitycatalog/unitycatalog/blob/main/api/all.yaml): a
single `entity-tag-assignments` resource whose paths, verbs and fields mirror the Databricks
Unity Catalog tag assignment API. It reuses existing Unity Catalog conventions:
the `/api/2.1/unity-catalog` endpoint root, dotted `full_name` addressing, bearer-token
authentication, `snake_case` wire fields, and the standard error body.

This RFC proposes an API addition; it does not implement it. A **governed** tag tier
(allowed values, assignment control) is tracked separately in
[#2509](https://github.com/unitycatalog/unitycatalog/issues/2509). Tag **inheritance** and
tag-based access policies are non-goals here.

## Motivation

Tags answer three recurring needs:

- **Governance.** An admin tags a table `sensitivity=restricted` and a column `pii=email`;
  every consumer of the metadata reads the same classification without runtime coordination.
- **Discovery and AI.** `domain`, `tier`, `owner` let search, BI, and agents find the right
  table among thousands.
- **A standalone lightweight catalog.** Free-form tags give Unity Catalog OSS a
  classification layer that needs no policy engine.

Unity Catalog already stores generic `properties` on securables. Tags are deliberately
separate: properties are securable configuration, authored by the object's owner; tags are
classification metadata, authored by a different persona (steward, classifier, discovery
tooling), and constrained to never affect table behavior. Overloading `properties` with a
reserved key prefix makes that prefix a semantic and permission boundary, which is fragile
and non-portable. Tags get their own resource.

--------

<!-- Proposed additions to api/all.yaml (Unity Catalog API) follow. -->

> ***New "Tags" resource: tag assignments addressed uniformly on every supported entity.***

## Tags

A **tag assignment** attaches a `(tag_key, tag_value?)` pair to an entity: a catalog,
schema, table, column or volume. An assignment is identified by
`(entity_type, entity_name, tag_key)`. A given `tag_key` carries at most one assignment per
entity: [Create](#create-tag-assignment) fails with `ALREADY_EXISTS` when the key is already
assigned on the entity, and [Update](#update-tag-assignment) changes its value. Every
assignment also carries output-only `update_time` and `updated_by`: the time of its last
change and the principal that made it.

### Entities

`entity_type` takes one of the plural values below; `entity_name` is the fully qualified
dotted name of the entity:

- `catalogs`: the catalog name, for example `main`.
- `schemas`: `<catalog>.<schema>`.
- `tables`: `<catalog>.<schema>.<table>`. A view is a table.
- `columns`: `<catalog>.<schema>.<table>.<column>`.
- `volumes`: `<catalog>.<schema>.<volume>`.

A column is identified by its table's full name plus the column name: `entity_type` is
`columns` and `entity_name` is the four-part name, for example
`main.default.customer_data.phone`, exactly as Databricks' assignment responses name a
column ([Entity Tag Assignments API](https://docs.databricks.com/api/uc-entity-tag-assignments/v1/entity-tag-assignment)).
There is no separate column identifier behind the name; the name is the key. An
`entity_name` that does not name an existing entity **must** fail with `NOT_FOUND` (404).

Functions, registered models and model versions are left to a follow-up. The Databricks
references checked list `model-versions` but no `entity_type` value for functions or
registered models.

### Lifecycle

An assignment is stored against the entity's id, so it stays with the entity when the
entity or one of its parents is renamed (the update endpoints of catalogs, schemas, tables
and volumes take `new_name`). Deleting an entity deletes its tags; deleting a table also
deletes the tags of its columns.

A column has no id of its own, so its tags are stored against its table's id and the
column's name. Unity Catalog OSS replaces a table's column list whenever an engine commits
a new schema, on both the Iceberg and the Delta commit path. On such a commit the server
keeps the tags of every column whose name is still in the new schema and deletes the tags
of the columns that are gone. A renamed column therefore counts as a dropped column plus a
new one, and its tags are deleted: a classification such as `pii` on that column is gone
until it is assigned again. Recognizing a rename needs a stable column id, such as an
Iceberg field id, which `ColumnInfo` does not carry today. Whether to add one is an
[open question](#open-questions).

### Keys, values and limits

`tag_key` and `tag_value` are each at most 256 characters. A key **must not** contain any
of `. , - = / :`. Neither keys nor values **may** have leading or trailing spaces. Keys are
case sensitive: `Sales` and `sales` are two distinct tags. A server **must** reject a key
or value that breaks these rules with `INVALID_ARGUMENT` (400).

A server holds at most **50** tags per entity and at most **1,000** column tags per table
across its columns. Exceeding either **must** fail with `INVALID_ARGUMENT` (400) without
applying the request. The limits and the one-assignment-per-key rule hold under concurrent
writes. These bounds follow the documented Databricks limits for tables and
columns ([Apply tags](https://docs.databricks.com/aws/en/database-objects/tags)); this RFC
applies the 50-tag bound to every supported entity type.

`tag_value` is optional on create; a key-only tag is stored and returned with `tag_value`
set to `""`.

### Authorization and preconditions

Writing a tag requires owning the target entity, or holding all of `APPLY TAG` on the
entity, `USE CATALOG` on the entity's catalog and `USE SCHEMA` on its schema, where the
entity has them: a catalog has neither parent, a schema has only the catalog. A column has
no privileges of its own; writing and reading a column's tags are checked on its table.
`APPLY TAG` is a new privilege, added to the `Privilege` enum in `api/all.yaml`. `MANAGE`
does not by itself allow tagging; a principal that holds it can grant `APPLY TAG`. Reading
tags requires the same access as reading the entity's metadata: get and list follow the
existing authorization rules of that securable, including `BROWSE`.

Creating a tag assignment checks these privileges on the entity it attaches to; it creates
no new object in the securable hierarchy. An unknown or unsupported `entity_type` **must**
fail closed with `INVALID_ARGUMENT` (400).

Per the convention of the API, the Errors tables below list only endpoint-specific errors.
Every endpoint may also return `UNAUTHENTICATED` (401), `PERMISSION_DENIED` (403), and
`INTERNAL` (500). Errors use the standard Unity Catalog REST error body
(`error_code`, `message`, `details`).

### Create Tag Assignment

```text
POST /api/2.1/unity-catalog/entity-tag-assignments
```

Creates one tag assignment on an entity; it fails with `ALREADY_EXISTS` (409) when the key
is already assigned on the entity. Update it with [Update](#update-tag-assignment) instead.
Output-only fields in the request are ignored.

#### Request body

Field Name | Data Type | Description | Optional/Required
-|-|-|-
entity_type | string | The entity type: `catalogs`, `schemas`, `tables`, `columns` or `volumes`. | required
entity_name | string | The fully qualified name of the entity, as listed under [Entities](#entities). | required
tag_key | string | The tag key. | required
tag_value | string | The tag value. Omit for a key-only tag. | optional

#### Responses

**200: The assignment was created.** The body holds the assignment: the request's
`entity_type`, `entity_name`, `tag_key` and `tag_value` (`""` when key-only), plus
`update_time` and `updated_by`.

#### Request-Response Samples

Request:

```text
POST /api/2.1/unity-catalog/entity-tag-assignments
```

```json
{ "entity_type": "columns", "entity_name": "main.hr.patients.ssn", "tag_key": "pii", "tag_value": "ssn" }
```

Response:

```json
{ "entity_type": "columns", "entity_name": "main.hr.patients.ssn", "tag_key": "pii", "tag_value": "ssn", "update_time": "2026-12-11T10:15:30Z", "updated_by": "steward@example.com" }
```

A key-only create omits `tag_value`; the response returns it as `""`.

#### Errors

Error Type | HTTP Status | Description
-|-|-
INVALID_ARGUMENT | 400 | A required field is missing, the key or value breaks the rules above, the per-entity or per-table limit would be exceeded, or the `entity_type` is unknown or unsupported.
NOT_FOUND | 404 | The entity does not exist.
ALREADY_EXISTS | 409 | The entity already has an assignment with this key.

### Get Tag Assignment

```text
GET /api/2.1/unity-catalog/entity-tag-assignments/{entity_type}/{entity_name}/tags/{tag_key}
```

Returns one assignment: the same fields as the Create response. Fails with `NOT_FOUND`
(404) when the assignment does not exist, and also when the entity does not exist.

#### Request-Response Samples

Request (no body):

```text
GET /api/2.1/unity-catalog/entity-tag-assignments/columns/main.hr.patients.ssn/tags/pii
```

Response:

```json
{ "entity_type": "columns", "entity_name": "main.hr.patients.ssn", "tag_key": "pii", "tag_value": "ssn", "update_time": "2026-12-11T10:15:30Z", "updated_by": "steward@example.com" }
```

#### Errors

Error Type | HTTP Status | Description
-|-|-
INVALID_ARGUMENT | 400 | The `entity_type` is unknown or unsupported.
NOT_FOUND | 404 | The entity does not exist, or has no assignment with this key.

### Update Tag Assignment

```text
PATCH /api/2.1/unity-catalog/entity-tag-assignments/{entity_type}/{entity_name}/tags/{tag_key}
```

Updates one assignment's value, and returns the updated assignment with the same fields as
the Create response. Fails with `NOT_FOUND` (404) when the assignment does not exist. The
field mask is a query parameter, as in the Databricks API.

#### Query parameters

Parameter | Data Type | Description | Optional/Required
-|-|-|-
update_mask | string | Comma-separated names of the fields to update, without spaces; `*` replaces all updatable fields. Only `tag_value` is updatable. | required

#### Request body

Field Name | Data Type | Description | Optional/Required
-|-|-|-
entity_type | string | Must equal the path's `entity_type`. | optional
entity_name | string | Must equal the path's `entity_name`. | optional
tag_key | string | Must equal the path's `tag_key`. | optional
tag_value | string | The new value. Use `""` to make the tag key-only. | required

The identity fields identify the assignment through the path; when present in the body they
**must** equal the path values, and a mismatch fails with `INVALID_ARGUMENT` (400).
Output-only fields in the body are ignored.

#### Request-Response Samples

Request:

```text
PATCH /api/2.1/unity-catalog/entity-tag-assignments/columns/main.hr.patients.ssn/tags/pii?update_mask=tag_value
```

```json
{ "entity_type": "columns", "entity_name": "main.hr.patients.ssn", "tag_key": "pii", "tag_value": "national_id" }
```

Response:

```json
{ "entity_type": "columns", "entity_name": "main.hr.patients.ssn", "tag_key": "pii", "tag_value": "national_id", "update_time": "2026-12-11T10:20:00Z", "updated_by": "steward@example.com" }
```

#### Errors

Error Type | HTTP Status | Description
-|-|-
INVALID_ARGUMENT | 400 | The value breaks the rules above, `update_mask` is missing or names a field that is not updatable, or the `entity_type` is unknown or unsupported.
NOT_FOUND | 404 | The entity does not exist, or has no assignment with this key.

### Delete Tag Assignment

```text
DELETE /api/2.1/unity-catalog/entity-tag-assignments/{entity_type}/{entity_name}/tags/{tag_key}
```

Deletes one assignment. **Not idempotent**: deleting an absent key fails with `NOT_FOUND`
(404), consistent with the documented SQL `UNSET TAG` behavior
([UNSET TAG](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-unset-tag)).

#### Responses

**200: The assignment was deleted.** The body is an empty JSON object.

#### Errors

Error Type | HTTP Status | Description
-|-|-
INVALID_ARGUMENT | 400 | The `entity_type` is unknown or unsupported.
NOT_FOUND | 404 | The entity does not exist, or has no assignment with this key.

### List Tag Assignments

```text
GET /api/2.1/unity-catalog/entity-tag-assignments/{entity_type}/{entity_name}/tags
```

Lists the assignments on one entity, paginated. Returns only assignments made directly on
the entity: a table does not report the tags of its catalog or schema (see
[Non-Goals](#non-goals)).

#### Query parameters

Parameter | Data Type | Description | Optional/Required
-|-|-|-
max_results | int32 | Maximum number of assignments to return, with the rules of the other list endpoints of this API: a positive value is capped at a server-configured page length, 0 uses that page length, and a negative value fails with `INVALID_ARGUMENT`. | optional
page_token | string | Opaque token from a previous response's `next_page_token`. | optional

#### Responses

**200: One page of assignments.**

Field Name | Data Type | Description | Optional/Required
-|-|-|-
tag_assignments | array of object | Assignments in this page, each with the fields of the Create response. | required
next_page_token | string | Token for the next page. Absent on the last page. | optional

A page may be empty while `next_page_token` is present. Clients **must** read pages until
`next_page_token` is absent, which is the only end-of-results signal. The order of
assignments is not specified.

#### Request-Response Samples

Request (no body):

```text
GET /api/2.1/unity-catalog/entity-tag-assignments/tables/main.hr.patients/tags?max_results=100
```

Response:

```json
{
  "tag_assignments": [
    { "entity_type": "tables", "entity_name": "main.hr.patients", "tag_key": "contains_pii", "tag_value": "", "update_time": "2026-12-11T10:16:10Z", "updated_by": "steward@example.com" },
    { "entity_type": "tables", "entity_name": "main.hr.patients", "tag_key": "domain", "tag_value": "people", "update_time": "2026-12-11T10:18:00Z", "updated_by": "steward@example.com" }
  ]
}
```

#### Errors

Error Type | HTTP Status | Description
-|-|-
INVALID_ARGUMENT | 400 | `max_results` is negative, or the `entity_type` is unknown or unsupported.
NOT_FOUND | 404 | The entity does not exist.

## Compatibility with Databricks Unity Catalog

The API is a subset of the Databricks Unity Catalog tags API
([Entity Tag Assignments](https://docs.databricks.com/api/uc-entity-tag-assignments/v1/entity-tag-assignment)):
the paths, verbs, request fields and response fields match it. The intentional differences:

| Difference | Reason |
|---|---|
| Entity types are limited to `catalogs`, `schemas`, `tables`, `columns` and `volumes`. | The Databricks documentation covers tagging on these ([Apply tags](https://docs.databricks.com/aws/en/database-objects/tags)). Functions, registered models and model versions are left to a follow-up; the references checked list `model-versions` but no value for functions or registered models. |
| No `source_type` field. | Unity Catalog OSS has a single source of tags. `update_time` and `updated_by` are kept. |
| List returns no inherited tags. | Inheritance is a non-goal of this RFC. |

Where the Databricks documentation is silent, this RFC specifies:

- The errors for creating a duplicate key and for getting, updating or deleting an absent
  key over REST (`ALREADY_EXISTS`, `NOT_FOUND`). This is consistent with the documented SQL
  `SET TAG` and `UNSET TAG` semantics
  ([SET TAG](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-set-tag)).
- The value a key-only tag carries: `""`.
- On update, the body's identity fields must equal the path values.
- The Delete response body: an empty JSON object.
- Whether the 50-tag limit covers entities other than tables and columns: here it covers
  every supported entity type.

## Open questions

- **Column renames.** In this proposal a rename made through an engine commit drops the
  column's tags. Should the server instead carry a stable column id in `ColumnInfo` (an
  Iceberg field id, a Delta column mapping id) and move the tags to the new name?

## Non-Goals

- **Governed tags.** Tag policies (allowed values, assignment control) are tracked in
  [#2509](https://github.com/unitycatalog/unitycatalog/issues/2509). They add checks to
  this API without changing it.
- **Inheritance.** List returns assignments made directly on the entity. Resolving an
  effective tag set down the catalog -> schema -> table chain is a follow-up.
- **Finding objects by tag.** A reverse lookup over all assignments is out of scope.
- **Tag-based access policies / ABAC.** Tags classify; they do not grant or deny access.
  Enforcement built on tags is a separate proposal.
- **Exposing tags as Iceberg REST `labels`.** A separate follow-up discussion.

## Follow-up PRs

If the shape looks right, in this order:

1. The `api/all.yaml` additions (tag assignment models and endpoints, `APPLY TAG` appended
   to the `Privilege` enum) with the regenerated reference docs.
2. Storage: a tag DAO mirroring `PropertyDAO`, a tag repository and the schema migration.
3. The service handlers with authorization, for catalogs, schemas, tables and volumes.
4. Column tags and lifecycle: tags removed when an entity is deleted, and the column
   cleanup on the Iceberg and Delta commit paths.
5. The documentation under `docs/`.
