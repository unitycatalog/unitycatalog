# Tags

**Associated Github issue for discussions: https://github.com/unitycatalog/unitycatalog/issues/2508**

**Authors: [@danlunin](https://github.com/danlunin) and
[@laskoviymishka](https://github.com/laskoviymishka). Builds on the free-form tags RFC in
[#1941](https://github.com/unitycatalog/unitycatalog/pull/1941).**

## Overview

A **tag** is a key/value annotation on a catalog, schema, table, column or volume. Tags
are stored only in Unity Catalog: a server **must not** write them into a table's
`metadata.json` or version them with table history.
They classify objects (`sensitivity=restricted`, `domain=finance`, `owner=data-platform`)
and support discovery.

This RFC defines **free-form** tags: a key needs no prior definition, and its value is
optional. It adds one resource, `entity-tag-assignments`, to
[`api/all.yaml`](https://github.com/unitycatalog/unitycatalog/blob/main/api/all.yaml). Its
paths, verbs and fields follow the Databricks
[Entity Tag Assignments API](https://docs.databricks.com/api/uc-entity-tag-assignments/v1/entity-tag-assignment).
A tag assignment is one tag on one object. The resource reuses existing Unity Catalog
conventions: the `/api/2.1/unity-catalog` endpoint root, dotted `full_name` addressing,
bearer-token authentication, `snake_case` wire fields, and the standard error body.

This RFC proposes an API addition; it does not implement it.

## Non-Goals

- **Governed tags and tag-based access policies (ABAC).** Governed tags, tracked in
  [#2509](https://github.com/unitycatalog/unitycatalog/issues/2509), limit a key's values
  and who may assign it; they add checks to this API without changing it. Access policies
  built on tags are a separate proposal. In this RFC tags classify; they do not grant or
  deny access.
- **Inheritance.** Listing an object's tags returns only the tags set on that object. Tags
  inherited down the catalog -> schema -> table chain could later be computed at read time
  from the stored assignments, so adding them changes no stored data and no existing call.
- **Finding objects by tag.** A reverse lookup over all assignments is out of scope.
- **Exposing tags as Iceberg REST `labels`.** Returning the tags of a table and its columns
  as `labels` in the Iceberg REST load-table response is a follow-up that builds on tag
  assignments.

## Motivation

Tags answer three recurring needs:

- **Governance.** An admin tags a table `sensitivity=restricted` and a column `pii=email`;
  every consumer of the metadata reads the same classification without runtime coordination.
- **Discovery and AI.** `domain`, `tier`, `owner` let search, BI, and agents find the right
  table among thousands.
- **One client for Unity Catalog OSS and Databricks.** Databricks Unity Catalog has a
  public tag assignment API. A client written against it has nothing to call on a Unity
  Catalog OSS server today.

Unity Catalog already stores generic `properties` on securables. An object's owner sets
properties to configure it. Tags classify the object, are often set by someone else (such
as a data steward) and never change table behavior. Keeping tags in `properties` under a
reserved key prefix would make that prefix decide what a key means and who may write it,
and other clients would not know the rule. Tags get their own resource.

--------

<!-- Proposed additions to api/all.yaml (Unity Catalog API) follow. -->

## Tags

A **tag assignment** attaches a `(tag_key, tag_value?)` pair to an entity: a catalog,
schema, table, column or volume. An assignment is identified by
`(entity_type, entity_name, tag_key)`. A given `tag_key` carries at most one assignment per
entity: [Create](#create-tag-assignment) fails with `ALREADY_EXISTS` when the key is already
assigned on the entity, and [Update](#update-tag-assignment) changes its value. Every
assignment also carries output-only `update_time` and `updated_by`: the time of its last
change (an RFC 3339 timestamp in UTC) and the principal that made it.

### Entities

`entity_type` takes one of the values below, plural as in the Databricks API;
`entity_name` is the fully qualified dotted name of the entity:

- `catalogs`: the catalog name, for example `main`.
- `schemas`: `<catalog>.<schema>`.
- `tables`: `<catalog>.<schema>.<table>`. A view is a table.
- `columns`: `<catalog>.<schema>.<table>.<column>`. Catalog, schema and table names
  cannot contain `.`, so the column name is everything after the third `.` and may itself
  contain `.`.
- `volumes`: `<catalog>.<schema>.<volume>`.

A column is identified by its table's full name plus the column name: `entity_type` is
`columns` and `entity_name` is the four-part name, for example
`main.default.customer_data.phone`, exactly as Databricks' assignment responses name a
column ([Entity Tag Assignments API](https://docs.databricks.com/api/uc-entity-tag-assignments/v1/entity-tag-assignment)).
The API has no separate column identifier; the name is the key.

An `entity_name` that lacks a part its `entity_type` requires, or has an empty part,
**must** fail with `INVALID_ARGUMENT` (400). A well-formed `entity_name` that names no
existing entity **must** fail with `NOT_FOUND` (404).

Functions, registered models and model versions are left to a follow-up. The `entity_type`
examples in the Databricks API reference include `model-versions` but no value for
functions or registered models.

### Lifecycle

An assignment is stored against the entity's id, so it stays with the entity when the
entity or one of its parents is renamed. Catalogs, schemas and volumes are renamed through
`new_name` on their update endpoints, tables through the rename calls of the UC Delta API
and the Iceberg REST catalog API. Deleting an entity deletes its tags; deleting a table
also deletes the tags of its columns.

The server keeps no stable id for a column: it replaces a table's column list whenever an
engine commits a new schema, on both the Iceberg and the Delta commit path. A column's tags
are therefore stored against its table's id and the column's name, and each such commit
decides which tags stay:

- **The commit identifies columns by a stable column id**: the field id on an Iceberg
  table, or the column mapping id or physical name on a Delta table with
  [column mapping](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping).
  The server matches the columns of the old and the new schema by that id only. A renamed
  column keeps its tags under the new name, so a classification such as `pii` stays on the
  column. A column whose id is gone loses its tags, even when a new column takes its name.
- **The commit carries no such id.** The server matches by name: it keeps the tags of
  every column whose name is still in the new schema and deletes the tags of the columns
  that are gone. Such a commit cannot express a rename, so a renamed column counts as
  dropped and its tags are deleted.

### Keys, values and limits

Keys and values:

- `tag_key` is 1 to 256 characters; `tag_value` is at most 256 characters.
- A key **must not** contain any of `. , - = / :`.
- Neither keys nor values **may** have leading or trailing spaces.
- Keys are case sensitive: `Sales` and `sales` are two distinct tags.
- `tag_value` is optional on create; a key-only tag is stored and returned with
  `tag_value` set to `""`.

Limits:

- An entity holds at most **50** tags.
- A table holds at most **1,000** column tags across its columns.

A server **must** reject a key or value that breaks these rules, and a request that would
exceed a limit, with `INVALID_ARGUMENT` (400). A rejected request is not applied. The
limits and the one-assignment-per-key rule hold under concurrent writes. Both values follow
the documented Databricks limits for tables and columns
([Apply tags](https://docs.databricks.com/aws/en/database-objects/tags)); this RFC applies
the 50-tag limit to every supported entity type.

### Authorization and preconditions

**Writing** a tag requires owning the entity or holding `APPLY TAG` on it. Either way the
caller also needs `USE CATALOG` on the entity's catalog and `USE SCHEMA` on its schema, as
for any other operation on the entity; owning the catalog or the schema counts as holding
its usage privilege. Tagging a schema needs only `USE CATALOG`, and tagging a catalog
needs neither. A column has no privileges of its own; writing and reading a column's tags
are checked on its table.

`APPLY TAG` is a new privilege, added to the `Privilege` enum in `api/all.yaml`. It can be
granted on a catalog, schema, table or volume. As with the other privileges, a grant on a
catalog or schema also applies to the objects inside it. `MANAGE` and owning a parent
catalog or schema do not by themselves allow tagging; a principal with either can grant
`APPLY TAG` under the existing rules for granting privileges.

**Reading** tags requires the same access as reading the entity's metadata: get and list
follow the existing authorization rules of that securable. That includes `BROWSE`: tags
are discovery metadata, so a caller that sees an entity only through `BROWSE` can read its
tags. These endpoints take no `include_browse` parameter.

A server checks access before it looks up a column, a tag key or a tag count. A caller
without the required access gets `PERMISSION_DENIED` (403) whatever the column name or
key, so the error does not reveal which columns or tags exist. A request acts only on the
entity it was authorized on: if the name resolves to a different entity before the read or
write (for example after a drop and re-create), the server **must not** apply the request
to that entity. Error messages name the entity and the tag key; they do not include a
stored tag value.

Creating a tag assignment checks these privileges on the entity it attaches to; it creates
no new object in the securable hierarchy. An unknown or unsupported `entity_type` **must**
fail closed with `INVALID_ARGUMENT` (400).

Every endpoint may also return `UNAUTHENTICATED` (401), `INTERNAL` (500) and `UNAVAILABLE`
(503), which the Errors tables below do not repeat. A request that fails with 503 was not
applied and can be retried. Errors use the standard Unity Catalog REST error body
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
tag_key | string | The tag key: 1 to 256 characters, none of `. , - = / :`. | required
tag_value | string | The tag value: at most 256 characters. Omit for a key-only tag. | optional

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
INVALID_ARGUMENT | 400 | A required field is missing, the key or value breaks the rules above, the per-entity or per-table limit would be exceeded, the `entity_type` is unknown or unsupported, or the `entity_name` is malformed.
PERMISSION_DENIED | 403 | The caller lacks the access this call requires; see [Authorization and preconditions](#authorization-and-preconditions).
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
INVALID_ARGUMENT | 400 | The `entity_type` is unknown or unsupported, or the `entity_name` is malformed.
PERMISSION_DENIED | 403 | The caller lacks the access this call requires; see [Authorization and preconditions](#authorization-and-preconditions).
NOT_FOUND | 404 | The entity does not exist, or has no assignment with this key.

### Update Tag Assignment

```text
PATCH /api/2.1/unity-catalog/entity-tag-assignments/{entity_type}/{entity_name}/tags/{tag_key}
```

Updates one assignment's value, and returns the updated assignment with the same fields as
the Create response. Fails with `NOT_FOUND` (404) when the assignment does not exist. The
field mask `update_mask` is a required query parameter, as in the Databricks API.
`tag_value` is the only updatable field today; the mask is kept so that the same client
call works against both Unity Catalog OSS and Databricks.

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
tag_value | string | The new value: at most 256 characters. When it is omitted or `""`, the tag becomes key-only. | optional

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
INVALID_ARGUMENT | 400 | The value breaks the rules above, `update_mask` is missing or names a field that is not updatable, an identity field in the body differs from the path, the `entity_type` is unknown or unsupported, or the `entity_name` is malformed.
PERMISSION_DENIED | 403 | The caller lacks the access this call requires; see [Authorization and preconditions](#authorization-and-preconditions).
NOT_FOUND | 404 | The entity does not exist, or has no assignment with this key.

### Delete Tag Assignment

```text
DELETE /api/2.1/unity-catalog/entity-tag-assignments/{entity_type}/{entity_name}/tags/{tag_key}
```

Deletes one assignment. **Not idempotent**: deleting an absent key fails with `NOT_FOUND`
(404), consistent with the documented SQL `UNSET TAG` behavior
([UNSET TAG](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-unset-tag)).

#### Responses

**200: The assignment was deleted.** The body is an empty JSON object, as in the Databricks
API.

#### Request-Response Samples

Request (no body):

```text
DELETE /api/2.1/unity-catalog/entity-tag-assignments/columns/main.hr.patients.ssn/tags/pii
```

Response:

```json
{}
```

#### Errors

Error Type | HTTP Status | Description
-|-|-
INVALID_ARGUMENT | 400 | The `entity_type` is unknown or unsupported, or the `entity_name` is malformed.
PERMISSION_DENIED | 403 | The caller lacks the access this call requires; see [Authorization and preconditions](#authorization-and-preconditions).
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
INVALID_ARGUMENT | 400 | `max_results` is negative, the `entity_type` is unknown or unsupported, or the `entity_name` is malformed.
PERMISSION_DENIED | 403 | The caller lacks the access this call requires; see [Authorization and preconditions](#authorization-and-preconditions).
NOT_FOUND | 404 | The entity does not exist.

## Compatibility with Databricks Unity Catalog

The API is a subset of the Databricks
[Entity Tag Assignments API](https://docs.databricks.com/api/uc-entity-tag-assignments/v1/entity-tag-assignment):
the paths, verbs, request fields and response fields match it. The intentional differences:

| Difference | Reason |
|---|---|
| Entity types are limited to `catalogs`, `schemas`, `tables`, `columns` and `volumes`. | The Databricks documentation covers tagging on these ([Apply tags](https://docs.databricks.com/aws/en/database-objects/tags)). Functions, registered models and model versions are left to a follow-up; the `entity_type` examples in the Databricks API reference include `model-versions` but no value for functions or registered models. |
| No `source_type` field. | Unity Catalog OSS has a single source of tags. `update_time` and `updated_by` are kept. |

Where the Databricks documentation is silent, this RFC specifies:

- The errors for creating a duplicate key and for getting, updating or deleting an absent
  key over REST (`ALREADY_EXISTS`, `NOT_FOUND`). This is consistent with the documented SQL
  `SET TAG` and `UNSET TAG` semantics
  ([SET TAG](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-set-tag)).
- The value a key-only tag carries: `""`.
- On update, the body's identity fields must equal the path values.
- What an update does when the body has no `tag_value`: here the tag becomes key-only.
- The access that get and list require: here the same as reading the entity's metadata.
- Whether the owner of an entity also needs usage privileges on its parents to write a
  tag (the reference names ownership without them): here the owner needs them, as for any
  other operation on the entity.
- Whether list includes inherited tags: here it returns only the tags set on the entity.
- Whether the 50-tag limit, documented for "a single securable object (table or column)",
  covers other entity types: here it covers every supported entity type.
- What happens to an entity's tags when the entity is deleted: here they are deleted with
  it.
- What happens to a column's tags when the column is renamed: here they follow the column
  when the commit carries a stable column id.
- How `max_results` of zero or below is handled on list: here it is handled as on the other
  list endpoints of this API.
