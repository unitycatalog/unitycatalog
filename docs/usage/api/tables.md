# How to work with Tables using the REST API

Use the `/tables` endpoint to work with tables.

| Method | Description                            | Endpoint                           |
| ------ | -------------------------------------- | ---------------------------------- |
| GET    | Retrieve a list of tables              | /tables                            |
| GET    | Retrieve metadata of a specific table  | /tables/catalog.schema.table       |
| GET    | Check whether a table exists           | /tables/catalog.schema.table/exists |
| POST   | Create a new table                     | /tables                            |
| PATCH  | Update a table or view                 | /tables/catalog.schema.table       |
| DELETE | Remove a table                         | /tables/catalog.schema.table       |

The following sections show how to use each of these methods. Examples are demonstrated using Python and the `requests` library.

<!-- prettier-ignore -->
!!! note "Unity Catalog server"
    The examples assume a local Unity Catalog server running at the default location `http://localhost:8080`. Update the `BASE_URL` if your server is running somewhere else.

## How to list tables

Use the `GET` command at the `/tables` endpoint to retrieve a list of all available tables on the server. You will need to specify the catalog and schema names.

```python
BASE_URL = "http://localhost:8080/api/2.1/unity-catalog"
ENDPOINT = "/tables"
URL = f"{BASE_URL}{ENDPOINT}"

params = {
    "catalog_name": "unity",
    "schema_name": "default"
}

response = requests.get(URL, headers=headers, params=params)
response.json()
```

This will return the 4 pre-loaded tables when running on the default Unity Catalog local server:
• marksheet
• marksheet_uniform
• numbers
• user_countries

## How to get table metadata

To retrieve metadata about a specific table, use the GET command at the `/tables/<full-table-name>` endpoint. The full name means the 3-level namespace reference in the standard Unity Catalog format: `catalog.schema.table`. For example:

```python
BASE_URL = "http://localhost:8080/api/2.1/unity-catalog"
ENDPOINT = "/tables/unity.default.marksheet"
URL = f"{BASE_URL}{ENDPOINT}"

response = requests.get(URL, headers=headers)
response.json()
```

This will return all available metadata for the specified table:

```
{'name': 'marksheet',
 'catalog_name': 'unity',
 'schema_name': 'default',
 'table_type': 'MANAGED',
 'data_source_format': 'DELTA',
 'columns': [{'name': 'id',
   'type_text': 'int',
   'type_json': '{"name":"id","type":"integer","nullable":false,"metadata":{}}',
   'type_name': 'INT',
   'type_precision': 0,
   'type_scale': 0,
   'type_interval_type': None,
   'position': 0,
   'comment': 'ID primary key',
   'nullable': False,
   'partition_index': None},
  {'name': 'name',
   'type_text': 'string',
   'type_json': '{"name":"name","type":"string","nullable":false,"metadata":{}}',
   'type_name': 'STRING',
   'type_precision': 0,
   'type_scale': 0,
   'type_interval_type': None,
   'position': 1,
   'comment': 'Name of the entity',
   'nullable': False,
   'partition_index': None},
  {'name': 'marks',
   'type_text': 'int',
   'type_json': '{"name":"marks","type":"integer","nullable":true,"metadata":{}}',
   ...
```

## How to check whether a table exists

Send a GET request with the three-part table name to check its existence.

```python
import os
import requests

BASE_URL = "http://localhost:8080/api/2.1/unity-catalog"
token = os.environ.get("UC_TOKEN")
headers = {"Authorization": f"Bearer {token}"} if token else {}
response = requests.get(
    f"{BASE_URL}/tables/unity.default.marksheet/exists", headers=headers
)
response.raise_for_status()
print(response.text)
```

```json
{"table_exists":true}
```

The response covers registered tables, views and metric views. It contains `false` for a
missing catalog, schema or table, or a staging-only table. Use three nonempty name parts.
If the initial lookup finds a table, the request accepts its stored name. If the lookup finds
no table, each name part must satisfy current naming rules.

On a secured server, the example sends the bearer token in the `Authorization` header. You can
also send a valid session cookie with `requests.get(url, cookies={"UC_TOKEN": token})`.
With the Python SDK, pass `header_name="Authorization", header_value=f"Bearer {token}"`
or `cookie=f"UC_TOKEN={token}"` when constructing `ApiClient`.

Callers need metadata access or `BROWSE` on the parent catalog. Catalog `BROWSE` applies
without an `include_browse` parameter. Missing credentials return
HTTP 401. If the server accepts the caller’s identity, a valid name that does not exist
returns HTTP 200 with `{"table_exists": false}`. An existing table the caller lacks permission
to see returns HTTP 403. An authenticated caller can distinguish an inaccessible table from a
missing name by the response status. The server can also return HTTP 403 before looking up the name,
for example when the caller’s account is inactive. An invalid name returns HTTP 400. If the
requested name keeps changing during authorization or the authorization provider is unavailable,
the server can return HTTP 503. Retry the request in that case.

## How to create a table

Use the POST command at the `/tables` endpoint to create a new table. You will need to supply a dictionary containing the table, catalog and schema names as well as the Table Type, Data Source Format, and Storage Location.

```python
BASE_URL = "http://localhost:8080/api/2.1/unity-catalog"
ENDPOINT = "/tables"
URL = f"{BASE_URL}{ENDPOINT}"

data = {
    "name": "my_new_table",
    "catalog_name": "unity",
    "schema_name": "default",
    "table_type": "EXTERNAL",
    "data_source_format": "DELTA",
    "storage_location": "file:///Users/user/tmp", # (1)
    "comment": "External table pointing to local directory"
}

headers = {"Content-Type": "application/json"}

response = requests.post(URL, json=data, headers=headers)
response.json()
```

1. Change the path to "s3://my-bucket/..." for s3 tables

This will return:

```
{'name': 'my_new_table',
 'catalog_name': 'unity',
 'schema_name': 'default',
 'table_type': 'EXTERNAL',
 'data_source_format': 'DELTA',
 'columns': [],
 'storage_location': 'file:///Users/user/tmp',
 'comment': 'External sales table pointing to local directory',
 'properties': {},
 'owner': None,
 'created_at': 1745235186765,
 'created_by': None,
 'updated_at': 1745235186765,
 'updated_by': None,
 'table_id': '53b8c66f-01c8-41bc-a762-edbe20aa7813'}
```

## How to update a table or view

Use the `PATCH` command at the `/tables/<full-table-name>` endpoint to partially update a table or
view. Omitted fields keep their stored values, except that a new `view_definition` also clears
`view_dependencies` that are not sent. For example, to replace the definition of a view:

```python
BASE_URL = "http://localhost:8080/api/2.1/unity-catalog"
ENDPOINT = "/tables/unity.default.my_view"
URL = f"{BASE_URL}{ENDPOINT}"

data = {
    "view_definition": "SELECT id FROM unity.default.marksheet",
    "view_dependencies": {
        "dependencies": [{"table": {"table_full_name": "unity.default.marksheet"}}]
    },
}

response = requests.patch(URL, json=data)
response.json()
```

The update keeps the view's ID, owner, creation metadata, and grants. Renames within the same schema
are supported. Changing the comment, properties, or columns of a table that is not a view fails with
`UNIMPLEMENTED`. A metric view needs at least one entry in
`view_dependencies` whenever its definition is set, and a null entry in the list is rejected with
`INVALID_ARGUMENT`.

To update a table or view only if its `updated_at` has not changed since you read it, send the
`updated_at` you read (or `created_at`, if it has no `updated_at`) as `expected_updated_at`. If it
changed, the update fails with `UPDATE_REQUIREMENT_CONFLICT` (409) and changes nothing: read it again
before you retry. A Delta commit that changes no table metadata, such as an append, does not change
`updated_at`.

## How to delete a table

Use the DELETE command at the `/tables/<full-table-name>` endpoint to delete a specific table. The full name is the 3-level namespace reference to your table: `catalog.schema.table`. For example, to delete the table that was just created:

```python
BASE_URL = "http://localhost:8080/api/2.1/unity-catalog"
ENDPOINT = "/tables/unity.default.my_new_table"
URL = f"{BASE_URL}{ENDPOINT}"

response = requests.delete(URL)
```
