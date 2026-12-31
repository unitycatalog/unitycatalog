# Unity Catalog CLI

This page shows you how to use the Unity Catalog CLI.

The CLI tool allows users to interact with a Unity Catalog server to create and manage catalogs, schemas, tables across different formats, volumes with unstructured data, functions, ML and AI models, and control catalog server and metastore configuration.

!!! note "Specify token for authenticated access"

    If you have set up authentication, you will need to provide an authentication token when executng all of the following commands on this page.
    For example, in the following section, to run the catalog list command, you would specify:

    ```sh
    bin/uc --auth_token $token catalog list
    ```

    where `$token` is the authentication token provided by an identity provider. For more information on how to support both authentication and authorization, please refer to the [auth](../server/auth.md) documentation.

!!! note "Results of list commands"

    A `list` command returns all the results, requesting as many pages from the server as it takes.
    Without `--max_results`, a `list` command used to return at most 100 results and now returns all of them.
    This applies to every `list` command except `user list` and `group list`, which use `--start_index` and `--count`.
    The server returns at most 100 results per page; when `group list` stops before the last group, it prints the `--start_index` of the next page on stderr.
    `--max_results` limits the total number of results across those pages, and `0` means no limit, the same as leaving it out.
    `--page_token` starts the listing at the page that a `next_page_token` from the REST API points to.

## Credential Management CLI Usage

You can use the Unity Catalog CLI to manage Credentials within your system. The `bin/uc` script
supports various operations such as creating, retrieving, listing, updating and deleting
Credentials.
Before creating a Credential, make sure the server is properly configured to support Credentials.
Please refer to [Deploy for AWS](../server/aws.md) for how to configure server for AWS. 

Let's take a look at each operation.

### Create a Credential

Here's how to create a Credential to access AWS cloud storage (assuming the server is already 
configured according to [Deploy for AWS](../server/aws.md)).

```sh
bin/uc credential create \
  --name <name> # (1) \
  --aws_iam_role_arn arn:aws:iam::987654321:role/UCDbRole-EXAMPLE # (2)
```

1. `name`: The name of the Credential.
2. `aws_iam_role_arn`: The storage accessing IAM role ARN.

This will output:
```console
┌────────────────────┬──────────────────────────────────────────────────────────────────────────────────────────┐
│        KEY         │                                          VALUE                                           │
├────────────────────┼──────────────────────────────────────────────────────────────────────────────────────────┤
│NAME                │my_aws_cred                                                                               │
├────────────────────┼──────────────────────────────────────────────────────────────────────────────────────────┤
│AWS_IAM_ROLE        │{"role_arn":"arn:aws:iam::987654321:role/UCDbRole-EXAMPLE","unity_catalog_iam_arn":"arn:aw│
│                    │s:iam::1234567:role/UCMasterRole-EXAMPLE","external_id":"1862cf4e-5e90-4f96-9125-8ea8928cc│
│                    │405"}                                                                                     │
├────────────────────┼────────────────────────────────────────────────...
```

In the `AWS_IAM_ROLE` of the response, the server notifies the user which master role should the 
storage access role trust in `unity_catalog_iam_arn`, additionally with an `external_id` that the
trust relationship must check. Please refer to [Deploy for AWS](../server/aws.md) on how to properly
configure both roles to make it working.

Here's how to create a Credential for S3-compatible storage, such as MinIO, Ceph or Garage. The server
stores the secret encrypted, so it needs `server.credential-encryption-key` set (see
[Secrets](../server/configuration.md#secrets); to change the key, see
[Rotate the credential encryption key](../server/s3-compatible.md#rotate-the-credential-encryption-key)).
The endpoint of the storage is set on the external location that uses the credential (see
[Create an External Location](#create-an-external-location)). For the full setup, see
[S3-compatible storage](../server/s3-compatible.md).

```sh
bin/uc credential create \
  --name <name> # (1) \
  --s3_access_key_id <access_key_id> # (2) \
  --s3_secret_access_key <secret_access_key> # (3) \
  [--s3_role_arn arn:aws:iam:::role/uc-tables] # (4) \
  [--s3_sts_endpoint https://sts.example.com] # (5)
```

1. `name`: The name of the Credential.
2. `s3_access_key_id`: The access key id of the storage user.
3. `s3_secret_access_key`: The secret access key paired with `s3_access_key_id`. Responses never return it.
4. `s3_role_arn`: _\[Optional\]_ The ARN (or `prn:` role for storage such as Everpure FlashBlade) of the role to
   assume with STS, which makes the server vend short-lived sessions scoped to the requested path. Recommended
   whenever the storage supports STS; storage that ignores the role, such as MinIO, still needs an `arn:`
   value. Without it, clients get only the endpoint unless the server sets
   `server.s3-compatible-storage.static-key-vending` to `static-key`.
5. `s3_sts_endpoint`: _\[Optional\]_ The STS endpoint to assume `s3_role_arn` at, allowed only with
   `s3_role_arn`. Defaults to the endpoint of the external location.

Here's how to store a Google Cloud service account key as a Credential:

```sh
bin/uc credential create \
  --name <name> # (1) \
  --gcp_service_account_key_file /path/to/key.json # (2)
```

1. `name`: The name of the Credential.
2. `gcp_service_account_key_file`: The JSON key file of the service account. Its `client_email`,
   `private_key_id` and `private_key` are sent to the server.

The server stores the `private_key` encrypted, so it needs the key set in the
`UC_SERVER_CREDENTIAL_ENCRYPTION_KEY` environment variable (32 random bytes in base64, such as the
output of `openssl rand -base64 32`); without it the request fails. Use the same key on every server
instance. To change it, see
[Rotate the credential encryption key](../server/s3-compatible.md#rotate-the-credential-encryption-key).
The `private_key` is never returned: `get`
and `list` show only the `email` and `private_key_id`.

An external location that uses a Google Cloud Storage credential must be a `gs://` path. For these
locations the stored key takes precedence over the `gcs.*` server settings. To replace the key,
pass the complete new JSON key file to `credential update`:

```sh
bin/uc credential update --name my_credential --gcp_service_account_key_file /path/to/new-key.json
```

The credential keeps its ID, owner, grants and external locations. You cannot change its type.
Replacing the key also needs `UC_SERVER_CREDENTIAL_ENCRYPTION_KEY`, as creating one does. The server
checks the key file's fields and that the private key parses, but not that Google accepts the key.

When a client asks for access to a path under such a location, the server signs in with the stored
key and returns a short-lived access token limited to that path. The service account needs
`roles/storage.objectViewer` on the bucket to read, and `roles/storage.objectAdmin` to read and
write.

Here's how to store an Azure service principal as a Credential:

```sh
bin/uc credential create \
  --name <name> \
  --azure_directory_id <directory_id> \
  --azure_application_id <application_id> \
  --azure_client_secret <client_secret>
```

- `name`: The name of the Credential.
- `azure_directory_id`: The Microsoft Entra ID directory (tenant) ID of the service principal.
- `azure_application_id`: The Microsoft Entra ID application (client) ID of the service principal.
- `azure_client_secret`: The client secret of the service principal. Responses never return it.

The server stores the `client_secret` encrypted, so it needs the key set in the
`UC_SERVER_CREDENTIAL_ENCRYPTION_KEY` environment variable (32 random bytes in base64, such as the
output of `openssl rand -base64 32`); without it the request fails. Use the same key on every server
instance. To change it, see
[Rotate the credential encryption key](../server/s3-compatible.md#rotate-the-credential-encryption-key).
The `client_secret` is never returned: `get` and `list` show only the `directory_id` and
`application_id`.

An external location that uses an Azure service principal credential must be an
`abfss://<container>@<account>.dfs.core.windows.net/<path>` or
`abfss://<container>@<account>.z<nn>.dfs.storage.azure.net/<path>` path with a lowercase host and no
port, query, or fragment. For these locations the stored service principal takes precedence over the
`adls.*` server settings. To replace a client secret, create a new credential and update each
affected external location's `credential_name` to use it.

When a client asks for access to a path under such a location, the server signs in with the stored
service principal and returns a User Delegation SAS token limited to that path and valid for up to
50 minutes. Creating a table, volume, model, or storage root under such a location, or requesting
credentials for a path under it, requires an `abfss://` path; an `abfs://` path fails with
`INVALID_ARGUMENT`. Assign `Storage Blob Data Reader` for reads or `Storage Blob Data Contributor`
for reads and writes. If that role is scoped only to a container, also assign `Storage Blob
Delegator` at the storage-account scope or above.

Before creating an external location or changing its `credential_name` to an Azure service principal, check the stored URLs of tables, volumes, model versions, and storage roots it will cover. Existing `abfs://` URLs are not rewritten, and their temporary credential requests fail with `INVALID_ARGUMENT` even when the client requests access by object ID. Keep the existing setup until the affected objects can be re-registered or recreated with `abfss://` URLs.

To undo a binding change, restore the prior credential with an account authorized to update the location and use that credential. If you created a new location, deleting it may require `force=true` while objects still use it. Deleting the location removes its grants: static `adls.*` settings can supply credentials for uncovered storage, but callers still need the Unity Catalog privileges required by their request.

### List Credentials

Here's how to list Credentials contained in a Unity Catalog instance.

```sh
bin/uc credential list \
  [--max_results <max_results>] # (1)
```

1. `max_results`: optional flag to set the maximum number of results to return.

### Get details of a Credential

Here's how to retrieve the details of a credential:

```sh
bin/uc credential get \
  --name <name> # (1)
```

1. `name`: The name of the credential.

This should output the same content as [Create a credential](#create-a-credential)

## External Location Management CLI Usage

You can use the Unity Catalog CLI to manage external locations within your system. The `bin/uc` 
script supports various operations such as creating, retrieving, listing, updating and deleting 
external locations. The external location maps storage locations of data entities to the 
credentials, including external and managed tables, volumes etc. 

Let's take a look at each operation.

### Create an External Location

Here's how to create an external location, after having the credential created.

```sh
bin/uc external_location create \
  --name <name> # (1) \
  --url <URL> # (2) \
  --credential_name <credential_name> # (3) \
  [--endpoint <endpoint>] # (4) \
  [--path_style_access true] # (5)
```

1. `name`: The name of the credential.
2. `url`: The URL of the storage location. Example: s3://my-bucket/path
3. `credential_name`: The name of the credential to be associated with.
4. `endpoint`: _\[Optional\]_ The S3 API endpoint of the S3-compatible storage the location is on, as
   `http[s]://host[:port]` without a path, for example `https://minio.example.com:9000`. Required with an
   `s3_compatible_access_key` credential, and refused with any other.
5. `path_style_access`: _\[Optional\]_ Whether requests to the endpoint name the bucket in the path (`true`) rather
   than in the host name (`false`, the default). Allowed only with `endpoint`. Virtual-hosted requests need a bucket
   name that is a host name label: 3 to 63 lowercase letters, digits and hyphens, with no dots.

### List External Location

Here's how to list credentials contained in a Unity Catalog instance.

```sh
bin/uc external_location list \
  [--max_results <max_results>] # (1)
```

1. `max_results`: optional flag to set the maximum number of results to return.

### Get details of an External Location

Here's how to retrieve the details of an External Location:

```sh
bin/uc external_location get \
  --name <name> # (1)
```

1. `name`: The name of the External Location.

### Update an External Location

You can update an existing external location using:

```sh
bin/uc external_location update \
--name <name> \ # (1)
[--new_name <new_name>] \ # (2)
[--url <url>] \ # (3)
[--credential_name <credential_name>] \ # (4)
[--endpoint <endpoint>] \ # (5)
[--path_style_access <true|false>] \ # (6)
[--comment <comment>] \ # (7)
[--force true] # (8)
```

1. `name`: The name of the existing external location.
2. `new_name`: _\[Optional\]_ The new name of the external location.
3. `url`: _\[Optional\]_ The new URL of the external location. Changing it fails while the external location is in
   use, unless the new URL covers the old one. It is in use while a table, volume or registered model is stored under
   it, a catalog or schema keeps its managed storage under it, or a storage cleanup is pending there.
4. `credential_name`: _\[Optional\]_ The name of the credential to be associated with. A location with an endpoint
   can only get another `s3_compatible_access_key` credential, and one without cannot get one: to move a location to
   other storage, delete it and create a new one.
5. `endpoint`: _\[Optional\]_ The new S3 API endpoint, allowed only on a location that has one. Changing it fails
   while the external location is in use, as for `url`.
6. `path_style_access`: _\[Optional\]_ The new addressing style, allowed only on a location that has an endpoint.
   Changing it fails while the external location is in use, as for `url`.
7. `comment`: _\[Optional\]_ The new description of the external location.
8. `force`: _\[Optional\]_ Change the URL, the endpoint or the addressing style even if the external location is in
   use. Whatever is stored under the old URL can no longer get credentials from this external location, and a new
   endpoint or addressing style moves where the data under it is read from.

!!! note "At least one of the optional parameters other than `force` must be specified."

### Delete an External Location

You can delete an existing external location using:

```sh
bin/uc external_location delete \
  --name <name> \ # (1)
  [--force true] # (2)
```

1. `name`: The name of the external location. Deleting it fails while it is in use, as described for `url` above.
2. `force`: _\[Optional\]_ Delete the external location even if it is in use.

## Catalog Management CLI Usage

You can use the Unity Catalog CLI to manage catalogs within your system. The `bin/uc` script supports various operations such as creating, retrieving, listing, updating and deleting catalogs. Let's take a look at each operation.

!!! note "Default local Unity Catalog instance"

    All examples on this page will use the local Unity Catalog instance which comes pre-loaded with a default catalog (`unity`), schema (`default`) and some default assets.

### List Catalogs

Here's how to list catalogs contained in a Unity Catalog instance.

```sh
bin/uc catalog list \
  [--max_results <max_results>] # (1)
```

1. `max_results`: optional flag to set the maximum number of results to return.

This will output:

```console
┌───────┬──────────────┬─────┬────────────────────────────────────┐
│  NAME │   COMMENT    │ ... │                 ID                 │
├───────┼──────────────┼─────┼────────────────────────────────────┤
│unity  │Main catalog  │ ... │f029b870-9468-4f10-badc-630b41e5690d│
└───────┴──────────────┴─────┴────────────────────────────────────┘
```

### Get details of a Catalog

Here's how to retrieve the details of a catalog:

```sh
bin/uc catalog get \
  --name <name> # (1)
```

1. `name`: The name of the catalog.

This should output:

```console
┌──────────────┬────────────────────────────────────────┐
│     KEY      │                 VALUE                  │
├──────────────┼────────────────────────────────────────┤
│NAME          │unity                                   │
├──────────────┼────────────────────────────────────────┤
│COMMENT       │Main catalog                            │
├──────────────┼────────────────────────────────────────┤
│PROPERTIES    │{}                                      │
├──────────────┼────────────────────────────────────────┤
│...           │...                                     │
├──────────────┼────────────────────────────────────────┤
│ID            │f029b870-9468-4f10-badc-630b41e5690d    │
└──────────────┴────────────────────────────────────────┘
```

### Create a Catalog

You can create a new catalog using:

```sh
bin/uc catalog create \
  --name <name> \ # (1)
  [--comment <comment>] \ # (2)
  [--properties <properties>] \ # (3)
  [--storage_root <storage-root>] # (4)
```

1. `name`: The name of the catalog.
2. `comment`: _\[Optional\]_ The description of the catalog.
3. `properties`: _\[Optional\]_ The properties of the catalog in JSON format
   (e.g., `'{"key1": "value1", "key2": "value2"}'`). Make sure to either escape the double quotes(`\"`) inside the
   properties string or just use single quotes(`''`) around the same.
4. `storage_root`: _\[Optional\]_ The storage root of the managed storage. It will be used for
   allocating storage location for its children managed tables and managed volumes etc. For example,
   if it's set as `s3://my-bucket/path` then managed tables will be allocated a storage location
   like `s3://my-bucket/path/__unitystorage/catalogs/{catalog-uuid}/tables/{table-uuid}`.

Here's an example:

```sh
bin/uc catalog create --name my_catalog --comment "My First Catalog" --properties '{"key1": "value1", "key2": "value2"}'
```

### Update a Catalog

You can update an existing catalog using:

```sh
bin/uc catalog update \
--name <name> \ # (1)
[--new_name <new_name>] \ # (2)
[--comment <comment>] \ # (3)
[--properties <properties>] # (4)
```

1. `name`: The name of the existing catalog.
2. `new_name`: _\[Optional\]_ The new name of the catalog.
3. `comment`: _\[Optional\]_ The new description of the catalog.
4. `properties`: _\[Optional\]_ The new properties of the catalog in JSON format
   (e.g., `'{"key1": "value1", "key2": "value2"}'`). Make sure to either escape the double quotes(`\"`) inside the
   properties string or just use single quotes(`''`) around the same.

!!! note "At least one of the optional parameters must be specified."

Here's an example:

```sh
bin/uc catalog update \
  --name my_catalog \
  --new_name my_updated_catalog \
  --comment "Updated Catalog" \
  --properties '{"updated_key": "updated_value"}'
```

### Delete a Catalog

You can delete an existing catalog using:

```sh
bin/uc catalog delete \
  --name <name> # (1)
```

1. `name`: The name of the catalog.

## Schema Management CLI Usage

You can use the Unity Catalog CLI to manage schemas within your catalog. The `bin/uc` script supports various operations such as creating, retrieving, listing, updating and deleting schemas. Let's take a look at each operation.

### List Schemas

You can list schemas within your catalog using:

```sh
bin/uc schema list \
  --catalog <catalog> \ # (1)
  [--max_results <max_results>] # (2)
```

1. `catalog`: The name of the catalog.
2. `max_results`: _\[Optional\]_ The maximum number of results to return.

### Get a Schema

You can retrieve the details of a schema using:

```sh
bin/uc schema get \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of the existing schema. The full name is the concatenation of the catalog name and schema name separated by a dot (e.g., `catalog_name.schema_name`).

### Create a Schema

You can create a new schema stored within a catalog using:

```sh
bin/uc schema create \
  --catalog <catalog> \ # (1)
  --name <name> \ # (2)
  [--comment <comment>] \ # (3)
  [--properties <properties>] # (4)
  [--storage_root <storage-root>] # (5)
```

1. `catalog`: The name of the catalog.
2. `name`: The name of the schema.
3. `comment`: _\[Optional\]_ The description of the schema.
4. `properties`: _\[Optional\]_ The properties of the schema in JSON format
   (e.g., `'{"key1": "value1", "key2": "value2"}'`). Make sure to either escape the double quotes(`\"`) inside the
   properties string or just use single quotes(`''`) around the same.
5. `storage_root`: _\[Optional\]_ The storage root of the managed storage. It will be used for
   allocating storage location for its children managed tables and managed volumes etc. For example,
   if it's set as `s3://my-bucket/path` then managed tables will be allocated a storage location
   like `s3://my-bucket/path/__unitystorage/schemas/{schema-uuid}/tables/{table-uuid}`.

Here's an example:

```sh
bin/uc schema create \
  --catalog my_catalog \
  --name my_schema \
  --comment "My Schema"
  --properties '{"key1": "value1", "key2": "value2"}'
```

### Update a Schema

You can update an existing schema using:

```sh
bin/uc schema update \
  --full_name <full_name> \ # (1)
  [--new_name <new_name>] \ # (2)
  [--comment <comment>] \ # (3)
  [--properties <properties>] # (4)
```

1. `full_name`: The full name of the existing schema. The full name is the concatenation of the catalog name and schema name separated by a dot (e.g., `catalog_name.schema_name`).
2. `new_name`: _\[Optional\]_ The new name of the schema.
3. `comment`: _\[Optional\]_ The new description of the schema.
4. `properties`: _\[Optional\]_ The new properties of the schema in JSON format
   (e.g., `'{"key1": "value1", "key2": "value2"}'`). Make sure to either escape the double quotes(`\"`) inside the
   properties string or just use single quotes(`''`) around the same.

!!! note "At least one of the optional parameters must be specified."

Here's an example:

```sh
bin/uc schema update \
  --full_name my_catalog.my_schema \
  --new_name my_updated_schema \
  --comment "Updated Schema" \
  --properties '{"updated_key": "updated_value"}'
```

### Delete a Schema

You can delete an existing schema using:

```sh
bin/uc schema delete \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of the existing schema. The full name is the concatenation of the catalog name and schema name separated by a dot (e.g., `catalog_name.schema_name`).

## Table Management CLI Usage

You can use the Unity Catalog CLI to manage tables within your schema. The `bin/uc` script supports various operations such as creating, retrieving, listing, updating and deleting tables. Let's take a look at each operation.

You can also read more in the [Tables](./tables/deltalake.md) section.

### List Tables

You can list tables stored in a schema using:

```sh
bin/uc table list \
  --catalog <catalog> \ # (1)
  --schema <schema> \ # (2)
  [--max_results <max_results>] # (3)
```

1. `catalog`: The name of the catalog.
2. `schema`: The name of the schema.
3. `max_results`: _\[Optional\]_ The maximum number of results to return.

### Retrieve Table Information

You can retrieve table information using:

```sh
bin/uc table get \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of an existing table. The full name is the concatenation of the catalog name, schema name and table name separated by dots (e.g., `catalog_name.schema_name.table_name`).

### Create a Table

You can create a table using:

```sh
bin/uc table create \
  --full_name <full_name> \ # (1)
  --columns <columns> \ # (2)
  --storage_location <storage_location> \ # (3)
  [--format <format>] \ # (4)
  [--properties <properties>] # (5)
```

1. `full_name`: The full name of the table, which is a concatenation of the catalog name,
   schema name, and table name separated by dots (e.g., `catalog_name.schema_name.table_name`).
2. `columns`: The columns of the table in SQL-like format `"column_name column_data_type"`.
   Supported data types include `BOOLEAN`, `BYTE`, `SHORT`, `INT`, `LONG`, `FLOAT`, `DOUBLE`, `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ`, `STRING`, `BINARY`, `DECIMAL(p,s)`, `GEOMETRY`, `GEOGRAPHY`. A bare `DECIMAL` means `DECIMAL(10,0)`. See [Geospatial types](#geospatial-types) for `GEOMETRY` and `GEOGRAPHY`. Separate multiple columns with a comma
   (e.g., `"id INT, price DECIMAL(10,2)"`). Each column must be exactly a name followed by a type. A column name
   can contain letters, digits, underscores, and hyphens. Anything else, such as `NOT NULL`, a `COMMENT`, or a nested
   type like `ARRAY<STRING>`, makes the command fail without creating the table.
3. `storage_location`: The storage location associated with the table. It is a mandatory field for `EXTERNAL` tables.
4. `format`: _\[Optional\]_ The format of the data source. Supported values are `DELTA`, `PARQUET`, `ORC`, `JSON`,`CSV`, `AVRO`, and `TEXT`. If not specified the default format is `DELTA`.
   For `DELTA`, the CLI creates a Delta table at the storage location unless one is already there. For any other
   format, it only registers the table, and it neither writes to nor creates the storage location.
5. `properties`: _\[Optional\]_ The properties of the table in JSON format
   (e.g., `'{"key1": "value1", "key2": "value2"}'`). Make sure to either escape the double quotes(`\"`) inside the properties string or just use single quotes(`''`) around the same.
   For non-Delta tables read or written through the Unity Catalog Spark connector, only keys prefixed with `option.`
   become reader and writer options, with the prefix removed (e.g., `'{"option.header": "true"}'` for a CSV file with
   a header row). Other keys, such as a bare `header`, are table properties. This applies to tables created through
   the REST API too. To fix an existing table that uses a bare key as a reader option, delete it with
   `bin/uc table delete` and create it again with the same storage location and the `option.`-prefixed key. Deleting
   an external table does not delete its data files.
   For a new external `DELTA` table, the CLI also writes the properties to the table's Delta log, where engines read
   them. A `delta.*` key must be one Delta Kernel supports, and a `delta.feature.<name>` key set to `supported` enables
   that table feature. `io.unitycatalog.tableId` and `delta.feature.catalogManaged` mark a catalog-managed table and
   cannot be set on an external table. A key that is refused makes the command fail without creating the table. A
   Delta table already at the storage location is only registered, and its Delta log is left unchanged.

Here's an example to create an external DELTA table with columns `id` and `name` in the schema `my_schema` of catalog `my_catalog` with storage location `/path/to/storage`:

```sh
bin/uc table create \
  --full_name my_catalog.my_schema.my_table \
  --columns "id INT, name STRING" \
  --storage_location "/path/to/storage"
```

When running against UC server, the storage location can be a local path(absolute path) or a cloud storage path,
such as an S3 path. For a `DELTA` table, the CLI writes the Delta log itself, which it supports only on S3 (`s3://`,
including S3-compatible storage) and local paths; other cloud schemes, such as `gs://` or `abfss://`, fail. For a
`DELTA` table on S3, the CLI asks the server for temporary credentials for the path before it writes the Delta log
there, so the server must be able to vend them, from the storage credential of an
external location covering the path or from the [server configuration](../server/configuration.md). With
authorization enabled, an external location must cover the path, and the caller needs `CREATE_EXTERNAL_TABLE` (or
ownership) on it. Other formats only register files already at the location, so they need no credentials.

### Geospatial types

`GEOMETRY` and `GEOGRAPHY` columns hold spatial values. Both take an optional coordinate reference system (CRS) of the form `<authority>:<code>`, and `GEOGRAPHY` also takes an optional case-insensitive edge interpolation algorithm
(`spherical`, `vincenty`, `thomas`, `andoyer` or `karney`), either after the CRS (`GEOGRAPHY(EPSG:4326, vincenty)`) or on its own (`GEOGRAPHY(vincenty)`). The defaults are `OGC:CRS84` and `spherical`.

```sh
bin/uc table create \
  --full_name my_catalog.my_schema.places \
  --columns "id INT, location GEOMETRY(OGC:CRS84), area GEOGRAPHY(OGC:CRS84, spherical)" \
  --storage_location "/path/to/storage"
```

The CRS and algorithm are kept in the column's `type_text` and `type_json`. Using these columns from Spark and Delta has these requirements:

- Spark 4.1 or later. Spark 4.0 has no geometry or geography type.
- Delta Lake support for geospatial types is a preview feature that is off by default. Enable it in the Spark session with `spark.databricks.delta.geo.preview.enabled=true`.
- Writing geo values to Parquet files needs Spark 4.2 or later. On Spark 4.1 a geo table can be created and read as a schema, but inserting rows fails.

Additional CLI and server behavior:

- `bin/uc table read` shows a geo value as its well-known binary (WKB) in hex.
- The server accepts Delta's `geometry(<crs>)` and `geography(<crs>, <algorithm>)` type strings, keeps the user-supplied type in `type_json`, and stores `type_text` in canonical form (whitespace trimmed and geography algorithm lowercased).

### Read a Delta Table

You can read a Delta table using:

```sh
bin/uc table read \
  --full_name <full_name> \ # (1)
  [--max_results <max_results>] # (2)
```

1. `full_name`: The full name of the table, which is a concatenation of the catalog name,
   schema name, and table name separated by dots (e.g., `catalog_name.schema_name.table_name`).
2. `max_results`: _\[Optional\]_ The maximum number of rows to return.

### Write Sample Data to a Delta Table

You can write sample data to a Delta table using:

```sh
bin/uc table write \
  --full_name <catalog>.<schema>.<table> # (1)
```

1. `full_name`: The full name of the table, which is a concatenation of the catalog name,
   schema name, and table name separated by dots (e.g., `catalog_name.schema_name.table_name`).

This is an experimental feature and only `BYTE`, `SHORT`, `INT`, `LONG`, `FLOAT`, `DOUBLE` and `STRING` columns are
supported for writing sample data. Writing to a table with any other column type fails.
On a partitioned table, the sample rows are spread over a few generated partition values.

### Delete a Table

You can delete an existing table using:

```sh
bin/uc table delete \
  --full_name <full_name> #(1)
```

1. `full_name`: The full name of the table, which is a concatenation of the catalog name,
   schema name, and table name separated by dots (e.g., `catalog_name.schema_name.table_name`).

## Volume Management CLI Usage

You can use the Unity Catalog CLI to manage volumes within your schema. The `bin/uc` script supports various operations such as creating, retrieving, listing, updating and deleting volumes. Let's take a look at each operation.

You can also read more in the [Volumes](./volumes.md) section.

### List Volumes

You can list all volumes stored in a Unity Catalog schema using:

```sh
bin/uc volume list \
  --catalog <catalog> \ # (1)
  --schema <schema> \ # (2)
  [--max_results <max_results>] # (3)
```

1. `catalog`: The name of the catalog.
2. `schema`: The name of the schema.
3. `max_results`: _\[Optional\]_ The maximum number of results to return.

### Retrieve Volume Information

You can inspect information about your volume using:

```sh
bin/uc volume get \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of the volume, which is a concatenation of the catalog name,
   schema name, and volume name separated by dots (e.g., `catalog_name.schema_name.volume_name`).

### Create a Volume

You can create a new volume using:

```sh
bin/uc volume create \
  --full_name <full_name> \ # (1)
  --storage_location <storage_location> \ # (2)
  [--comment <comment>] # (3)
```

1. `full_name`: The full name of the volume, which is a concatenation of the catalog name,
   schema name, and volume name separated by dots (e.g., `catalog_name.schema_name.volume_name`).
2. `storage_location`: The storage location associated with the volume. When running against UC OSS server,
   the storage location can be a local path(absolute path) or an S3 path. When S3 path is provided, the
   [server configuration](../server/configuration.md) will vend temporary credentials to access the S3 bucket and server properties must be set up accordingly. When running against Databricks Unity Catalog, the storage location for EXTERNAL volume can only be an S3 location which has been configured as an `external location` in your Databricks workspace.
3. `comment`: _\[Optional\]_ The description of the volume.

Here's an example that creates an external volume with full name `my_catalog.my_schema.my_volume` with storage location `/path/to/storage`:

```sh
bin/uc volume create \
  --full_name my_catalog.my_schema.my_volume \
  --storage_location "/path/to/storage"
```

### Update a Volume

You can update an existing volume using:

```sh
bin/uc volume update \
  --full_name <catalog>.<schema>.<volume> \ # (1)
  --new_name <new_name> \ # (2)
  [--comment <comment>] # (3)
```

1. `full_name`: The full name of the volume, which is a concatenation of the catalog name,
   schema name, and volume name separated by dots (e.g., `catalog_name.schema_name.volume_name`).
2. `new_name`: _\[Optional\]_ The new name of the volume.
3. `comment`: _\[Optional\]_ The new description of the volume.

!!! note "At least one of the optional parameters must be specified."

Here's an example:

```sh
bin/uc volume update \
  --full_name my_catalog.my_schema.my_volume \
  --new_name my_updated_volume \
  --comment "Updated Volume"
```

### Read Volume content

Here's how you can access the contens of a volume:

```sh
bin/uc volume read \
  --full_name <catalog>.<schema>.<volume> \ # (1)
  [--path <path>] # (2)
```

1. `full_name`: The full name of the volume, which is a concatenation of the catalog name,
   schema name, and volume name separated by dots (e.g., `catalog_name.schema_name.volume_name`).
2. `path`: _\[Optional\]_ The path relative to the volume root. If no path is provided, the volume root is read. If the final path is a directory, the contents of the directory are listed(`ls`). If the final path is a file, the contents of the file are displayed(`cat`).

### Write Sample Data to a Volume

Here's how you can write sample date to a volume:

```sh
bin/uc volume write \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of the volume, which is a concatenation of the catalog name,
   schema name, and volume name separated by dots (e.g., `catalog_name.schema_name.volume_name`).

This operation will write sample text data to a randomly generated file name(UUID) in the volume. This is an experimental feature.

### Delete a Volume

You can delete an existing volume using:

```sh
bin/uc volume delete \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of the volume, which is a concatenation of the catalog name,
   schema name, and volume name separated by dots (e.g., `catalog_name.schema_name.volume_name`).

## Function Management CLI Usage

You can use the Unity Catalog CLI to manage functions within your schema. The `bin/uc` script supports various operations such as creating, retrieving, listing, updating and deleting function. Let's take a look at each operation.

You can also read more in the [Functions](./functions.md) section.

### List Functions

You can list functions stored in a Unity Catalog schema using:

```sh
bin/uc function list \
  --catalog <catalog> \ # (1)
  --schema <schema> \ # (2)
  [--max_results <max_results>] # (3)
```

1. `catalog`: The name of the catalog.
2. `schema`: The name of the schema.
3. `max_results`: _\[Optional\]_ The maximum number of results to return.

### Retrieve Function Information

You can inspect metadata about your function stored in Unity Catalog using:

```sh
bin/uc function get \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of the function, which is a concatenation of the catalog name,
   schema name, and function name separated by dots (e.g., `catalog_name.schema_name.function_name`).

### Create a Function

You can create a new function using:

```sh
bin/uc function create \
  --full_name <full_name> \ # (1)
  --input_params <input_params> \ # (2)
  --data_type <data_type> \ # (3)
  --def <definition> \ # (4)
  [--comment <comment>] \ # (5)
  [--language <language>] # 6)
```

1. `full_name`: The full name of the function, which is a concatenation of the catalog name, schema name, and function
   name separated by dots (e.g., `catalog_name.schema_name.function_name`).
2. `input_params`: The input parameters to the function in SQL-like format `"param_name param_data_type"`.
   Multiple input parameters should be separated by a comma (e.g., `"param1 INT, param2 STRING"`). They use the
   same type syntax as the `columns` of [table create](#create-a-table), including `DECIMAL(p,s)`. However, the CLI's
   `function call` command currently accepts only `INT`, `DOUBLE`, and `STRING` parameters. Python parameter names
   must be valid Python identifiers, so hyphens are not allowed.
3. `data_type`: The data type of the function. Either a type_name (for e.g. `INT`,`DOUBLE`, `BOOLEAN`, `DATE`), or
   `TABLE_TYPE` if this is a table valued function.
4. `def`: The definition of the function. The definition should be a valid SQL statement or a python routine with the
   function logic and return statement.
5. `comment`: _\[Optional\]_ The description of the function.
6. `language`: _\[Optional\]_ The language of the function. If not specified, the default value is `PYTHON`.

Here's an example that creates a Python function that takes two integer inputs and returns the sum of the inputs:

```sh
bin/uc function create \
  --full_name my_catalog.my_schema.my_function \
  --input_params "param1 INT, param2 INT" \
  --data_type INT \
  --def "return param1 + param2" \
  --comment "Sum Function"
```

### Invoke a Function

You can invoke a function stored in Unity Catalog using:

```sh
bin/uc function call \
  --full_name <catalog>.<schema>.<function_name> \ # (1)
  --input_params <input_params> # (2)
```

1. `full_name`: The full name of the function, which is a concatenation of the catalog name, schema name, and function name separated by dots (e.g., `catalog_name.schema_name.function_name`).
2. `input_params` : The value of input parameters to the function separated by a comma (e.g., `"param1,param2"`).

This is an experimental feature and only supported for Python functions that take in primitive types as input
parameters. It runs the functions using the Python engine script at `etc/data/function/python_engine.py`.
If the function raises an error, the command fails with the Python error message.

Here's an example that invokes a Python sum function that takes two integer inputs:

```sh
bin/uc function call \
  --full_name my_catalog.my_schema.my_function \
  --input_params "1,2"
```

### Delete a Function

You can delete a function using:

```sh
bin/uc function delete \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of the function, which is a concatenation of the catalog name, schema name, and function
   name separated by dots (e.g., `catalog_name.schema_name.function_name`).

## Registered model and model version management

You can use Unity Catalog with MLflow to govern and access your ML and AI models. Read more

Please refer to [MLflow documentation](https://mlflow.org/docs/latest/index.html) to learn how to use MLflow to create,
register, update, use, and delete registered models and model versions.

You can list the registered models in your UC namespace using:

```sh
bin/uc registered_model list \
  --catalog <catalog_name> \ # (1)
  --schema <schema_name> # (2)
```

1. `catalog`: The name of the catalog.
2. `schema`: The name of the schema.

You can list the model versions under a registered model using:

```sh
bin/uc model_version list \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of the model, which is a concatenation of the catalog name, schema name, and model name separated by dots (e.g., `catalog_name.schema_name.model_name`).

You can get the metadata of registered models or model versions using:

```sh
bin/uc registered_model get \
  --full_name <full_name> # (1)
```

1. `full_name`: The full name of the model, which is a concatenation of the catalog name, schema name, and model name separated by dots (e.g., `catalog_name.schema_name.model_name`).

You can update the comment or name of a registered models using:

```sh
bin/uc registered_model update \
  --full_name <full_name> \ # (1)
  --new_name <new_name> \ # (2)
  [--comment <comment>] # (3)
```

1. `full_name`: The full name of the model, which is a concatenation of the catalog name, schema name, and model name separated by dots (e.g., `catalog_name.schema_name.model_name`).
2. `new_name`: _\[Optional\]_ The new name of the volume.
3. `comment`: _\[Optional\]_ The description of the function.

Read more in the [Models](models.md) documentatino.

## CLI Server Configuration

By default, the CLI tool is configured to interact with a local reference server running at `http://localhost:8080`.
The CLI can be configured to talk to Databricks Unity Catalog by one of the following methods:

- Include the following params in CLI commands:
  - `--server <server_url>`: The URL of the Unity Catalog server.
  - `--auth_token <auth_token>`: The PAT(Personal Authorization Token) token obtained from Databricks' Workspace.
- Set the following properties in the CLI configuration file located at `examples/cli/src/main/resources/application.properties`:
  - `server`: The URL of the Unity Catalog server.
  - `auth_token`: The PAT(Personal Authorization Token) token obtained from Databricks' Workspace.

The server URL may include a path, for example `https://gateway.example.com/uc` for a server behind a reverse proxy.
The CLI then sends its requests under that path, such as `https://gateway.example.com/uc/api/2.1/unity-catalog/catalogs`.
The URL may also end in `/api/2.1/unity-catalog` or `/api/1.0/unity-control`, as in `http://localhost:8080/api/2.1/unity-catalog`.
The CLI drops that ending and adds the right API path for each command.

Each parameter can be configured either from the CLI or the configuration file, independently of each other.
The CLI will prioritize the values provided from the CLI over the configuration file.

!!! feedback "Different look for users CLI commands"

    We're trying out a different look for the CLI commands - which do you prefer - the format above this or the format below? Chime in UC GitHub discussion [529](https://github.com/unitycatalog/unitycatalog/discussions/529) and let us know!

## Manage Users

This section outlines the usage of the `bin/uc` script for managing users within UC.
The script supports various operations such as creating, getting, updating, listing, and deleting users.

### Create User

```sh
bin/uc user create [options]
```

_Required Params:_

    -- name: The name of the entity.
    -- email : The email address for the user

_Optional Params:_

    -- server: UC Server to connect to. Default is reference server.
    -- auth_token: PAT token to authorize uc requests.
    -- external_id: The identity provider's id for the user or group
    -- output: To indicate CLI output format preference. Supported values are json and jsonPretty.

### Delete User

```sh
bin/uc user delete [options]
```

When authorization is enabled, the server refuses to delete the metastore owner.

_Required Params:_

    --id The unique id of the user

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.

### Get User

```sh
bin/uc user get [options]
```

_Required Params:_

    --id The unique id of the user

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.

### List Users

```sh
bin/uc user list [options]
```

_Required Params:_

    None

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.
    --filter Query by which the results have to be filtered
    --start_index Specifies the index (starting at 1) of the first result.
    --count Desired number of results per page

### Update User

```sh
bin/uc user update [options]
```

_Required Params:_

    --id The unique id of the user

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.
    --name The name of the entity.
    --external_id The identity provider's id for the user or group
    --email The email address for the user

## Manage Groups

This section outlines the usage of the `bin/uc` script for managing groups within UC.
A group is a named set of users. The script supports creating, getting, updating, listing, and deleting groups,
and adding users to or removing users from a group. Group commands are for the metastore owner.
Group members are identified by user id (see `bin/uc user list`).

### Create Group

```sh
bin/uc group create [options]
```

The group name must not be used by another group, and every member must be an existing user. Otherwise nothing
is created.

_Required Params:_

    --name The name of the entity.

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.
    --external_id The identity provider's id for the user or group
    --members The ids of the users to put in the group, separated by a comma.

### Delete Group

```sh
bin/uc group delete [options]
```

Deletes the group, its memberships, and the privileges granted to it. The users stay.

_Required Params:_

    --id The unique id of the user or group

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.

### Get Group

```sh
bin/uc group get [options]
```

_Required Params:_

    --id The unique id of the user or group

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.

### List Groups

```sh
bin/uc group list [options]
```

_Required Params:_

    None

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.
    --filter Query by which the results have to be filtered, for example: displayName eq "data-eng"
    --start_index Specifies the index (starting at 1) of the first result.
    --count Desired number of results per page, at most 100 for groups

### Update Group

```sh
bin/uc group update [options]
```

Renames the group; the members stay as they are.
The new name must not be used by another group.

_Required Params:_

    --id The unique id of the user or group
    --name The name of the entity.

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.

### Add a Member to a Group

```sh
bin/uc group add-member [options]
```

Adding a user that is already a member changes nothing.

_Required Params:_

    --id The unique id of the user or group
    --member The id of the user to add to or remove from the group.

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.

### Remove a Member from a Group

```sh
bin/uc group remove-member [options]
```

Removing a user that is not a member changes nothing.

_Required Params:_

    --id The unique id of the user or group
    --member The id of the user to add to or remove from the group.

_Optional Params:_

    --server UC Server to connect to. Default is reference server.
    --auth_token PAT token to authorize uc requests.
    --output To indicate CLI output format preference. Supported values are json and jsonPretty.

## Metastore Management CLI Usage

This section outlines the usage of the `bin/uc` script to handle operations related to the metastore of the
UC OSS server.

### Get Metastore Information

Gets information about the metastore hosted by this Unity Catalog service
(currently the service hosts only one metastore)

```sh
bin/uc metastore get
```
