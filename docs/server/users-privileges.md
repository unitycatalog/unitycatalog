# Users and Privileges

This page explains how Unity Catalog defines users and privileges.

Here's a quick overview:

- Unity Catalog stores information about users and privileges in a user database.
- Users can authenticate using an external authentication provider (e.g. Google Auth, Okta, etc.)
- After authentication, Unity Catalog will verify authorization to check whether a user has the required privileges to perform the requested action
- Admins can define users and privileges

## Enabling External Authentication

When you enable external authorization on a catalog, Unity Catalog automatically:

- creates an admin account in the user database
- lets `bin/uc-admin-token` print an admin token signed with the server's key
- grants the admin account the metastore admin privileges for the server.

Read the [Auth docs](auth.md) to learn how you can configure authentication and authorization.

## Default User Privileges

When you create a new catalog with external authentication enabled, Unity Catalog automatically creates an admin account. This admin account has full ownership over all catalogs, schemas and assets, as well as the metastore. They can use the admin token to create other users and give them privileges.

**Admins:**

- Use the admin token (printed by `bin/uc-admin-token`) to authenticate
- Have full privileges to access and transform catalogs, schemas and assets
- Can create user accounts

**Users:**

- Use Google Auth to generate authentication tokens
- Have limited privileges, as defined by admins
- Cannot create user accounts

## Creating New Users

Admins can create new users using the Unity Catalog CLI:

```sh
bin/uc --auth_token "$(bin/uc-admin-token)" user create --name "Bobbie Draper" --email bobbie@rocinante
```

This will add a new user to the local Unity Catalog user database.

## Granting User Privileges

An admin can grant users privileges using the Unity Catalog CLI.

For example, to grant a user the `USE CATALOG` privileg:

```sh
bin/uc --auth_token "$(bin/uc-admin-token)" permission create  --securable_type catalog --name unity --privilege 'USE CATALOG' --principal bobbie@rocinante
```

Or to grant the `CREATE CATALOG` privilege:

```sh
bin/uc --auth_token "$(bin/uc-admin-token)" permission create --securable_type metastore --name metastore --privilege "CREATE CATALOG" --principal bobbie@rocinante
```

`READ METADATA` permits full metadata reads and viewing all direct grants. It can be granted on a
metastore, catalog, schema, table (including views), function, volume, registered model, external
location, or storage credential. Metastore, catalog, and schema grants cover descendants. Metastore
and catalog grants need no usage grants. A schema grant needs `USE CATALOG`. A table, function,
volume, or model grant needs both `USE CATALOG` and `USE SCHEMA`. It does not permit data access,
inference, temporary credentials, writes, or permission changes.

## Viewing Grants

`permission get` lists the privileges granted directly on an object. Add `--principal` to list only
one principal's grants:

```sh
bin/uc --auth_token $(cat etc/conf/token.txt) permission get --securable_type catalog --name unity --principal bobbie@rocinante
```

`--principal` takes a user's email, the same way `permission create` does. Grants to groups are not
supported yet. A user with no grants on the object gets an empty list. A principal that names no user
fails with `NOT_FOUND`, and a caller who can only see their own grants gets `PERMISSION_DENIED` for
anyone else.
