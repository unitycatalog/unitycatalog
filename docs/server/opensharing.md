# Sharing data with OpenSharing

Unity Catalog can embed the [OpenSharing](https://github.com/OpenSharing-IO/OpenSharing) server
library, so one Unity Catalog server can share the Delta and Iceberg tables and the volumes it
governs. Unity Catalog owns authentication, authorization, table and volume metadata, and storage
credentials. OpenSharing owns shares and what is in them.

Embedded OpenSharing is **off by default**. To turn it on, set the following in
`etc/conf/server.properties`:

```properties
server.authorization=enable
server.opensharing.enabled=true
server.opensharing.public-url=https://sharing.example.com
```

It needs authorization, because each share and recipient is owned by the Unity Catalog user who
creates it. `server.opensharing.public-url` is the address recipients reach the server at, which
their activation links name. The code is part of the server: no extra module or classpath is
needed.

## Provider API

The provider API manages shares, the recipients they are granted to, and the recipients' tokens. It
is OpenSharing's API, hosted by Unity Catalog under the Unity
Catalog base path:

```text
/api/2.1/unity-catalog/opensharing/provider
```

Unity Catalog authenticates the caller like it does for its own API, with the same access tokens,
and decides what the caller may do with Unity Catalog privileges and ownership (see
[Privileges](#privileges)). The requests and responses, and the error bodies, are OpenSharing's: the
wire format follows the version of OpenSharing that the server embeds, and
[OpenSharing's specification](https://github.com/OpenSharing-IO/OpenSharing/tree/main/spec)
describes it. Like the Iceberg REST catalog, it is not part of the Unity Catalog API in
`api/all.yaml`.

| Method and path | What it does | Needs |
| --- | --- | --- |
| `POST /shares` | Creates a share, owned by the caller | `CREATE SHARE` on the metastore |
| `GET /shares` | Lists the shares the caller may read | `USE SHARE` on the metastore, or owning the share |
| `GET /shares/{share}` | Gets a share, and the tables and volumes in it with `include_shared_data=true` | `USE SHARE` on the metastore, or owning the share |
| `PATCH /shares/{share}` | Adds tables and volumes to the share, removes them, and changes its other fields, or transfers its ownership with `ownerId` | Owning the share; a transfer takes the metastore owner |
| `DELETE /shares/{share}` | Deletes the share | Owning the share |
| `GET /shares/{share}/permissions` | Lists the recipients the share is granted to | `USE SHARE` on the metastore, or owning the share |
| `PATCH /shares/{share}/permissions` | Grants the share to a recipient, and revokes it | Owning the share; to grant, also `USE RECIPIENT` on the metastore, or owning the recipient |
| `POST /recipients` | Creates a recipient, owned by the caller | `CREATE RECIPIENT` on the metastore |
| `GET /recipients` | Lists the recipients the caller may read | `USE RECIPIENT` on the metastore, or owning the recipient |
| `GET /recipients/{recipient}` | Gets a recipient | `USE RECIPIENT` on the metastore, or owning the recipient |
| `PATCH /recipients/{recipient}` | Changes a recipient, or transfers its ownership with `ownerId` | Owning the recipient; a transfer takes the metastore owner |
| `DELETE /recipients/{recipient}` | Deletes a recipient and its tokens | Owning the recipient |
| `POST /recipients/{recipient}/rotate-token` | Issues a new token with a new activation link | Owning the recipient |

A request grants a share to one recipient at most. Revoking takes nothing of the recipient, so the
owner of a share can always cut a recipient off. Share and recipient names are not case sensitive.

## Privileges

| Privilege | On | Allows |
| --- | --- | --- |
| `CREATE SHARE` | Metastore | Creating shares |
| `USE SHARE` | Metastore | Listing and reading every share, not only the caller's own |
| `CREATE RECIPIENT` | Metastore | Creating recipients |
| `USE RECIPIENT` | Metastore | Listing and reading every recipient, with its activation link, and granting shares to recipients the caller does not own |

The metastore owner holds all of them. Grant them like any other privilege, with the permissions API or
`bin/uc permission create`.

Putting a table in a share takes the access Unity Catalog asks for before it vends a Delta table's
read credentials: `USE CATALOG` on its catalog, `USE SCHEMA` on its schema and `SELECT` on the table,
or owning them. Only Delta and Iceberg tables with a storage location can be shared. An Iceberg table
takes the same, also where Unity Catalog's own Iceberg REST catalog asks for less, as it does with
`server.authorization.strict-privilege-checks` off. A volume, added with `"type": "VOLUME"`, takes
the same with `READ VOLUME` on the volume in place of `SELECT`.

Reading a recipient returns its activation link until the link has been used, and whoever opens a
link first receives the recipient's token. So `USE RECIPIENT` lets a user act as any recipient that
hasn't activated yet: grant it as carefully as access to the shares themselves.

An owner can't give a share or recipient away, but the metastore owner can transfer it to another
user with `ownerId`, the id of an enabled Unity Catalog user. When the owner of a share or recipient
is deleted, nobody can change or delete it until the metastore owner transfers it to another user.

With `server.authorization.provider=opa`, the policy decides these privileges, and who owns a share
or recipient as Unity Catalog checks it. OpenSharing still goes by the owner it recorded when the
share or recipient was created or last transferred. A user whom only the policy makes an owner can
read it, and is refused with a 403 when changing or deleting it, or granting the share.

## Recipients

Recipients don't use Unity Catalog tokens. Creating a recipient, or rotating its token, returns an
`activationUrl` on `server.opensharing.public-url`. The recipient opens it once, at
`/api/1.0/opensharing/activations/{code}`, and gets a profile file with the endpoint and a bearer
token. Then it reads the tables and volumes of the shares granted to it over the Delta Sharing
protocol, served under:

```text
/api/1.0/opensharing
```

A shared Iceberg table is also served by an Iceberg REST catalog at `/api/1.0/opensharing/iceberg`,
the `icebergEndpoint` of the profile file, where each share is a warehouse and its schemas are
namespaces. It takes the same bearer token, and returns the table's current metadata as Unity
Catalog's own Iceberg REST catalog has it. A client that loads the table with
`X-Iceberg-Access-Delegation: vended-credentials` also gets read-only credentials for the table's
location, and `loadCredentials` gives it new ones before they expire, wherever Unity Catalog vends
temporary credentials (see [Storage credentials](#storage-credentials)). A Delta table with UniForm
metadata is shared as a Delta table.

These routes sit outside Unity Catalog's authentication and authorization, on the same port:
OpenSharing authenticates recipients by their own tokens, and Unity Catalog's tokens are not
accepted there.

A shared table or volume is read with the access of the user who owns its share. Each request for
one table or volume checks that access: when that user loses `SELECT` on the table or `READ VOLUME`
on the volume, or is deleted or disabled, the request finds no such table or volume, and nothing of
it is read or vended. The listings of a share's tables and volumes show what was shared, so they
still name it.

The server keeps activation codes out of its request log and its
[request spans](observability.md#request-tracing), because whoever has a code gets the recipient's
token. A request under `/api/1.0/opensharing` that finds no route may be a misspelled activation link,
so they record only that base path for it. A tracing agent's own spans can still record the full path.

## Storage credentials

OpenSharing reads shared tables and volumes through Unity Catalog's credential vendor, so the cloud
storage a table or volume lives on is configured as it is for the rest of the server. The connector
asks the vendor for read-only credentials for the table's or volume's own storage location, and
refuses a request for any other operation. OpenSharing may suggest how long credentials should
last, but Unity Catalog doesn't vary it: they last the vendor's default, and carry their expiration.

Recipients can read a table or volume only where Unity Catalog vends temporary credentials, which
expire, for its storage. One on a local `file:` path, or on storage that is served with static keys,
can be put in a share and is listed, but the requests that read it fail.

On [S3-compatible storage](s3-compatible.md), that takes an `s3_compatible_access_key` credential
with a `role_arn`, for which Unity Catalog vends short-lived STS sessions. Recipients get them with
the external location's endpoint and path style, and the bucket's region, which Unity Catalog asks
the storage for. A credential without a role would hand out its key pair itself, which doesn't
expire, so a table or volume stored with one can't be read through a share, nor can one whose
location gives clients only its endpoint.

!!! warning
    A session is narrowed to the shared table's or volume's location by a session policy, which
    the storage must enforce (see [What clients receive](s3-compatible.md#what-clients-receive)).
    On storage that doesn't, a recipient gets the role's whole access to the storage, or the key's
    on storage that ignores the role, and so reaches more than the share holds. Share from such
    storage only what that access is limited to.

## Database

OpenSharing's tables are in the database `etc/conf/hibernate.properties` configures. Their names
start with `os_`: `os_shares`, `os_share_properties`, `os_shared_data_objects`,
`os_share_permissions`, `os_recipients` and `os_recipient_tokens`. They have schema steps of their
own, recorded in `os_schema_history`, which `bin/start-uc-server --upgrade-schema` runs only where
`server.opensharing.enabled` is set. So after setting it, run `--upgrade-schema` before starting the
server. A release that changes the tables ships a step like any other (see
[Upgrading the database schema](upgrades.md)).
