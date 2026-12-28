# S3-compatible storage

This page explains how to set up S3-compatible object storage, such as MinIO, Ceph, Garage, SeaweedFS or
RustFS, with the Unity Catalog server. AWS S3 itself is configured separately: see [Deploy for AWS](aws.md).
Here's a quick overview:

* The server stores the secret of an `s3_compatible_access_key` storage credential encrypted, so it needs a
  credential encryption key.
* An external location points at an `s3://` path and carries the S3 API endpoint of the storage.
* Engines ask the server for temporary credentials for a path, and receive short-lived STS sessions, the
  location's settings, or the credential's key pair, depending on how the credential and the server are
  configured.

# Prerequisites

* Unity Catalog server version \>= 0.8.0
* An S3-compatible storage reachable at its S3 API endpoint, with an access key pair for the server
* `CREATE STORAGE CREDENTIAL` and `CREATE EXTERNAL LOCATION` privileges, or metastore ownership, for the user
  who creates them:

  ```sh
  bin/uc permission create --securable_type metastore --name metastore --principal some_user@some-host --privilege "CREATE STORAGE CREDENTIAL"
  bin/uc permission create --securable_type metastore --name metastore --principal some_user@some-host --privilege "CREATE EXTERNAL LOCATION"
  ```

# Set the credential encryption key

The server encrypts the secret access key of every `s3_compatible_access_key` credential with AES-256-GCM before
it stores it in its database. The key comes from `server.credential-encryption-key`, preferably through the
`UC_SERVER_CREDENTIAL_ENCRYPTION_KEY` environment variable (see [Secrets](configuration.md#secrets)):

```sh
(umask 077; openssl rand -base64 32 > uc-credential-encryption.key)   # once; store it like any other secret
export UC_SERVER_CREDENTIAL_ENCRYPTION_KEY="$(cat uc-credential-encryption.key)"
```

The subshell's `umask 077` creates the file readable only by its owner; make a key file created before it was
protected the same way with `chmod 600 uc-credential-encryption.key`. The server reads the key when it starts, so
start or restart it with the variable set. Outside a [key rotation](#rotate-the-credential-encryption-key), every
server instance that shares the database needs the same key.

The key must be 32 bytes encoded in base64; a malformed one stops the server at startup. Keep each key, as the
current key or as a previous key, for as long as a stored secret uses it. Each stored secret is checked against the
key it was encrypted with, so without that key the server cannot read the secret and fails with
`Cannot read the stored value of storage credential ...`; to change the key, rotate it as below. A credential whose
key is lost can be updated with its key pair again, which stores its secret with the current key. The update
replaces the credential's whole `s3_compatible_access_key` object rather than merging into it, so repeat
`--s3_role_arn` if the credential has one, and `--s3_sts_endpoint` if it has one; a credential without a role must
be updated without `--s3_role_arn`, or it starts using STS:

```sh
bin/uc credential update \
  --name my_s3compat_cred \
  --s3_access_key_id <access_key_id> \
  --s3_secret_access_key <secret_access_key> \
  [--s3_role_arn <arn>] # repeat it only if the credential has one
```

Without a key the server refuses to create an
`s3_compatible_access_key` credential, and it cannot read the secret of an existing one, so it can neither use
the credential for its own storage access nor vend its keys; an `endpoint-only` vend, which reads no secret,
still works.

## Rotate the credential encryption key

`server.credential-encryption-previous-keys` (`UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS`) holds earlier keys,
comma-separated. The server reads a stored secret with whichever key it was encrypted with, and at startup it
re-encrypts every secret stored with a previous key with the current one, logging how many it re-encrypted. It
waits up to two seconds for each row's lock, and tries three times. If another instance holds a lock through all
three attempts, it logs a warning instead, leaves the secrets readable with the previous key, and re-encrypts them
at a later start.

Every instance must run a server version with `server.credential-encryption-previous-keys` before the rotation
starts: an older version has a single key, so it cannot read secrets stored with the new one. After step 3, roll
back to an older version only once step 5 has passed, and give it the new key as
`UC_SERVER_CREDENTIAL_ENCRYPTION_KEY`; until then a secret may still be stored with the old key, which it cannot
read. If step 5 does not pass, keep this version and its previous keys. With the Helm chart, read
[Rotate the key with the Helm chart](#rotate-the-key-with-the-helm-chart) first. Keep every previous key that a stored
secret may still use: the commands below add to the list rather than replace it.
To rotate:

1. Finish step 6 of any earlier rotation first, so that its new key is not overwritten.
   Note which credentials already log
   `Cannot read the stored secret of storage credential '<name>'`. Generate a new key:
   `(umask 077; set -o noclobber; openssl rand -base64 32 > uc-credential-encryption.new.key)`.
2. If more than one server instance shares the database, first add the new key to the previous keys on every
   instance and restart them all, so each one can read secrets stored with it:

    ```sh
    export UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS="$(cat uc-credential-encryption.new.key),${UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS}"
    ```

3. On every instance, make the new key current and move the old key into the previous keys, then restart them:

    ```sh
    export UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS="$(cat uc-credential-encryption.key),${UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS}"
    export UC_SERVER_CREDENTIAL_ENCRYPTION_KEY="$(cat uc-credential-encryption.new.key)"
    ```

   The first instance to restart re-encrypts the stored secrets with the new key. An instance that skipped step 2
   cannot read them until it restarts too.
4. Once no instance runs with the old key as its current key, restart any one instance again with the same two
   variables. An instance that restarted with the step 2 settings during step 3 re-encrypted secrets back
   to the old key. This restart undoes that change and also re-encrypts any secrets written with the old key
   during the rollout. A large count in `Re-encrypted the stored secrets of <n> storage credentials` is expected
   in that case. If the server logs `Could not lock the stored credential values to re-encrypt them after 3 attempts`,
   restart it again. Continue only after a restart without that warning.
5. Remove the old key, and the new key if step 2 added it, from `UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS`.
   Restart every instance. Check for new `Cannot read the stored secret` warnings. Ignore those you noted in step 1.
   If any appear, put the previous keys back, restart, and repeat step 4.
6. Make the new key the one the next rotation starts from. Archive the old key under a name of its own, and keep it
   as long as any database backup taken before step 5 is kept, since such a backup holds secrets encrypted with it:

    ```sh
    mv uc-credential-encryption.key "uc-credential-encryption.retired-$(date -u +%Y%m%dT%H%M%SZ).key"
    mv uc-credential-encryption.new.key uc-credential-encryption.key
    ```

Each previous key must be 32 bytes encoded in base64, and previous keys without a current key stop the server at
startup. A secret encrypted with a key the server has neither as current nor previous fails with an error that names
that key's id. After restoring a database backup taken before step 5, add the archived key with that id to the
previous keys and restart, which re-encrypts its values. To print the id of each key file:

```sh
for f in uc-credential-encryption*.key; do echo "$f $(openssl base64 -d -A -in "$f" | openssl dgst -sha256 -r | cut -c1-8)"; done
```

### Rotate the key with the Helm chart

The steps above apply with these changes. The examples use the release and Secret names of the [Helm](helm.md) page
and the chart's README.

Keep both variables in the Secret that `server.credentialEncryptionKeySecret` names. The chart sets
`UC_SERVER_CREDENTIAL_ENCRYPTION_KEY` from it, so `server.deployment.extraEnv` rejects that name; use `extraEnv` for the
previous keys only:

```yaml
server:
  credentialEncryptionKeySecret:
    name: uc-credential-encryption
  deployment:
    extraEnv:
      - name: UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS
        valueFrom:
          secretKeyRef:
            name: uc-credential-encryption
            key: previousKeys
```

Before step 1, load the current values from the Secret. The first command fails if the key file already exists:

```sh
(umask 077; set -o noclobber; kubectl get secret uc-credential-encryption --namespace unitycatalog \
  -o jsonpath='{.data.encryptionKey}' | base64 -d > uc-credential-encryption.key)
export UC_SERVER_CREDENTIAL_ENCRYPTION_KEY="$(cat uc-credential-encryption.key)"
export UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS="$(kubectl get secret uc-credential-encryption \
  --namespace unitycatalog -o jsonpath='{.data.previousKeys}' | base64 -d)"
```

The `export` commands in the steps change only your shell. After each step that changes the variables, write them to
the Secret; `previousKeys` may be empty:

```sh
kubectl create secret generic uc-credential-encryption --namespace unitycatalog \
  --from-literal=encryptionKey="$UC_SERVER_CREDENTIAL_ENCRYPTION_KEY" \
  --from-literal=previousKeys="$UC_SERVER_CREDENTIAL_ENCRYPTION_PREVIOUS_KEYS" \
  --dry-run=client -o yaml | kubectl apply -f -
```

After the first of these updates, run `helm upgrade` with the values above. Then, wherever a step restarts the server,
restart the Deployment and wait for it to finish. `helm upgrade` alone does not do that: it starts new pods only when
the pod template changes, and a changed Secret does not change it.

```sh
kubectl rollout restart deployment/unitycatalog-server --namespace unitycatalog
kubectl rollout status deployment/unitycatalog-server --namespace unitycatalog
```

If `server.deployment.updateStrategy.type` is `RollingUpdate`, do step 2 even with one replica: a rolling update runs the
old and the new pod together for a while.

# Create a storage credential

Create an `s3_compatible_access_key` credential with the access key pair and a role to assume:

```sh
bin/uc credential create \
  --name my_s3compat_cred \
  --s3_access_key_id <access_key_id> \
  --s3_secret_access_key <secret_access_key> \
  --s3_role_arn <arn>
```

Responses never return the secret access key.

With `--s3_role_arn`, the server vends short-lived STS sessions narrowed to the requested path, so engines never
receive the long-lived key pair: it assumes the role at the storage's STS, signing each request with the
credential's own key pair, and narrows each session by a session policy, when the storage enforces session
policies. Use a role whenever the storage has an STS service. Some storage, such as MinIO and RustFS, ignores the
role: its STS gives the session the key's own permissions, still narrowed by the session policy, but it needs an
ARN-shaped value all the same. Add `--s3_sts_endpoint <url>` only if the storage serves STS somewhere other than
the endpoint of the external location covering the path.

Omit `--s3_role_arn` only for storage without an STS service, such as Garage. Clients then get the location's
settings but no keys by default, or the key pair itself, which is not scoped to the path, when the server sets
`server.s3-compatible-storage.static-key-vending=static-key`: see
[What clients receive](#what-clients-receive) and its warning on that mode.

# Create an external location

Create an external location on the storage, with its S3 API endpoint:

```sh
bin/uc external_location create \
  --name my_s3compat_loc \
  --url s3://my-bucket/path \
  --credential_name my_s3compat_cred \
  --endpoint https://minio.example.com:9000 \
  --path_style_access true
```

* The URL must be an `s3://` path, and the endpoint is required with an `s3_compatible_access_key` credential
  (and refused with any other). It takes the form `http[s]://host[:port]` without a path.
* `path_style_access` says whether requests name the bucket in the path (`true`) rather than in the host name
  (`false`, the default). Virtual-hosted requests put the bucket in the host, so the bucket name must be a host
  name label: 3 to 63 lowercase letters, digits and hyphens, starting and ending with a letter or digit. For any
  other bucket name, set `path_style_access` to `true`.

The location can then back external tables, volumes, and managed storage of catalogs and schemas, just like an
S3 location (see [Deploy for AWS](aws.md#create-catalog-or-schema-with-storage-location)).

# What clients receive

When an engine, such as Spark, reads or writes a path covered by the location, it asks the server for temporary
credentials for that path. What the server vends depends on the credential and the server configuration:

* **With a role on the credential, the recommended setup:** a short-lived STS session from the storage's STS, one
  hour by default. The session gets the role's permissions, or, on storage that ignores the role, such as MinIO
  and RustFS, the key's own, narrowed to the requested path by a session policy. Storage that does not enforce
  session policies does not narrow the session.
* **Without a role, by default (`endpoint-only`):** no keys, only the location's settings: the endpoint, the
  bucket's region, and the addressing style. The engine uses its own keys. The server asks the storage for the
  bucket's region, and uses `us-east-1` if the storage does not report one.
* **Without a role, with `server.s3-compatible-storage.static-key-vending=static-key`:** the credential's key
  pair itself, valid until it is rotated at the storage and not scoped to the requested path. The response's
  `expiration_time`, an hour ahead, is only when clients fetch it again. The setting applies to the server, so
  it selects this mode for every `s3_compatible_access_key` credential without a role.

    !!! warning
        Every client the server vends to, for any path under a location of such a credential, receives the
        credential's long-lived key pair itself, not a session. The key pair reaches everything the storage user
        can reach, not only the requested path or table, so Unity Catalog's per-table and per-path privileges no
        longer limit what those clients can do on the storage. The keys do not expire after an hour: they keep
        working until they are rotated at the storage. Use this mode only for storage without an STS service where
        every client may hold those keys. Otherwise prefer a role, or the default `endpoint-only` with clients' own
        keys.

In every mode the vended credentials carry the endpoint, region and addressing style of the location, so engines
send their requests to the storage instead of AWS S3. The server's own access to the storage, for example for
managed storage cleanup, always gets usable credentials: it assumes the role like a client when the credential
has one, and otherwise uses the key pair, even in `endpoint-only` mode, where clients get no keys.

# Kubernetes

With the [Helm chart](helm.md), the encryption key is passed to the server from a Kubernetes Secret: see the
chart's
[Storage credentials that need an encryption key](https://github.com/unitycatalog/unitycatalog/blob/main/helm/README.md#storage-credentials-that-need-an-encryption-key)
section.
