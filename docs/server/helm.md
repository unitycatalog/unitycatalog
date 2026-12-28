# Deploy with Helm

Starting with 0.8.0, each Unity Catalog release publishes a Helm chart to Docker Hub with the same version as the
release. Chart version X.Y.Z runs the server image `unitycatalog/unitycatalog:vX.Y.Z` and, with `ui.enabled: true`,
the UI image `unitycatalog/unitycatalog-ui:vX.Y.Z`.

## Prerequisites

- A Kubernetes 1.20 or later cluster
- Helm 3.8 or later, which can install charts from OCI registries

## Install the chart

```sh
helm install unitycatalog oci://registry-1.docker.io/unitycatalog/unitycatalog-chart \
  --version X.Y.Z --namespace unitycatalog --create-namespace
```

Replace `X.Y.Z` with the Unity Catalog release to install.

With the default values, the chart runs one server, which keeps its H2 database on a persistent volume, and no UI. Run
`helm test unitycatalog --namespace unitycatalog` to check that the server and, when enabled, the UI respond. With
authentication on, it checks only the UI, so it needs `ui.enabled: true`.

## Open the API and the UI

```sh
kubectl port-forward --namespace unitycatalog svc/unitycatalog-server 8080:8080
```

The API is then at `http://localhost:8080/api/2.1/unity-catalog`. With authentication on, API calls need a bearer
token; see [Authentication](auth.md).

The UI is off by default; set `ui.enabled: true` to deploy it. By default, the UI forwards API requests to the server,
and in this mode you open it through `kubectl port-forward`:

```sh
kubectl port-forward --namespace unitycatalog svc/unitycatalog-ui 3000:3000
```

The UI is then at `http://localhost:3000`.

To serve the API and the UI on a hostname, enable `ingress` or `httpRoute`. They send `/api` requests to the server and everything
else to the UI. Both need a `host`, and with either one the UI no longer forwards API requests itself. See
[values.httproute.yaml](https://github.com/unitycatalog/unitycatalog/blob/main/helm/values.httproute.yaml) for an
example.

## Use PostgreSQL

The H2 database supports a single server. To run more than one server replica, use PostgreSQL or
[MySQL](#use-mysql). The chart then sets up the schema in the empty database before the server starts, and leaves H2
data on its volume. Store the password in a Secret:

```sh
kubectl create secret generic db-password --namespace unitycatalog --from-literal=password='<password>'
```

Then point the chart at the database, for example in a `values.yaml` file:

```yaml
server:
  deployment:
    replicaCount: 2
  db:
    type: postgresql
    postgresqlConfig:
      host: my-postgres.example.com
      port: 5432
      dbName: ucdb
      username: uc
      passwordSecretName: db-password
      passwordSecretKey: password
```

With authentication on (`auth.enabled: true`), the chart sets `server.authorization.policy-refresh=true` for
PostgreSQL and MySQL, even with one replica. A grant or revoke made through one server must reach every other server
on the same database, and the chart can't see all of them: an autoscaler can add replicas, another release can use the
same database, and a rolling update runs old and new pods together. See
[Multiple server instances](auth.md#multiple-server-instances).

The refresh can slow down some requests. Before a server returns 403 or leaves items out of a list, it checks the
database for new grants, at most once per second by default. Such a request, including a list that returns 200, can
wait up to about a second, plus the time of the query. These waits occupy request workers. If all workers are busy,
unrelated requests can also queue and wait longer. To tune this, set these properties under
`server.config.extraProperties`:

- `server.authorization.policy-refresh-min-probe-interval` (default `PT1S`): the minimum time between these checks. A
  lower value shortens the wait and adds database queries; `PT0S` removes the wait.
- `server.authorization.policy-refresh-interval` (default `PT1M`): how often each server also checks in the background.

If only one server ever uses the database, and the update strategy is the default `Recreate`, you can turn the refresh
off:

```yaml
server:
  config:
    extraProperties:
      server.authorization.policy-refresh: "false"
```

When `server.config.override` is set, the chart leaves out this default, so set
`server.authorization.policy-refresh=true` in the override or under `server.config.extraProperties`.

```sh
helm upgrade --install unitycatalog oci://registry-1.docker.io/unitycatalog/unitycatalog-chart \
  --version X.Y.Z --namespace unitycatalog --values values.yaml
```

## Use MySQL

The server image does not include the MySQL JDBC driver, because it is licensed under the GPL. Put the driver jar
([MySQL Connector/J](https://dev.mysql.com/downloads/connector/j/)) on a volume, point
`server.db.mysqlConfig.driver.volume` at the volume and `server.db.mysqlConfig.driver.subPath` at the jar on it. To
change the driver version, put the new jar on the volume and point `subPath` at it. Every server replica mounts the
volume, and so does the new server during an upgrade, so use a volume that several pods can mount, for example a
PersistentVolumeClaim with access mode `ReadOnlyMany`. The jar is too large for a ConfigMap. If the server cannot load
the driver class `com.mysql.cj.jdbc.Driver`, check that `subPath` names the jar file on the volume.

Create the database with a binary collation, as described in
[Example MySQL Connection](deployment.md#example-mysql-connection), and store the password in a Secret as for
PostgreSQL. Then set:

```yaml
server:
  db:
    type: mysql
    mysqlConfig:
      host: my-mysql.example.com
      port: 3306
      dbName: ucdb
      username: uc
      passwordSecretName: db-password
      passwordSecretKey: password
      driver:
        volume:
          persistentVolumeClaim:
            claimName: mysql-driver
        subPath: mysql-connector-j-8.4.0.jar
```

`server.db.mysqlConfig.extraParams` adds parameters to the JDBC URL, for example `sslMode`. With authentication on,
the chart turns on policy refresh as for PostgreSQL.

## Health checks

The server serves `/livez`, `/readyz` and `/metrics` only when it starts with an observability port. Set
`server.deployment.obsPort` to start it with one, and turn on the readiness probe so a pod receives traffic only
while it can reach its database. The observability port needs server image v0.7.0 or later:

```yaml
server:
  deployment:
    obsPort: 8090
    enableReadinessProbe: true
```

With `obsPort` set, the liveness probe, when turned on, checks `/livez` on the same port.

The endpoints are unauthenticated. See [Observability](observability.md) for restricting access to the port.

## Token signing key

The server signs its tokens with the RSA private key in the Secret named by `server.jwtKeypairSecret.name` (by
default, the server's full name plus `-jwt-key`, for example `unitycatalog-server-jwt-key`). By default
(`server.jwtKeypairSecret.create: true`), the chart generates that Secret on install and keeps it on upgrade. This is
deprecated, and a later release will stop generating the key.

For an existing release, keep its key: set `create: false` and `name` to the Secret the chart generated. A new key makes
every token issued so far fail with 401. For a new install, create the Secret yourself:

```sh
openssl genrsa -out private_key.pem 2048
kubectl create secret generic uc-token-signing-key --namespace unitycatalog --from-file=private_key.pem
```

```yaml
server:
  jwtKeypairSecret:
    create: false
    name: uc-token-signing-key
```

To get an admin token signed with that key, for example to create the first users, run `bin/uc-admin-token` in the
server container:

```sh
kubectl exec --namespace unitycatalog deploy/unitycatalog-server -c server -- bin/uc-admin-token
```

## Upgrade and uninstall

To upgrade, read the release notes, scale the server to 0 replicas (`kubectl scale deployment` with the chart's
deployment name and `--replicas=0`) and back up the database (see
[Backing up the database](upgrades.md#backing-up-the-database)), then run `helm upgrade` with the new `--version` and
the same `--values` file. If you pass any `--values` or `--set`, Helm doesn't keep the values from your earlier
install, so pass the full file each time.

By default, an upgrade stops all server pods before it starts the new ones (`server.deployment.updateStrategy.type:
Recreate`), so the server is unavailable until the new pods are ready. An upgrade with schema steps needs this: the old
pods must not run on the new schema, and the new release's servers refuse an old schema. Setting the type to
`RollingUpdate` keeps the old pods serving during the upgrade, so use it only for an upgrade without schema steps, at
your own risk. In each new pod, the `upgrade-schema` init container runs `bin/start-uc-server --upgrade-schema`, which brings
the database schema up to date before the server starts. If it fails, Kubernetes runs it again; read its log with
`kubectl logs <pod> --namespace unitycatalog -c upgrade-schema` and fix the cause it names. With `--wait`, set a
`--timeout` longer than the schema upgrade takes. See [Upgrading the database schema](upgrades.md).

If the server reaches the database through a proxy in the pod (for example the Cloud SQL Auth Proxy), run the proxy as
a native sidecar in `server.deployment.extraInitContainers`, with `restartPolicy: Always` (Kubernetes 1.29 or later).
A proxy in `server.deployment.extraContainers` starts only after the init containers, so the schema upgrade can't reach
the database.

`helm rollback` after an upgrade starts the old release on the upgraded schema, which the old release must not run on.
To go back, scale the server deployment to 0 and wait for every server pod to stop (an H2 file database is held
open by a running pod). Restore the backup you took before the upgrade, then roll back. For the same reason, don't
use `helm upgrade --atomic`, which rolls back by itself when the upgrade fails.

`helm uninstall unitycatalog --namespace unitycatalog` removes the release. It keeps the chart-created H2 database
PersistentVolumeClaim and token signing key Secret, and a later install with the same release name and
namespace reuses them. Delete both to remove the data.

## Graceful shutdown

During an upgrade or scale-down, Kubernetes sends the server SIGTERM, and the server finishes requests in flight
for up to the [`server.shutdown-timeout`](configuration.md) server property, which you can set under
`server.config.extraProperties`. Kubernetes can keep routing requests to the pod for a few seconds after it starts
terminating. To cover that, set a `preStop` sleep with `server.deployment.lifecycle`, and a
`server.deployment.terminationGracePeriodSeconds` longer than the sleep plus the whole shutdown time that the
`server.shutdown-timeout` entry describes. Both are unset by default.

The following example fits with the default timeout: a 10 second sleep, the 5 second timeout and up to 7 seconds
more for storage cleanup and stopping the HTTP server take 22 seconds, within 30.

```yaml
server:
  deployment:
    lifecycle:
      preStop:
        exec:
          command: ["sleep", "10"]
    terminationGracePeriodSeconds: 30
```

This avoids downtime only when other server pods keep serving, for example on a scale-down. With the default
`Recreate` update strategy, an upgrade stops all server pods first, so the server is unavailable until the new pods are
ready.

## Configuration

Run `helm show readme oci://registry-1.docker.io/unitycatalog/unitycatalog-chart --version X.Y.Z` for the chart README
of the version you install, and `helm show values` with the same arguments for every value. They cover
authentication (`auth.*`), cloud storage credentials, and resources. See [Auth](auth.md) for how
authentication works.
