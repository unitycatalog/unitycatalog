# Docker Compose

To start Unity Catalog in Docker Compose in one command, install the latest
version of [Docker Desktop](https://www.docker.com/products/docker-desktop/) and
run the following from the project's root directory:

```sh
docker compose up -d
```

This starts the Unity Catalog server and UI. You can access the UI at
`http://localhost:3000` and the server at `http://localhost:8080`. Clients like
DuckDB or Spark running on the host machine will be able to interact on those
ports with the containers running Unity Catalog.

To use the Unity Catalog CLI, attach to a shell in the Unity Catalog server
container:

```sh
docker exec -it unitycatalog-server-1 /bin/bash
```

Use the Unity Catalog CLI from the attached shell to interact with the server:

```sh
bin/uc table list --catalog unity --schema default
```

To remove the containers and persistent volumes, `exit` the attached shell and
run the following from the host machine:

```sh
docker compose down --volumes --remove-orphans
```

Refer to the main [Quickstart](quickstart.md) for more examples of how to
interact with the catalog.

## Server image contents

The server image contains the server, the `bin/uc` CLI, their runtime dependencies,
configuration, and sample data. It is not a development image: it does not contain
complete source trees, API specifications, sbt and the build scripts, or the full
dependency cache. Some paths under `clients/` and `target/` are present because the
generated classpath files reference them; do not rely on other build artifacts
being present.

Java 17 is a linked runtime with all JDK modules and their tools, including `javac`
and `keytool`, but without `jmods`, development headers, or JDK sources. To build
applications or create another runtime with `jlink`, use a full JDK in a separate
build stage rather than building on this image.

The server runs as uid 100 and gid 101. Its home is `/home/unitycatalog`. The build
artifacts are read-only by default, and the server has write access under `etc/`
for configuration, logs, the database, and sample data. The container starts the
server with `bin/start-uc-server`, and the server reads its configuration from
`etc/conf/`.

## Configurations

Docker Compose is configured in the `./compose.yaml` file.

The configuration will bind mount `server.properties`, `hibernate.properties`
and `server.log4j2.properties` from `./etc/conf` into the server container. The
UC server can be configured by editing these files on the host. The server reads
them when it starts, so run `docker compose restart server` to apply a change.
The files come from your checkout, so check out the release that matches the
image. Other files in the container's `etc/conf`, such as the signing keys the
server generates, are not on the host. A recreated container generates a new key,
and tokens signed with the old one stop working. To keep tokens valid, mount your
own private key file and set `server.token-signing-private-key-file` to its path
in the container.

Set secrets as environment variables of the `server` service, not in the mounted
`server.properties` or `hibernate.properties`, where they are deprecated (see
[Secrets](./server/configuration.md#secrets)). For example, in `compose.yaml`:

```yaml
services:
  server:
    environment:
      UC_S3_SECRETKEY_0: ${UC_S3_SECRETKEY_0}
      UC_HIBERNATE_CONNECTION_PASSWORD: ${UC_HIBERNATE_CONNECTION_PASSWORD}
```

Compose fills in each `${...}` from your shell or a `.env` file, so the secrets stay
out of `compose.yaml`.

The configuration will also create two named volumes, one for the server's H2
database in `etc/db` and one for its data in `etc/data`. When Compose creates the
server container, Docker copies the image's sample database and data into each
volume that is empty. The volumes persist when the container restarts or is
recreated, for example by `docker compose down` and `docker compose up`, and
`docker compose down --volumes` deletes them.

An earlier version of `compose.yaml` kept the database and data in the container
itself, so they survived `docker compose stop` and `start` but not a recreated
container. Before you run `docker compose up` with this version, copy them out
with `docker compose cp server:/home/unitycatalog/etc/db ./db-backup` and
`docker compose cp server:/home/unitycatalog/etc/data ./data-backup`. To restore
them after `docker compose up`, run `docker compose stop server`, then
`docker compose cp ./db-backup/. server:/home/unitycatalog/etc/db` and
`docker compose cp ./data-backup/. server:/home/unitycatalog/etc/data`, then give
the files back to the server user with
`docker compose run --rm --user root server chown -R 100:101 etc/db etc/data`, and
start the server again with `docker compose start server`.

To move to a newer image, keep the database and upgrade its schema (see
[Upgrading the database schema](./server/upgrades.md)):

```sh
docker compose pull server
docker compose stop server
docker compose run --rm server ./bin/start-uc-server --check-schema
docker compose run --rm server ./bin/start-uc-server --upgrade-schema
docker compose up -d
```

See the [deployment](./server/deployment.md) page for more details on how to
configure other databases like Postgres.
