# Docker Compose

To start Unity Catalog in Docker Compose in one command, install the latest
version of [Docker Desktop](https://www.docker.com/products/docker-desktop/) and
run the following from the project's root directory:

```sh
docker compose up -d
```

Each `docker compose up` builds the server and UI images from your checkout. The
first build takes several minutes, and later ones reuse the layers that didn't
change. If your network reaches Maven only through a mirror, set
`MAVEN_PROXY_URL` to the mirror's URL in your shell or in a `.env` file next to
`compose.yaml`, and Compose passes it to the server build only.
Running `docker compose up` starts the Unity Catalog server and UI. You can access
the UI at `http://localhost:3000` and the server at `http://localhost:8080`.
Clients like DuckDB or Spark running on the host machine will be able to interact
on those ports with the containers running Unity Catalog.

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

The image that `compose.yaml` builds leaves out your checkout's `etc/conf`, so
the secrets you put in its files never end up in the image. Its `etc/conf` is
empty until Compose mounts the configuration files described below. A plain
`docker build .` still copies `etc/conf` into the image, so run it from a checkout
whose configuration files hold no secrets. It leaves out only the files a local
server writes there, `private_key.der`, `public_key.der`, the temporary files it
writes them through, `token.txt`, `key_id.txt` and `certs.json`. A signing key
you configured under another name, such as `etc/conf/private_key.pem` or
`etc/conf/private_key.der.v2`, is still copied.

## Configurations

Docker Compose is configured in the `./compose.yaml` file. It builds the server
image from your checkout on every `docker compose up`, so the server matches the
configuration files it mounts from that checkout. To move to another release,
follow [Upgrading](#upgrading), which also backs up and upgrades the database.

The configuration will bind mount `server.properties`, `hibernate.properties`,
`server.log4j2.properties` and the CLI's `cli.log4j2.properties` from `./etc/conf`
into the server container. The UC server can be configured by editing these files
on the host. The server reads
them when it starts, so run `docker compose restart server` to apply a change.

On Linux Docker Engine, a bind mount keeps the file's owner and mode from the
host, and the server runs as uid 100 and gid 101, so it can't read a mounted file
with mode 0600, or with 0640 when another group owns it. An unreadable `hibernate.properties` stops the
start with `AccessDeniedException`. An unreadable `server.properties` or
`server.log4j2.properties` doesn't: the server logs the error, if it can, and
starts without that file's settings, so with an unreadable `server.properties`
authorization stays disabled. Give configuration files mode 0644. Give a file
that holds a secret, such as a private key, group 101 and mode 0640:

```sh
sudo chgrp 101 private_key.der && chmod 0640 private_key.der
```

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

### What a recreated container keeps

The configuration will also create two named volumes, one for the server's H2
database in `etc/db` and one for its data in `etc/data`. The volumes persist when
the container restarts or is recreated, for example by `docker compose down` and
`docker compose up`, and `docker compose down --volumes` deletes them.

When Compose creates the server container, Docker copies the image's sample
database and data into each volume that is empty. A volume that already holds
files keeps them, so a newer image's sample database, including fixes to it,
reaches only a new volume. To start over from the image's sample data, which
deletes your catalogs, run `docker compose down --volumes` and then
`docker compose up -d`.

Everything else the server writes stays in the container and is lost when the
container is recreated:

- The files the server generates in `etc/conf`, such as the signing keys
  `private_key.der` and `public_key.der`. A recreated container generates a new
  key, and tokens signed with the old one stop working.
- The server log and the audit log in `etc/logs`. Copy them out first if you need
  them, with `docker compose cp server:/home/unitycatalog/etc/logs ./logs-backup`.
  Use a folder that doesn't exist yet, because a copy into an existing folder
  nests inside it.

To keep tokens valid across recreation, copy the key out of the container, give it
the permissions above, and mount it:

```sh
docker compose cp server:/home/unitycatalog/etc/conf/private_key.der ./private_key.der
```

```yaml
services:
  server:
    volumes:
      - type: bind
        source: ./private_key.der
        target: /home/unitycatalog/etc/token-signing-key.der
        read_only: true
```

Then set `server.token-signing-private-key-file=/home/unitycatalog/etc/token-signing-key.der`
in `etc/conf/server.properties`. Release 0.7.0 and earlier don't have this setting.

### Moving from an earlier `compose.yaml`

An earlier version of `compose.yaml` ran the published
`unitycatalog/unitycatalog:latest` image and kept the database and data in the
container itself, so they survived `docker compose stop` and `start` but not a
recreated container. To keep them, run these commands from the project's root
directory before anything recreates the container. They stop the old server
before copying its files, so the copy of the H2 database is consistent, and they
restore the files before the new server starts, so it never runs on the sample
database. They stop at once if `./db-backup` or `./data-backup` already exists, so
an older backup is never mixed with this one; move it away first:

```sh
test ! -e ./db-backup && test ! -e ./data-backup &&
docker compose stop server &&
docker compose cp server:/home/unitycatalog/etc/db/. ./db-backup &&
docker compose cp server:/home/unitycatalog/etc/data/. ./data-backup &&
docker compose cp server:/home/unitycatalog/etc/conf/private_key.der ./private_key.der &&
docker compose create server &&
docker compose cp ./db-backup/. server:/home/unitycatalog/etc/db &&
docker compose cp ./data-backup/. server:/home/unitycatalog/etc/data &&
docker compose run --rm --user root server chown -R 100:101 etc/db etc/data
```

Skip the `private_key.der` copy if you don't keep the key as described above.
The database comes from release 0.7.0 or earlier, and the sample database of
every release up to 0.7.0 differs from the schema this release expects, so
`--check-schema` below stops until you repair it. Follow
[The baseline release](./server/upgrades.md#the-baseline-release) first: a
database from before 0.7.0 needs a 0.7.0 server to run on it once, and then the
repair in [Repairing a database from before 0.7.0](./server/upgrades.md#repairing-a-database-from-before-070).
Then upgrade the schema and start the server:

```sh
docker compose run --rm server ./bin/start-uc-server --check-schema &&
docker compose run --rm server ./bin/start-uc-server --upgrade-schema &&
docker compose start server
```

### Upgrading

To move to a newer release, check out that release, then run the following. It
builds the images, backs up the database and upgrades its schema (see
[Upgrading the database schema](./server/upgrades.md)). Each command runs only if
the one before it succeeded, and the first one stops if `./db-upgrade-backup`
already exists, so move an older backup away first:

```sh
test ! -e ./db-upgrade-backup &&
docker compose build &&
docker compose stop server &&
docker compose cp server:/home/unitycatalog/etc/db/. ./db-upgrade-backup &&
docker compose run --rm server ./bin/start-uc-server --check-schema &&
docker compose run --rm server ./bin/start-uc-server --upgrade-schema &&
docker compose up -d
```

`--check-schema` and `--upgrade-schema` exist from the release after 0.7.0 on. If
`--check-schema` lists differences, fix them before you go on; a database that
0.7.0 or an earlier release set up needs the repair in
[Repairing a database from before 0.7.0](./server/upgrades.md#repairing-a-database-from-before-070).

#### Going back

To go back to the release you upgraded from, restore the backup into the
`unitycatalog_db` volume and give it back to the server's user:

```sh
docker compose stop server &&
docker compose cp ./db-upgrade-backup/. server:/home/unitycatalog/etc/db &&
docker compose run --rm --user root server chown -R 100:101 etc/db
```

Then check out that release and run `docker compose up -d`. This works only when
that release's `compose.yaml` mounts the `unitycatalog_db` volume, which the
releases up to 0.7.0 don't.

See the [deployment](./server/deployment.md) page for more details on how to
configure other databases like Postgres.
