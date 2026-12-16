# Deployment

This guide outlines how to deploy the Unity Catalog server.

To deploy on Kubernetes, see [Deploy with Helm](helm.md).

## Supported databases

The server supports the following databases:

| Database | Supported versions | Tested in CI | Notes |
| --- | --- | --- | --- |
| H2 | 2.2.224 (bundled) | 2.2.224 | Embedded default; one server per database file |
| PostgreSQL | 14 to 18 | 18 (unit, upgrade and Helm chart tests) | The JDBC driver ships with the server; see [Example PostgreSQL Connection](#example-postgresql-connection) |
| MySQL | 8.0, and the 8.4 and 9.7 LTS releases | 8.4 (unit, upgrade and Helm chart tests) | MySQL 8.0 is past its upstream end of life. Innovation releases are not tested. Add the JDBC driver to `jars/classpath`; see [Example MySQL Connection](#example-mysql-connection) |

The supported versions pass the server's test suite and schema upgrade tests, and CI runs the
versions in the "Tested in CI" column; other versions are not tested. Schema upgrades are covered
in [Upgrading the database schema](upgrades.md).

## Deploying using tarball

### Prerequisites

- To generate the tarball, run the following command in the source code:

    ```sh
    build/sbt createTarball
    ```

### Unpacking the tarball

- The tarball generated in the `target` directory can be unpacked using the following command:

    ```sh
    tar -xvf unitycatalog-<version>.tar.gz
    ```

- Unpacking the tarball will create the following directory structure:

    ```console
    unitycatalog-<version>
    ├── bin
    │   ├── start-uc-server
    │   └── uc
    ├── etc
    │   ├── conf
    │   ├── data
    │   ├── db
    │   └── logs
    └── jars
    ```

- The `bin` directory contains the scripts that you can use to start the UC server and run the CLI.
- The `etc` directory contains the configuration, data, database, and logs directories.
- The `jars` directory contains the jar files required to run the UC server.

### Configuring the UC server

- The UC server can be configured by modifying the files in `etc/conf/`. This includes properties related to logging,
    server environment and the s3 configuration. Set secrets, including the database password, in environment
    variables instead; keeping them in these files is deprecated (see [Secrets](./configuration.md#secrets)).
- Setting the server environment to `dev` will use properties located in `etc/conf/hibernate.properties` to configure
    the backend database whereas `test` will spin up an in-memory database.
- The `etc/data/` directory contains the data files that are used by the UC server. This includes the tables and volumes
    that are created.
- If you configure local storage, the server reads and writes it with its own identity; see
    [Local file system storage](./configuration.md#local-file-system-storage) before letting other users write to it.
- The `etc/db/` directory contains the backend database that is used by the UC server. By default
    this is an H2 database file, `h2db.mv.db`. H2 supports one server per file; to run more than one server, use
    PostgreSQL or MySQL. H2's server mode (`AUTO_SERVER=TRUE`, `jdbc:h2:tcp:` or `jdbc:h2:ssl:`) is
    refused at start.
    In a source checkout (where `build/sbt` is present and executable) the launcher builds `etc/db/h2db.mv.db`
    when it is missing and the command line starts the server, whatever database the configuration uses, and
    starts the server even when that build fails.

### Configuring the database

- The backend database can be configured by modifying the `etc/conf/hibernate.properties` file.
- You need to provide the connection details to connect to your database server.
- The server doesn't set up the schema of a new database. Before the first start, run
    `bin/start-uc-server --upgrade-schema` once; see [Upgrading the database schema](upgrades.md).
    In a source checkout, the quickstart's sample database (`etc/db/h2db.mv.db`) is built by
    `build/sbt buildSampleDatabase` or by the first start and needs no `--upgrade-schema`: running it first
    creates an empty database instead.
- With an H2 file database, set the URL as the default file does:
    `jdbc:h2:file:./etc/db/h2db;DB_CLOSE_ON_EXIT=FALSE;DB_CLOSE_DELAY=0`.
    - `DB_CLOSE_ON_EXIT=FALSE` stops H2 from closing the database as soon as the JVM starts to exit. Without it,
      requests still finishing during a graceful shutdown fail.
    - `DB_CLOSE_DELAY=0` closes the database when the server closes its connection pool, after those requests.
      Keep it in the URL: H2 stores the delay in the database file, so a database first opened with the old
      `DB_CLOSE_DELAY=-1` would otherwise keep it and never close.
    - When upgrading, update your own `etc/conf/hibernate.properties`, or the Helm chart's `server.db.overrideConfig`,
      if it still has the old URL ending in `;DB_CLOSE_DELAY=-1`.
- Hibernate and Casbin use one HikariCP pool built from those connection properties, so total
    database connections are capped by `hibernate.hikari.maximumPoolSize` (not Hibernate's pool
    plus a separate Casbin connection). Optional pool settings use `hibernate.hikari.*` keys.
    Autocommit defaults to false so Hibernate can roll back JDBC work. The Casbin JDBC adapter still
    holds one pooled connection for the process lifetime; Casbin enables autocommit on that
    checkout so policy reads do not sit idle-in-transaction.

### Example MySQL Connection

#### Prerequisites

- Install docker.
- Download JDBC driver for [MySQL](https://dev.mysql.com/downloads/connector/j/).

#### Start MySQL server

- In a terminal, navigate to the cloned repository root directory.
- Modify `etc/db/mysql-example.yml` to configure MySQL server. Then start MySQL using Docker:

    ```sh
    docker-compose -f etc/db/mysql-example.yml up -d
    ```

- Unity Catalog compares storage paths exactly, so two paths that differ only in case are
  different locations. PostgreSQL and H2 compare text exactly by default, but MySQL's default
  collation ignores case. Create the database with a binary collation. The example file already does this for `ucdb` when it creates a
  new data volume; for your own server run:

    ```sql
    CREATE DATABASE ucdb CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
    ```

  The server logs a warning at startup if any text column in the database uses a case-insensitive
  collation.

  For an existing database, `ALTER DATABASE ... COLLATE` changes only the default for tables created
  later. Convert each existing table instead, for example
  `ALTER TABLE <table> CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;`.

- Do not run MySQL with `binlog_format=STATEMENT` (`ROW` is the MySQL 8 default; `MIXED` also
  works). Unity Catalog runs several writes at READ COMMITTED, including dropping a table, and
  MySQL rejects them with error 1665 under `STATEMENT`.

- Set `max_allowed_packet` to at least 4M; 64M is recommended, and is the MySQL 8.4 default. A knowledge
  page body may be 1 MiB, and the insert sends the body together with the rest of the row in one packet.
  With the rest of the row, that can exceed a 1M limit (for example 1,049,130 bytes against 1,048,576),
  and the driver fails with `PacketTooBigException`. Check the value with `SELECT @@max_allowed_packet;`
  and set it in `my.cnf` (`max_allowed_packet = 64M`) or with `--max-allowed-packet=64M`.

- Modify the `etc/conf/hibernate.properties` file with your MySQL connection details:

    ```properties
    hibernate.connection.driver_class=com.mysql.cj.jdbc.Driver
    hibernate.connection.url=jdbc:mysql://localhost:3306/ucdb
    hibernate.connection.user=uc_default_user
    hibernate.hikari.maximumPoolSize=20
    hibernate.hikari.minimumIdle=2
    ```

- Set the password in the `UC_HIBERNATE_CONNECTION_PASSWORD` environment variable before you start the server:

    ```sh
    export UC_HIBERNATE_CONNECTION_PASSWORD=uc_default_password
    ```

    Keeping `hibernate.connection.password` in `hibernate.properties` still works but is deprecated: the server logs a
    warning at startup (see [Secrets](configuration.md#secrets)).

- Modify the `jars/classpath` file and add path to your JDBC driver.

### Example PostgreSQL Connection

#### Prerequisites

- Install docker.
- The server ships with the PostgreSQL JDBC driver. Do not add another one to `jars/classpath`.

#### Start PostgreSQL server

- In a terminal, navigate to the cloned repository root directory.
- Modify `etc/db/postgres-example.yml` to configure PostgreSQL server. Then start PostgreSQL using Docker:

    ```sh
    docker-compose -f etc/db/postgres-example.yml up -d
    ```

- Modify the `etc/conf/hibernate.properties` file with your PostgreSQL connection details:

    ```properties
    hibernate.connection.driver_class=org.postgresql.Driver
    hibernate.connection.url=jdbc:postgresql://localhost:5432/ucdb
    hibernate.connection.user=uc_default_user
    hibernate.hikari.maximumPoolSize=20
    hibernate.hikari.minimumIdle=2
    ```

- Set the password in the `UC_HIBERNATE_CONNECTION_PASSWORD` environment variable before you start the server:

    ```sh
    export UC_HIBERNATE_CONNECTION_PASSWORD=uc_default_password
    ```

    Keeping `hibernate.connection.password` in `hibernate.properties` still works but is deprecated: the server logs a
    warning at startup (see [Secrets](configuration.md#secrets)).

### Existing deployments and column type changes

Flyway manages the database schema. See [Upgrading the database schema](upgrades.md).

`uc_properties.property_value` used to be created as `varchar(255)`. Table and view properties
(user `TBLPROPERTIES`, Spark `view.sqlConfig.*`, and any other REST-sent property) can exceed
that. New installs get a wider column from the schema steps. A database created before 0.7.0 keeps
`varchar(255)` until you start a 0.7.0 server on it once, which widens the column; see
[The baseline release](upgrades.md#the-baseline-release).

### Retained Delta commits: upgrade and downgrade

For managed Delta tables, `uc_delta_commits` keeps a backfilled commit's row for the last 100
versions instead of deleting it, so a client retrying an already-published commit is answered from
the recorded file name. Expect up to about 100 rows per managed Delta table, where earlier versions
kept 1 to 10. Rows are only pruned when the table is next backfilled, so an idle table keeps its
rows.

No migration is needed: tables written by earlier versions are read correctly as they are. Earlier
versions, however, misread the retained rows, so:

- **Upgrade every server that shares the database together.** Do not run old and new servers side
  by side. An old server serving a table that a new server has backfilled can reject commits with
  `RESOURCE_EXHAUSTED`, check up to 100 published commit files in storage on a backfill (failing
  if any of them were removed by Delta log cleanup), and omit the newest commit from some
  get-commits responses.
- **Before downgrading**, stop all servers and delete the retained rows. The statements below keep
  only each table's highest backfilled row, which is the layout earlier versions expect.

PostgreSQL and H2:

```sql
DELETE FROM uc_delta_commits
WHERE is_backfilled_latest_commit = true
  AND commit_version < (
    SELECT MAX(c.commit_version) FROM uc_delta_commits c
    WHERE c.table_id = uc_delta_commits.table_id AND c.is_backfilled_latest_commit = true);
```

MySQL:

```sql
DELETE d FROM uc_delta_commits d
JOIN (
  SELECT table_id, MAX(commit_version) AS max_version FROM uc_delta_commits
  WHERE is_backfilled_latest_commit = true GROUP BY table_id
) m ON d.table_id = m.table_id
WHERE d.is_backfilled_latest_commit = true AND d.commit_version < m.max_version;
```
