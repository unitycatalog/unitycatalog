# Upgrading the database schema

For other upgrade impacts across releases, see [Breaking changes and upgrade notes](breaking-changes.md).

Unity Catalog uses [Flyway](https://flywaydb.org/) to manage the schema of its database. Each
release ships the schema steps it needs, and each step is applied once and recorded in the
`uc_schema_history` table.

Embedded OpenSharing's tables, whose names start with `os_`, have steps of their own, recorded in
the `os_schema_history` table and numbered on their own. They run only where
`server.opensharing.enabled` is set: `--upgrade-schema` and `--check-schema` then go through Unity
Catalog's steps first, then OpenSharing's, and the server checks both when it starts. So sharing can
be turned on at any release, by setting the property and running `--upgrade-schema` again. Turned
off again, its tables stay, and nothing checks or uses them. Where it is enabled, the `os_` prefix
is OpenSharing's, as `uc_` is Unity Catalog's: another table whose name starts with it stops the
upgrade and the start.

Hibernate no longer changes the schema. If your `etc/conf/hibernate.properties` still sets
`hibernate.hbm2ddl.auto` (for example to `update`), the server ignores it and logs a warning. You can delete the
line. It refuses to start when any other Hibernate setting asks for a schema action other than `none`:
`jakarta.persistence.schema-generation.database.action` (or its `javax.` form), or a variant of a schema action
setting such as `hibernate.hbm2ddl.auto.orm`, in `hibernate.properties`, as a JVM system property, or in a
`hibernate.properties` on the classpath. Set it to `none` or remove it.

The server doesn't change the schema of its own tables when it starts. It starts only on a database at the schema
version of its release whose schema history passes Flyway's checks and whose schema is the one its
release's steps build. The schema must be exactly that one, so an index or column that you add to a `uc_*` table yourself stops the start (Hibernate's
update used to tolerate them). Otherwise it refuses to start
and tells you what to do, which is to run `bin/start-uc-server --upgrade-schema` when that brings the database
there. The one exception is an in-memory
database (`server.env=test`, or an in-memory H2 URL such as `jdbc:h2:mem:<name>;DB_CLOSE_DELAY=-1`), which only the
server's own process can reach: the server sets up its schema at start. The server refuses an unnamed in-memory URL
(`jdbc:h2:mem:` or `jdbc:h2:.`), because every connection would get its own empty database.
`--upgrade-schema` on an in-memory database succeeds without doing anything. The server sets it up through its own
connection pool, which needs at least 4 connections for that: with a smaller pool the setup waits for a connection. With authorization enabled, the authorization library runs
`CREATE TABLE IF NOT EXISTS casbin_rule` at every start, so the database user needs the `CREATE` privilege (on
PostgreSQL, on the schema) while authorization is enabled.

Startup also tries to create the [permission lookup index](auth.md#native-policy-storage) if it is
missing. This requires `INDEX` on MySQL and ownership of `casbin_rule` on PostgreSQL. If setup fails,
the server logs a warning and continues. On MySQL, ownership transfers can still block unrelated
grants and revokes until a database administrator creates the index using the SQL in the auth guide.

On PostgreSQL, index creation blocks writes to `casbin_rule` while it runs. This can pause grants
and revokes on running instances during a rolling upgrade. A database administrator can create
the index before the upgrade during a maintenance window.

Three options of `bin/start-uc-server` check and change the schema. None starts the server. They
exit with 0 when they succeed, and with 1 and the reasons when they refuse (see
[Messages](#messages)).

- `--check-schema` tells you whether the schema allows `--upgrade-schema`, and lists the steps it
  would apply. It does not test the database user's privileges or the lock. It changes nothing and takes no lock (it connects as the server does, so SQL that your
  configuration runs on each new connection, such as H2's `INIT` or
  `hibernate.hikari.connectionInitSql`, runs too), so on PostgreSQL and MySQL you can run it with
  the new release while the old servers still run. H2 lets only one process open the database
  file, so on H2 stop the server first.
- `--upgrade-schema` brings the database to the schema version of its release. It sets up an empty
  database (a new install), adopts a database from the baseline release, and applies the steps that
  are not applied yet. If it fails, fix the cause it names
  and run the same command again: it also retries a step that a crash left half done. For an in-memory
  database it does nothing and exits with 0, because the server sets that database up itself.
  In a source checkout, the quickstart's sample database (`etc/db/h2db.mv.db`) is built by
  `build/sbt buildSampleDatabase` or by the first start and needs no `--upgrade-schema`: running it first
  creates an empty database instead.

- `--fix-duplicates` repairs rows that stop a step from adding a unique key (see
  [Steps that add a unique key](#steps-that-add-a-unique-key)). Stop every server first.

## Steps that add a unique key

A schema step can make columns unique together, and lower-case some of them first. Rows that are
already in the database can break such a step, so `--check-schema` and `--upgrade-schema` look for
them before they run any step, and refuse when they find some, changing nothing. `--upgrade-schema`
checks every track (Unity Catalog's, then OpenSharing's where `server.opensharing.enabled` is set)
before it upgrades the first, so a refusal in either track changes neither, and the previous release
can still start to repair what it names. For example, for a database that is at version 40, where the
pending step V41 makes schema names lower-case and unique:

```
Schema: version 40 -> 41 (1 pending step)

  +------+-----------------------------------+----------+
  | Step | What it does                      | Status   |
  +------+-----------------------------------+----------+
  | V41  | lowercase and unique schema names | will run |
  +------+-----------------------------------+----------+

[x] Step V41 would leave existing rows that break a unique key
  +-------------------------------+------------------+---------------+
  | unique key                    | duplicate groups | rows involved |
  +-------------------------------+------------------+---------------+
  | uc_schemas (catalog_id, name) |                1 |             2 |
  +-------------------------------+------------------+---------------+
  uc_schemas (catalog_id, name), first groups:
    name sales (id 0a1b2c3d), sales (id 4e5f6a7b)
  Fix: stop all servers, then run bin/start-uc-server --fix-duplicates

[x] The schema does not allow the upgrade.
```

The output is plain ASCII like this when it does not go to a terminal (a pipe, a file, Kubernetes
logs) or when the environment variable `NO_COLOR` is set. On a terminal it draws the tables with box
characters and colors the marks.

Step V33 is one of these: it lower-cases `uc_users.email` and makes it unique, so two users whose emails
differ only in case (`Bob@x.com` and `bob@x.com`) are a group, and `--fix-duplicates` changes the email of the
row you pick.

A group is the rows that would share one key value. Rows with no value in a key column never
share one. The refusal and `--check-schema` list the first 10 duplicate groups of each key, with
the id of each row. `--check-schema` reads in a transaction that it rolls back, so it can run while servers
of the previous release still run, but a pass is no guarantee while they run: they can still add
duplicates, and `--upgrade-schema` checks again.

`bin/start-uc-server --fix-duplicates` walks the groups one at a time, shows each row, and renames
the row you pick. It reads your answers from standard input. Stop every server first, so that none
writes rows while the command renames them, and on H2 because the running server holds the database
file. It also takes the lock of `--upgrade-schema`, so the two never run together. It only renames: delete a duplicate through the API
after the upgrade. The new value must be valid for the column and not taken by another row of the
same key; where the step lower-cases the column, the value is stored lower-case. Two values that
differ only in case, including non-ASCII letters such as `JOSÉ` and `josé`, are duplicates on every
database.
With `server.opensharing.enabled` set, the command goes through Unity Catalog's track and then
OpenSharing's, and stops at the first track that still has a group left.

With the Helm chart, scale the server deployment to zero, then run the server image once with the
same configuration and Secret mounts as the server and `--fix-duplicates` on an interactive terminal
(or with the answers on standard input), then redeploy.

If the command renamed a user's email, rotate the token signing key before you start the servers. Access
tokens name the user by email, so an unexpired token of the renamed account would act as the account that kept
the address. See [Upgrading](auth.md#upgrading) for how to change the key; every token signed with the old key then
stops working. With Helm, point `server.jwtKeypairSecret.name` at a new Secret with `create: false` (see
[Token signing key](helm.md#token-signing-key)).

Rotating the key covers only the tokens this server signed. Signing in through an identity provider
finds the account by the address in the provider's token, in any case, so it reaches the account that
kept the address. Keep the address on the account of the person who signs in with it.

The objects of the renamed account stay its own: in the same transaction as the rename, the command
moves its old address to the new one in every `owner`, `created_by` and `updated_by` value that has
it exactly, case included, so the account that keeps the address in another case gains none of them.
That includes a staging table not yet committed, which only its creator can commit, and a model
version still pending, which with authorization enabled only its creator can finalize. Before such a
rename it shows the rows that move, a table for each table, and asks `Rename and move these rows?
[y/N]`; any answer but `y` or `Y` changes nothing and goes back to picking a row (or `s` to skip
the group). When two accounts have the
very same address, the server never told them apart, so the values stay with the address while one
of them still has it, and the command says so.

```
$ bin/start-uc-server --fix-duplicates
Group 1 of 1 - uc_schemas (catalog_id, name) - unity

  +---+----------+-------+------------------------+-------------------------+
  | # | id       | name  | comment                | created                 |
  +---+----------+-------+------------------------+-------------------------+
  | 1 | 7c41e0a2 | Sales | made by bob later      | 2026-12-15 02:27:05.406 |
  | 2 | 3f9b12d8 | Sales | made by alice in March | 2026-12-15 02:27:05.352 |
  +---+----------+-------+------------------------+-------------------------+

Change name of which row (1-2), or s to skip: 2

New name: sales/old
  [x] Not valid: <the reason>

New name: finance
  [x] finance is taken in this group's key

New name: Sales_Alice
  [ok] Renamed row 2 (id 3f9b12d8): Sales -> sales_alice
    (stored lowercase: this key lowercases name)

  <the group again, with the new values>

  [ok] Group 1 has no duplicates left.


[ok] No duplicates are left. Next, either:
  * run bin/start-uc-server --upgrade-schema, or
  * redeploy with Helm (its upgrade-schema init container runs it)
```

Run `--upgrade-schema` when no group is left. A group you skip is left as it is (`Group N skipped:
left as it is.`), and the command goes on to the next group. At the end it prints `N group(s) are
left: run this command again to fix them.` and exits with 1. If the input ends before every group
is fixed or skipped, the command stops there and exits with 1. Ctrl-C also stops the command. In
every case the renames already made stay.

### Object names become lower-case and unique

Schema steps V38 to V45 make every object name lower-case and unique, one list per step:

| Names | Unique within |
|---|---|
| catalogs, storage credentials, external locations | the metastore |
| schemas | their catalog |
| tables and views together, volumes, functions, registered models | their schema |

A function and a registered model of one schema may share a name: each is unique among its own
kind. The steps also lower-case the names that a view's dependencies and a staging table record,
which need no key (two staging tables may share a name).

Names that differ only in case (`Orders` and `orders` in one schema) become the same name, so
`--check-schema` and `--upgrade-schema` refuse while they exist, with a message like the one above
that lists each key (`uc_schemas (catalog_id, name)`, `uc_tables (schema_id, name)`, and so on).
Run `--fix-duplicates` to rename rows until one row is left in each group, then run the upgrade again. Names that
differ only in case in different catalogs or schemas are not duplicates, and need no change. After
the upgrade the server stores and returns every name in lower-case, and a request that names an
object in any case finds it. Column names, function parameter names, comments and storage paths
keep their case. `owner`, `created_by` and `updated_by` keep the case they were stored with.

A name that is longer once lower-cased than its column (a few characters, such as `İ`, become two when
lower-cased) cannot be stored, so the upgrade refuses before any step runs and names the column, how many
values and the first one, with what to do about each column. A column is measured as its database counts
it: in UTF-16 units on H2, in code points on PostgreSQL and MySQL. `--fix-duplicates` does not repair it.
Follow the `Fix:` line printed for each column, then run the upgrade again. The previous release cannot
rename every kind of object, which is why the advice differs by column. Servers need to be stopped only
for the SQL changes and for the upgrade itself, not for a rename through the API.

Before `--fix-duplicates` renames a catalog, schema, table, view or function, it lists the views
whose recorded dependencies name that row. It does not rewrite their SQL, and after the upgrade the
old name means the row that keeps it, so recreate those views with the new name. A share that
includes a renamed object still names its old name: remove the object from the share and add it
again under the new name. The shared objects of OpenSharing are checked separately, in
OpenSharing's track: two objects of one share and type whose names differ only in case are
duplicates there, and `--fix-duplicates` asks about them in that track.

## The baseline release

The first baseline release is 0.7.0: schema version 1 is its schema. A database without schema
history is adopted at the version whose schema it matches exactly: version 1, the latest version,
or a version between them; `--check-schema` lists every difference. A database from an earlier
release must be upgraded to 0.7.0 first: start a 0.7.0 server on it once, stop it, then upgrade it
to this release. Some older databases still differ from version 1 in two checks. An H2 database that
release 0.1.0 set up, and the quickstart's sample database of any release up to 0.7.0, can also differ
in four columns; a database that 0.1.0 set up also has an extra index. Repair any differences first
(see [Repairing a database from before 0.7.0](#repairing-a-database-from-before-070)).

### Repairing a database from before 0.7.0

Some older databases keep checks on the function type columns that allow types 0 to 20, even after a
0.7.0 server ran on them. Version 1 allows 0 to 21. For these databases, `--check-schema` and
`--upgrade-schema` list the differences (shown here for H2; the other databases print the checks in
their own syntax):

```console
missing check uc_function_params "TYPE_NAME" BETWEEN 0 AND 21
unexpected check uc_function_params "TYPE_NAME" BETWEEN 0 AND 20
missing check uc_functions "DATA_TYPE" BETWEEN 0 AND 21
unexpected check uc_functions "DATA_TYPE" BETWEEN 0 AND 20
```

To repair the database, stop all servers and back it up. Replace each function type check that
`--check-schema` lists as allowing 0 to 20. The database named the checks itself when it created
them, so first find each listed check's name with the query below, then put it in place of the
`<...>` in the corresponding statements. Skip the queries and statements for any checks that are
not listed. On H2, also repair the name columns and drop the index if needed, as described
[below](#the-name-columns-and-the-index-of-an-older-h2-database). Then run
`bin/start-uc-server --upgrade-schema`.

- H2 (open the database file with the H2 shell while no server runs; the sample database's user
  name and password are both empty). The `SET NOT NULL` statements repair the `name` columns
  described [below](#the-name-columns-and-the-index-of-an-older-h2-database); before you run
  them, check that no row lacks a name, as described there:

    ```sql
    -- <check of uc_functions.data_type>
    SELECT tc.constraint_name FROM information_schema.table_constraints tc JOIN information_schema.check_constraints cc ON cc.constraint_schema = tc.constraint_schema AND cc.constraint_name = tc.constraint_name WHERE tc.table_name = 'UC_FUNCTIONS' AND cc.check_clause = '"DATA_TYPE" BETWEEN 0 AND 20';
    -- <check of uc_function_params.type_name>
    SELECT tc.constraint_name FROM information_schema.table_constraints tc JOIN information_schema.check_constraints cc ON cc.constraint_schema = tc.constraint_schema AND cc.constraint_name = tc.constraint_name WHERE tc.table_name = 'UC_FUNCTION_PARAMS' AND cc.check_clause = '"TYPE_NAME" BETWEEN 0 AND 20';

    ALTER TABLE uc_functions DROP CONSTRAINT "<check of uc_functions.data_type>";
    ALTER TABLE uc_functions ADD CHECK (data_type BETWEEN 0 AND 21);
    ALTER TABLE uc_function_params DROP CONSTRAINT "<check of uc_function_params.type_name>";
    ALTER TABLE uc_function_params ADD CHECK (type_name BETWEEN 0 AND 21);
    ALTER TABLE uc_catalogs ALTER COLUMN name SET NOT NULL;
    ALTER TABLE uc_schemas ALTER COLUMN name SET NOT NULL;
    ALTER TABLE uc_tables ALTER COLUMN name SET NOT NULL;
    ALTER TABLE uc_volumes ALTER COLUMN name SET NOT NULL;
    ```

- PostgreSQL:

    ```sql
    -- <check of uc_functions.data_type>
    SELECT conname FROM pg_constraint WHERE conrelid = 'uc_functions'::regclass AND contype = 'c' AND pg_get_constraintdef(oid) = 'CHECK (((data_type >= 0) AND (data_type <= 20)))';
    -- <check of uc_function_params.type_name>
    SELECT conname FROM pg_constraint WHERE conrelid = 'uc_function_params'::regclass AND contype = 'c' AND pg_get_constraintdef(oid) = 'CHECK (((type_name >= 0) AND (type_name <= 20)))';

    ALTER TABLE uc_functions DROP CONSTRAINT "<check of uc_functions.data_type>", ADD CHECK (data_type BETWEEN 0 AND 21);
    ALTER TABLE uc_function_params DROP CONSTRAINT "<check of uc_function_params.type_name>", ADD CHECK (type_name BETWEEN 0 AND 21);
    ```

- MySQL (in the Unity Catalog database, which `DATABASE()` names):

    ```sql
    -- <check of uc_functions.data_type>
    SELECT tc.constraint_name FROM information_schema.table_constraints tc JOIN information_schema.check_constraints cc ON cc.constraint_schema = tc.constraint_schema AND cc.constraint_name = tc.constraint_name WHERE tc.table_schema = DATABASE() AND tc.table_name = 'uc_functions' AND cc.check_clause = '(`data_type` between 0 and 20)';
    -- <check of uc_function_params.type_name>
    SELECT tc.constraint_name FROM information_schema.table_constraints tc JOIN information_schema.check_constraints cc ON cc.constraint_schema = tc.constraint_schema AND cc.constraint_name = tc.constraint_name WHERE tc.table_schema = DATABASE() AND tc.table_name = 'uc_function_params' AND cc.check_clause = '(`type_name` between 0 and 20)';

    ALTER TABLE uc_functions DROP CHECK `<check of uc_functions.data_type>`, ADD CHECK (data_type BETWEEN 0 AND 21);
    ALTER TABLE uc_function_params DROP CHECK `<check of uc_function_params.type_name>`, ADD CHECK (type_name BETWEEN 0 AND 21);
    ```

#### The name columns and the index of an older H2 database

An H2 database that release 0.1.0 set up, and the quickstart's sample database (`etc/db/h2db.mv.db`)
of every release up to 0.7.0, let the `name` columns of `uc_catalogs`, `uc_schemas`, `uc_tables`
and `uc_volumes` hold NULL, while version 1 does not. Hibernate's update never changed that, so
these differences are listed too, for each of the four tables:

```console
missing column uc_catalogs.name type=character varying size=255 nullable=NO default=null
unexpected column uc_catalogs.name type=character varying size=255 nullable=YES default=null
```

The `SET NOT NULL` statements of the H2 repair make these columns NOT NULL; they change nothing
where a column already is NOT NULL. A statement fails if a row of its table has no name, so before
the repair, list such rows:

```sql
SELECT 'uc_catalogs', id FROM uc_catalogs WHERE name IS NULL
UNION ALL SELECT 'uc_schemas', id FROM uc_schemas WHERE name IS NULL
UNION ALL SELECT 'uc_tables', id FROM uc_tables WHERE name IS NULL
UNION ALL SELECT 'uc_volumes', id FROM uc_volumes WHERE name IS NULL;
```

Unity Catalog does not create such a row, so this normally returns nothing. For each row it returns,
give the row a name that no other row under the same parent has, for example
`UPDATE uc_tables SET name = 'restored_1' WHERE id = '<id>';`. H2 commits each statement of the
repair on its own, so if a `SET NOT NULL` statement failed anyway, the statements before it have
already run: name the rows, then run the failed statement and the ones after it again, not the
whole block.

A database that release 0.1.0 set up, such as that release's sample database, also has an index that
later releases do not have:

```console
unexpected index uc_tables.idx_updated_at unique=false column=updated_at#1
```

Only if `--check-schema` lists this line, drop the index too, before you run
`bin/start-uc-server --upgrade-schema`:

```sql
DROP INDEX idx_updated_at;
```

H2 gives each index of a schema its own name, so the line above means that `idx_updated_at` is this
index of `uc_tables`. Where the line is not listed, an index of that name may belong to another
application's table, so leave it.

## Upgrading to a new release

Run the commands with the new release. On PostgreSQL and MySQL, you can also run step 3 before you
stop the servers, to find out early whether the schema allows the upgrade.

1. Stop all servers.
2. Back up the database (see [Backing up the database](#backing-up-the-database)).
3. Check that the schema allows the upgrade:

    ```sh
    bin/start-uc-server --check-schema
    ```

    If it exits with 1, fix what it lists before you go on.

4. Upgrade the schema:

    ```sh
    bin/start-uc-server --upgrade-schema
    ```

    It applies the pending steps and logs what it applied.

5. Start the new release:

    ```sh
    bin/start-uc-server
    ```

With the Helm chart, an init container in each server pod runs `--upgrade-schema`; see
[Deploy with Helm](helm.md#upgrade-and-uninstall).

On PostgreSQL and MySQL, `--upgrade-schema` takes a lock, so when several run at the same time, one
applies the steps and the others wait for it. It holds that lock on one database session for the
whole run, so connect to the database directly or through a pooler in session mode, not in
transaction mode (PgBouncer's `pool_mode = transaction`): there the lock can be released on
another session, and the command fails.
On MySQL the lock is a named lock (`GET_LOCK`), which Group Replication in multi-primary mode does
not share between primaries: there, run `--upgrade-schema` on one host only.

A step waits for locks that other sessions hold on its table, for example an open transaction of
a reporting tool. If `--upgrade-schema` stays at a step for long, look for such sessions and end
them: `SELECT pid, state, query FROM pg_stat_activity WHERE datname = current_database()` on
PostgreSQL, `SHOW PROCESSLIST` on MySQL.

### Credentials as text

Schema step V4 widens `uc_credentials.credential` from `tinytext` to `mediumtext` on MySQL, and
changes nothing on H2. On PostgreSQL it stores each credential as text instead of a large object,
read as UTF-8, so a database whose encoding cannot hold a stored credential's characters fails the
step.

Step V4 reads every credential's large object, so `--upgrade-schema` must connect as a user that
can read them: their owner, or a user granted `SELECT` on each of them
(`GRANT SELECT ON LARGE OBJECT <oid> TO <user>`). It connects as `hibernate.connection.username`,
or `hibernate.connection.user` when that is not set. Step V4 fails, and leaves `uc_credentials` as
it was, in two cases; steps before it that succeeded stay applied:

- The user cannot read a large object: grant `SELECT` on it, or run `--upgrade-schema` as the
  owner, then run it again.
- A large object is missing: restore it, or restore the backup, then run `--upgrade-schema` again.

The large objects stay in the database afterwards, holding the credentials as the earlier release
stored them, including earlier versions of updated ones: remove them with `vacuumlo -v ucdb`.
`vacuumlo` removes every large object that no column references, not only the credentials' ones, so
run it only when the database holds nothing but Unity Catalog, and check first with
`vacuumlo -n -v ucdb`. On PostgreSQL a release from before schema step V4 cannot read the converted
column, so going back to it needs the backup.

### View definitions, column type texts and function definitions as text

On PostgreSQL, schema steps V17 to V19 store `uc_tables.view_definition`, `uc_columns.type_text`
and `uc_functions.routine_definition` as text instead of large objects, the way step V4 stores
credentials. A server then reads them with the rows instead of fetching each large object, which
made listing tables with many columns slow. The steps change nothing on H2 and MySQL. Afterwards,
as for credentials after step V4, a database user with `SELECT` on these tables can read the
values: large object privileges no longer apply to them.

Each step rewrites its whole table and holds an `ACCESS EXCLUSIVE` lock on it until the step
commits. The steps read the large objects as step V4 does, so `--upgrade-schema` must connect as a
user that can read every large object these three columns reference, and the steps fail and recover
the same way (see [Credentials as text](#credentials-as-text)). Their large objects also stay in
the database afterwards. Remove them with `vacuumlo` only when the database holds nothing but Unity
Catalog, and check first with `vacuumlo -n -v ucdb`, as for step V4.

## Backing up the database

Take the backup with all servers stopped, so that it holds no half-written change. The examples use
the database `ucdb`.

- PostgreSQL: `pg_dump -Fc -d ucdb -f uc-backup.dump`. To restore it, create an empty database and
  run `pg_restore -d ucdb uc-backup.dump`.
- MySQL: `mysqldump --single-transaction --databases ucdb > uc-backup.sql`. To restore it, drop the
  database and run `mysql < uc-backup.sql`.
- H2: copy the database file, `etc/db/h2db.mv.db` with the default
  `hibernate.connection.url`. To restore it, copy it back.
- A managed database (for example Amazon RDS or Cloud SQL): a snapshot of the instance works too.

## Going back to the baseline release

To go back, stop the new release's servers and restore the backup you took before the upgrade.

Do not start the baseline release on the upgraded database as it is: its Hibernate setting
`hibernate.hbm2ddl.auto=update` changes column types back (it narrows the column that step 2
widened) while the schema history still records the steps. On PostgreSQL it also cannot read the
columns that schema steps V4 and V17 to V19 stored as text (see
[Credentials as text](#credentials-as-text) and
[View definitions, column type texts and function definitions as text](#view-definitions-column-type-texts-and-function-definitions-as-text)),
so restore the backup.

## Messages

Messages that the server prints when it refuses to start, and that `--check-schema` and
`--upgrade-schema` print when they refuse, and what to do.

`The database has no Unity Catalog schema yet. Set it up with bin/start-uc-server --upgrade-schema, then start the server.`
: The server refuses to start on a database without Unity Catalog tables, such as a new one. Run
  `bin/start-uc-server --upgrade-schema` with this release, then start the server.

`The database has no OpenSharing schema yet (server.opensharing.enabled needs it). Set it up with bin/start-uc-server --upgrade-schema, then start the server.`
: `server.opensharing.enabled` is set, but `--upgrade-schema` has not run since. Run it with the
  same `server.properties` as the server, then start the server. `--check-schema` exits with 0 on
  such a database, since `--upgrade-schema` would set it up.

  With `server.opensharing.enabled` set, `--check-schema` and `--upgrade-schema` print
  `Unity Catalog's schema:` and then `OpenSharing's schema:`, each followed by that track's
  messages, so the messages below can be about either. `--check-schema` reports both tracks.
  `--upgrade-schema` stops at the first one it can't bring up to date.

`The database's <track> schema is at version <n>, and this release needs version <m>. Stop every server of the previous release, run bin/start-uc-server --upgrade-schema with this release, then start the server.`
: The server refuses to start on a database that is not at its release's schema version, for Unity
  Catalog's or OpenSharing's steps: `none` for a database without schema history, such as one from
  the baseline release. Follow [Upgrading to a new release](#upgrading-to-a-new-release). When the
  database has the track's tables but not its schema history, the message adds that
  `--check-schema` shows what the upgrade would do with them: an `os_*` table of another
  application, for instance, is listed there.

  After a failed `--upgrade-schema`, fix the cause it printed and run it again. Do not edit
  `uc_schema_history` or `os_schema_history` by hand.

`The database schema is neither the schema of version <n-1> nor that of version <n>, so schema step <n> can't run. It differs from version <v> in:`
: Followed by one line per difference (`missing ...` or `unexpected ...`). Repair the differences or
  restore the backup, then run `bin/start-uc-server --upgrade-schema` again. `--check-schema` prints
  the same message. Some databases from before 0.7.0 show the differences that
  [Repairing a database from before 0.7.0](#repairing-a-database-from-before-070) repairs. A database
  from before 0.7.0 must also be started once on a 0.7.0 server first. Other differences come from
  changes made outside Unity Catalog's steps: undo them.

`Step V<n> would leave existing rows that break a unique key`
: Followed by a table with one row per key: the table, its columns, and how many groups and rows
  share a key value. Nothing was changed. See [Steps that add a unique key](#steps-that-add-a-unique-key):
  stop every server, run `bin/start-uc-server --fix-duplicates`, then run the command again.

`Existing values would be too long for their column once lower-cased`
: Followed by one line per column: the table and column, its width, how many values are too long and the
  first one, then a `Fix:` line that says what to do for that column. Nothing was changed. Follow each
  `Fix:` line, stopping every server only for SQL changes and for the upgrade, then run the command
  again. See [Steps that add a unique key](#steps-that-add-a-unique-key).

`Schema step <n> creates a table, index or constraint named <name>, but the <object> <name> ... already has that name`
: An object that is not the track's (Unity Catalog's or OpenSharing's) holds a name that the step needs, in a namespace that the
  database shares between tables: on H2 the index names and the constraint names of a schema, and
  the names of its tables, views and synonyms; on PostgreSQL the names of a schema's tables
  (also partitioned ones), views, sequences and indexes, and its types (for a table's name); on MySQL
  the foreign key and `CHECK` constraint names of a database, and the names of its tables
  and views.
  A view, a sequence or an index on a table that is not one of the running track's never counts
  as the track's, even when its name starts with `uc_` or `os_`: during an OpenSharing step, Unity
  Catalog's own `uc_*` tables are not the track's either. The step did not run. Rename that object,
  then run the command again. When the object is not on a `uc_*` or `os_*` table, giving Unity
  Catalog a schema of its own works too, and the message says so.

`Schema step <n> creates the constraint <name> on table <table>, which already has a constraint of that name`
: A `uc_*` table already has a constraint with the name that step `<n>` creates (for example, after
  a manual repair reused that name). The step did not run. Rename the existing constraint, or
  restore the backup, then run the command again.

`Schema step <n> drops the constraint <name>, but the database has no constraint of that name`
: The step drops a constraint by name, and the name is gone, for instance because it was renamed
  although the constraint's definition is unchanged. The step did not run. Restore the name, or
  restore the backup, then run the command again.

`Expected exactly one CHECK constraint matching <clause> on <table>, found <names>`
: A step that drops a replaced range `CHECK` constraint found either none or more than one matching
  constraint on `<table>`. The step did not run. If none was found, restore the missing `CHECK`
  constraint; if several were found, drop the duplicate(s) so only one remains (or restore the
  backup), then run `--upgrade-schema` again.

`unexpected check <table> <clause> not enforced`
: On MySQL, a `CHECK` constraint on `<table>` is marked `NOT ENFORCED`. Unity Catalog requires its
  `CHECK` constraints to be enforced so an upgrade cannot drop an enforced constraint while leaving
  only a disabled one. Re-enable it with `ALTER TABLE <table> ALTER CHECK <name> ENFORCED` (or drop
  the disabled duplicate and restore the enforced constraint), then run `--upgrade-schema` again.

`The database schema differs from the schema of version <m>:`
: Followed by the differences, as above. The schema history records this release's last version,
  but the schema is not the one this release's steps build: something changed it outside the steps.
  Undo those changes or restore the backup, then run the command again. The server prints this
  message too, and doesn't start until the schema matches. A `missing index` line can
  end with a note that another table's index already has that name: on PostgreSQL and H2, index
  names are unique within a schema, so the step skipped Unity Catalog's index but is recorded as
  applied. Renaming the other index and running the command again does not create it; follow the
  note: restore the backup (on a new install, drop the `uc_*` tables and `uc_schema_history`, or
  for an OpenSharing step the `os_*` tables and `os_schema_history`), then rename the other index
  and run the command again. When the other index is not on a `uc_*` or `os_*` table, the note
  also offers giving Unity Catalog its own schema instead.

`The database is in memory: the server sets it up itself when it starts, so there is nothing to upgrade.`
: `--upgrade-schema` prints this and exits with 0 for an in-memory database, so a deployment that runs it
  before every start, such as the Helm chart's init container, works on one. `--check-schema` prints the same
  message with `check` and exits with 1: there is no database to check until the server starts.

`The H2 database file that hibernate.connection.url names is not found.`
: The server refuses to start on an H2 database file that does not exist, and doesn't create it.
  Check `hibernate.connection.url` in `etc/conf/hibernate.properties`. For a new install, run
  `bin/start-uc-server --upgrade-schema`, which sets up the database there, then start the server. In a source
  checkout, `build/sbt buildSampleDatabase` builds the quickstart's sample database, and so does starting the server
  with `bin/start-uc-server` when `build/sbt` is there.

`The database's schema history does not match this release's schema steps: <reasons>`
: Flyway's check of `uc_schema_history`, or of `os_schema_history`, failed, for example because a recorded step differs from
  this release's step of the same version (its checksum), or this release lacks a recorded step.
  `<reasons>` may advise Flyway's `repair` command, which Unity Catalog doesn't have. `--upgrade-schema`
  and `--check-schema` refuse the same history, so neither is the way out: run the release that applied the
  steps, or restore the backup. Do not edit `uc_schema_history` or `os_schema_history` by hand.

`<setting>=<value> is not supported: the schema steps manage the schema. Set it to none.`
: A Hibernate setting asks Hibernate to create, update or validate the schema itself:
  `hibernate.hbm2ddl.auto` in a server embedded in an application, or
  `jakarta.persistence.schema-generation.database.action` (or its `javax.` form), also as a JVM
  system property or in a `hibernate.properties` on the classpath. Set it to `none` or remove it.

`Could not take the schema migration lock: <reason>`
: The command could not get the lock that keeps two migration runs apart, so it changed nothing.
  Check that the database is reachable and that its user can run the lock call
  (`pg_advisory_lock` on PostgreSQL, `GET_LOCK` on MySQL), then run the command again.

`<setting> is not supported: the schema migration uses the connection's schema. Remove it and set the schema in the JDBC URL instead (PostgreSQL: currentSchema=...).`
: `<setting>` is `hibernate.default_schema` or `hibernate.default_catalog`. The schema migration uses
  the schema of the connection, so Unity Catalog refuses a schema or catalog that only Hibernate
  would use. Remove the setting and put the schema in `hibernate.connection.url`: `currentSchema=`
  for PostgreSQL, the database name for MySQL, `;SCHEMA=` for H2.

`H2 in server mode is not supported: the schema migration needs one server per H2 file. Use a jdbc:h2:file: URL without AUTO_SERVER.`
: The URL opens H2 in server mode (`jdbc:h2:tcp:`, `jdbc:h2:ssl:` or `AUTO_SERVER` on), which lets
  several processes open the same database and run a schema step twice at once. Use a
  `jdbc:h2:file:` URL without `AUTO_SERVER`.

`Unsupported database <product>: use H2, PostgreSQL or MySQL`
: The database behind `hibernate.connection.url` is none of the three that the schema steps
  support. Point the URL at an H2, PostgreSQL or MySQL database.
