package io.unitycatalog.server.migrate;

import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.testdatabase.TestDatabases;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import javax.sql.DataSource;
import org.flywaydb.core.api.callback.Callback;
import org.flywaydb.core.api.callback.Context;
import org.flywaydb.core.api.callback.Event;
import org.flywaydb.core.api.migration.JavaMigration;

/** Databases and statements the schema migration tests share. */
final class UpgradeTestUtils {

  private UpgradeTestUtils() {}

  /** Builds a database of the baseline release: its schema without Flyway's history. */
  static void createBaselineSchema(TestDatabase db) {
    String folder = DatabaseKind.of(db.dataSource()).folder();
    executeStatements(db, resource("db/migration/" + folder + "/V1__baseline_0_7.sql"));
  }

  /** The text of the resource {@code path}. */
  static String resource(String path) {
    try (InputStream in = UpgradeTestUtils.class.getClassLoader().getResourceAsStream(path)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Runs the statements of {@code sql}, one by one, leaving out lines that start with --. */
  static void executeStatements(TestDatabase db, String sql) {
    String withoutComments = sql.replaceAll("(?m)^\\s*--.*$", "");
    for (String statement : withoutComments.split(";")) {
      if (!statement.isBlank()) {
        execute(db, statement);
      }
    }
  }

  /** The schema the steps build on a new empty database. */
  static SchemaSnapshot freshInstallSnapshot() {
    return freshInstallSnapshot(SchemaTrack.UNITY_CATALOG);
  }

  /** The schema of {@code track}'s tables that its steps build on a new empty database. */
  static SchemaSnapshot freshInstallSnapshot(SchemaTrack track) {
    try (TestDatabase fresh = TestDatabases.newEmptyDatabase()) {
      new SchemaMigrator(fresh.dataSource(), track).upgradeSchema();
      return SchemaSnapshot.of(fresh.dataSource(), track);
    }
  }

  /** Runs this build's steps up to {@code version} on {@code db}, as a new install does. */
  static void migrateTo(TestDatabase db, String version) {
    migrateTo(db, SchemaTrack.UNITY_CATALOG, version);
  }

  /** Runs this build's steps of {@code track} up to {@code version} on {@code db}. */
  static void migrateTo(TestDatabase db, SchemaTrack track, String version) {
    new SchemaMigrator(db.dataSource(), track)
        .flyway()
        .baselineOnMigrate(true)
        .baselineVersion("0")
        .target(version)
        .load()
        .migrate();
  }

  /** {@link #withUniqueTestSteps(DataSource, SchemaTrack)} for Unity Catalog's track. */
  static SchemaMigrator withUniqueTestSteps(DataSource dataSource) {
    return withUniqueTestSteps(dataSource, SchemaTrack.UNITY_CATALOG);
  }

  /**
   * A migrator with this build's steps of {@code track} and its test-only unique-key steps, from
   * {@link #uniqueTestStepsFolder}: V1001 to V1009 for Unity Catalog's track, of which V1003,
   * V1005, V1007 and V1009 are written in Java, and V1001 and V1002 for OpenSharing's.
   */
  static SchemaMigrator withUniqueTestSteps(DataSource dataSource, SchemaTrack track) {
    List<JavaMigration> javaSteps =
        track == SchemaTrack.UNITY_CATALOG
            ? List.of(
                new UniqueStepsTest.V1003__unique_test_parent_tag(),
                new UniqueStepsTest.V1005__unique_test_lowercase_label(),
                new UniqueStepsTest.V1007__unique_case_lowercase(),
                new UniqueStepsTest.V1009__unique_case_label_keys())
            : List.of();
    return new SchemaMigrator(
        dataSource,
        track,
        List.of(
            "classpath:"
                + uniqueTestStepsFolder(track)
                + "/"
                + DatabaseKind.of(dataSource).folder()),
        javaSteps);
  }

  /** The resource folder of {@code track}'s test-only unique-key steps, a folder per database. */
  static String uniqueTestStepsFolder(SchemaTrack track) {
    return "db/test-steps/unique" + (track == SchemaTrack.UNITY_CATALOG ? "" : "-opensharing");
  }

  /**
   * The resource folder of {@code track}'s fixtures of rows that break its test-only keys, {@code
   * <database>/V<step>.sql}.
   */
  static String uniqueFixturesFolder(SchemaTrack track) {
    return "db/unique-fixtures" + (track == SchemaTrack.UNITY_CATALOG ? "" : "-opensharing");
  }

  /** Runs {@code migrator}'s steps up to {@code version} on {@code db}, as a new install does. */
  static void migrateTo(TestDatabase db, SchemaMigrator migrator, String version) {
    migrator.flyway().baselineOnMigrate(true).baselineVersion("0").target(version).load().migrate();
  }

  /**
   * Runs this build's steps on {@code db}, a new database, and returns the SQL statements Flyway
   * sent to the database while it ran each step's own SQL, by version: what the database ran, as
   * Flyway's parser split the step.
   */
  static Map<String, List<String>> sentStatements(TestDatabase db) {
    return sentStatements(db, SchemaTrack.UNITY_CATALOG);
  }

  /** {@link #sentStatements(TestDatabase)} for {@code track}'s steps. */
  static Map<String, List<String>> sentStatements(TestDatabase db, SchemaTrack track) {
    return sentStatements(db, watched -> new SchemaMigrator(watched, track));
  }

  /** Like {@link #sentStatements(TestDatabase)}, for the steps of the migrator {@code create}. */
  static Map<String, List<String>> sentStatements(
      TestDatabase db, Function<DataSource, SchemaMigrator> create) {
    Map<String, List<String>> sent = new LinkedHashMap<>();
    AtomicReference<List<String>> step = new AtomicReference<>();
    Callback recorder =
        new Callback() {
          @Override
          public boolean supports(Event event, Context context) {
            return event == Event.BEFORE_EACH_MIGRATE
                || event == Event.AFTER_EACH_MIGRATE
                || event == Event.AFTER_EACH_MIGRATE_ERROR;
          }

          @Override
          public boolean canHandleInTransaction(Event event, Context context) {
            return true;
          }

          @Override
          public void handle(Event event, Context context) {
            if (event == Event.BEFORE_EACH_MIGRATE) {
              step.set(new ArrayList<>());
              sent.put(context.getMigrationInfo().getVersion().getVersion(), step.get());
            } else {
              step.set(null);
            }
          }

          @Override
          public String getCallbackName() {
            return "sent statements";
          }
        };
    DataSource watched =
        watched(
            db.dataSource(),
            (sql, prepared) -> {
              if (step.get() != null && !prepared) {
                step.get().add(sql);
              }
              return sql;
            });
    // The server's own configuration, so the recorder sees the steps the server would run.
    create.apply(watched).flyway().callbacks(recorder).load().migrate();
    return sent;
  }

  /**
   * {@code db}'s data source, but the statement {@code statement} fails the first time it is sent
   * or, with {@code historyRecord}, it runs and the schema history record Flyway writes next fails.
   */
  static DataSource failingAt(TestDatabase db, String statement, boolean historyRecord) {
    return failingAt(db, SchemaTrack.UNITY_CATALOG, statement, historyRecord);
  }

  /** {@link #failingAt(TestDatabase, String, boolean)} for a step of {@code track}. */
  static DataSource failingAt(
      TestDatabase db, SchemaTrack track, String statement, boolean historyRecord) {
    String historyInsert = "(?s)\\s*insert into .*" + track.historyTable() + ".*";
    AtomicBoolean sent = new AtomicBoolean();
    AtomicBoolean failed = new AtomicBoolean();
    return watched(
        db.dataSource(),
        (sql, prepared) -> {
          if (failed.get()) {
            return sql;
          }
          boolean fails =
              historyRecord
                  ? sent.get() && sql.toLowerCase(Locale.ROOT).matches(historyInsert)
                  : sql.equals(statement);
          sent.compareAndSet(false, sql.equals(statement));
          if (fails) {
            failed.set(true);
            throw new SQLException("Test: the run stops here");
          }
          return sql;
        });
  }

  /** What {@link #watched} calls with each SQL statement before it is sent. */
  interface SqlWatcher {
    /**
     * Returns the SQL to send instead of {@code sql}, or throws to make the statement fail. {@code
     * prepared}: the statement is prepared (Flyway's own queries and history records).
     */
    String beforeSending(String sql, boolean prepared) throws SQLException;
  }

  /**
   * {@code real}, but {@code watcher} sees each SQL statement before a connection sends or prepares
   * it, and can change it or make it fail.
   */
  static DataSource watched(DataSource real, SqlWatcher watcher) {
    return proxy(
        DataSource.class,
        (proxy, method, args) -> {
          Object result = method.invoke(real, args);
          if (!method.getName().equals("getConnection")) {
            return result;
          }
          Connection connection = (Connection) result;
          return proxy(
              Connection.class,
              (connectionProxy, connectionMethod, connectionArgs) -> {
                if (connectionMethod.getName().startsWith("prepare")) {
                  connectionArgs[0] = watcher.beforeSending((String) connectionArgs[0], true);
                }
                Object created = connectionMethod.invoke(connection, connectionArgs);
                if (!(created instanceof Statement statement)
                    || created instanceof PreparedStatement) {
                  return created;
                }
                return proxy(
                    Statement.class,
                    (statementProxy, statementMethod, statementArgs) -> {
                      if (statementArgs != null
                          && statementArgs.length > 0
                          && statementArgs[0] instanceof String sql) {
                        statementArgs = statementArgs.clone();
                        statementArgs[0] = watcher.beforeSending(sql, false);
                      }
                      return statementMethod.invoke(statement, statementArgs);
                    });
              });
        });
  }

  @SuppressWarnings("unchecked")
  static <T> T proxy(Class<T> type, InvocationHandler handler) {
    return (T)
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> {
              try {
                return handler.invoke(proxy, method, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  static void execute(TestDatabase db, String sql) {
    try (Connection connection = db.dataSource().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
    } catch (SQLException e) {
      throw new IllegalStateException(sql, e);
    }
  }
}
