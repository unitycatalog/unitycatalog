package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.auth0.jwt.interfaces.DecodedJWT;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.migrate.SchemaMigrator.SchemaState;
import io.unitycatalog.server.persist.dao.ColumnInfoDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.FunctionInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.security.AdminTokenCommand;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.testdatabase.TestDatabases;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import javax.sql.rowset.serial.SerialClob;
import org.assertj.core.api.AbstractThrowableAssert;
import org.hibernate.Session;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

public class SchemaMigratorTest {

  /** A test-only step 1000: the next release's step for a current database. */
  private static final List<String> NEXT_RELEASE = List.of("classpath:db/test-steps/ahead");

  @TempDatabase(empty = true)
  TestDatabase db;

  @Test
  void setsUpAnEmptyDatabase() {
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThat(migrator.state()).isEqualTo(SchemaState.EMPTY);

    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
  }

  @Test
  void setsUpADatabaseWithOnlyTheAuthorizationRulesTable() {
    UpgradeTestUtils.execute(db, "CREATE TABLE casbin_rule (id INT)");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThat(migrator.state()).isEqualTo(SchemaState.EMPTY);

    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
  }

  @Test
  void setsUpADatabaseBehindAWrappingDriver() {
    Properties wrapped = db.hibernateProperties();
    wrapped.setProperty("hibernate.connection.driver_class", WrappingDriver.class.getName());
    wrapped.setProperty(
        "hibernate.connection.url",
        WrappingDriver.PREFIX + db.jdbcUrl().substring("jdbc:".length()));

    try (SchemaMigrator migrator = SchemaMigrator.fromHibernateProperties(wrapped)) {
      assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
    }
  }

  @Test
  void setsUpADatabaseOfAPoolConfiguredByDataSourceClass() {
    Properties byClass = db.hibernateProperties();
    byClass.remove("hibernate.connection.url");
    byClass.remove("hibernate.connection.driver_class");
    byClass.setProperty("hibernate.hikari.dataSourceClassName", dataSourceClass());
    byClass.setProperty("hibernate.hikari.dataSource.url", db.jdbcUrl());
    byClass.setProperty(
        "hibernate.hikari.dataSource.user", byClass.getProperty("hibernate.connection.username"));
    byClass.setProperty(
        "hibernate.hikari.dataSource.password",
        byClass.getProperty("hibernate.connection.password"));

    try (SchemaMigrator migrator = SchemaMigrator.fromHibernateProperties(byClass)) {
      assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
    }
  }

  @Test
  void upgradeKeepsStoredCredentialsAndFitsLongerOnes() throws SQLException {
    // A credential stored before step 4 (a large object on PostgreSQL, tinytext on MySQL) reads
    // back as the same text after it, and one longer than tinytext's 255 bytes fits.
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    UpgradeTestUtils.migrateTo(db, "3");
    // Two-, three- and four-byte characters in UTF-8.
    String existingRoleArn = "arn:aws:iam::123456789012:role/réle-日-𝄞";
    String existing = "{\"role_arn\":\"" + existingRoleArn + "\"}";
    if (kind == DatabaseKind.POSTGRESQL) {
      insertLargeObjectCredential("existing", existing);
    } else {
      insertCredential("existing", "'" + existing + "'", kind);
    }

    // Each type stored before the step that adds azure_service_principal keeps its type and
    // payload, write-only fields included, and that step accepts the new type.
    UpgradeTestUtils.migrateTo(db, "36");
    Map<String, String> byType =
        Map.of(
            "AWS_IAM_ROLE",
            "{\"role_arn\":\"arn:aws:iam::123456789012:role/r\",\"external_id\":\"ext-1\"}",
            "S3_COMPATIBLE",
            "{\"access_key_id\":\"ak-1\",\"secret_access_key\":\"enc-s3\"}",
            "GCP_SERVICE_ACCOUNT_KEY",
            "{\"email\":\"sa@proj.iam.gserviceaccount.com\",\"private_key_id\":\"pk-1\","
                + "\"private_key\":\"enc-gcp\"}");
    for (Map.Entry<String, String> stored : byType.entrySet()) {
      insertCredential(stored.getKey(), "'" + stored.getValue() + "'", stored.getKey(), kind);
    }

    new SchemaMigrator(db.dataSource()).upgradeSchema();

    for (Map.Entry<String, String> stored : byType.entrySet()) {
      assertThat(storedCredential(stored.getKey())).isEqualTo(stored.getValue());
    }
    insertCredential(
        "AZURE_SERVICE_PRINCIPAL",
        "'{\"directory_id\":\"00000000-0000-0000-0000-000000000001\","
            + "\"application_id\":\"00000000-0000-0000-0000-000000000002\","
            + "\"client_secret\":\"enc-azure\"}'",
        "AZURE_SERVICE_PRINCIPAL",
        kind);

    String longerRoleArn = "arn:aws:iam::123456789012:role/" + "r".repeat(1000) + "日𝄞";
    String longer = "{\"role_arn\":\"" + longerRoleArn + "\"}";
    insertCredential("longer", "'" + longer + "'", kind);
    assertThat(storedCredential("existing")).isEqualTo(existing);
    assertThat(storedCredential("longer")).isEqualTo(longer);
    // And through CredentialDAO's mapping, as the server reads them.
    try (Session session = db.sessionFactory().openSession()) {
      for (String name : List.of("existing", "longer")) {
        CredentialDAO credential =
            session
                .createQuery("FROM CredentialDAO WHERE name = :name", CredentialDAO.class)
                .setParameter("name", name)
                .getSingleResult();
        assertThat(credential.getAwsIamRoleResponse().getRoleArn())
            .isEqualTo(name.equals("existing") ? existingRoleArn : longerRoleArn);
      }
      for (String type :
          List.of(
              "AWS_IAM_ROLE",
              "S3_COMPATIBLE",
              "GCP_SERVICE_ACCOUNT_KEY",
              "AZURE_SERVICE_PRINCIPAL")) {
        assertThat(
                session
                    .createQuery("FROM CredentialDAO WHERE name = :name", CredentialDAO.class)
                    .setParameter("name", type)
                    .getSingleResult()
                    .getCredentialType())
            .isEqualTo(CredentialDAO.CredentialType.valueOf(type));
      }
    }
  }

  @Test
  void upgradeWithAMissingLargeObjectChangesNothing() throws SQLException {
    // The PostgreSQL step reads every credential's large object, so one that is missing fails the
    // step, which leaves the column and its rows as they were (docs/server/upgrades.md).
    assumeTrue(
        DatabaseKind.of(db.dataSource()) == DatabaseKind.POSTGRESQL,
        "only PostgreSQL stores credentials as large objects");
    UpgradeTestUtils.migrateTo(db, "3");
    insertCredential("missing", "999999999", DatabaseKind.POSTGRESQL);

    assertThatThrownBy(() -> new SchemaMigrator(db.dataSource()).upgradeSchema())
        .hasMessageContaining("V4__credentials_credential_as_text")
        .rootCause()
        .hasMessageContaining("large object 999999999 does not exist");
    assertThat(
            queryString(
                "SELECT data_type FROM information_schema.columns"
                    + " WHERE table_name = 'uc_credentials' AND column_name = 'credential'"))
        .isEqualTo("oid");
    assertThat(storedCredential("missing")).isEqualTo("999999999");
  }

  @Test
  void upgradeKeepsStoredDefinitionsAndTypeTexts() throws SQLException {
    // Steps 17 to 19 store a view's definition, a column's type text and a function's definition
    // as text instead of large objects on PostgreSQL; the text stored before them reads back.
    assumeTrue(
        DatabaseKind.of(db.dataSource()) == DatabaseKind.POSTGRESQL,
        "only PostgreSQL stores them as large objects");
    UpgradeTestUtils.migrateTo(db, "16");
    // Two-, three- and four-byte characters in UTF-8.
    String viewDefinition = "SELECT 'réle-日-𝄞' AS c";
    String typeText = "struct<`réle-日-𝄞`:string>";
    String routineDefinition = "RETURN 'réle-日-𝄞'";
    UUID tableId = UUID.randomUUID();
    UUID functionId = UUID.randomUUID();
    insertWithLargeObject(
        "INSERT INTO uc_tables (id, name, view_definition) VALUES (?, 'v', ?)",
        tableId,
        viewDefinition);
    insertWithLargeObject(
        "INSERT INTO uc_columns (id, table_id, name, nullable, ordinal_position, type_name,"
            + " type_json, type_text) VALUES (gen_random_uuid(), ?, 'c', true, 0, 'STRING', '{}',"
            + " ?)",
        tableId,
        typeText);
    insertWithLargeObject(
        "INSERT INTO uc_functions (id, name, routine_definition) VALUES (?, 'f', ?)",
        functionId,
        routineDefinition);
    // A table that is not a view, and a function, without a definition: NULL stays NULL.
    UUID plainTableId = UUID.randomUUID();
    UUID plainFunctionId = UUID.randomUUID();
    UpgradeTestUtils.execute(
        db, "INSERT INTO uc_tables (id, name) VALUES ('" + plainTableId + "', 't')");
    UpgradeTestUtils.execute(
        db, "INSERT INTO uc_functions (id, name) VALUES ('" + plainFunctionId + "', 'g')");

    new SchemaMigrator(db.dataSource()).upgradeSchema();

    // Through the entities' mapping, as the server reads them.
    try (Session session = db.sessionFactory().openSession()) {
      TableInfoDAO table = session.get(TableInfoDAO.class, tableId);
      assertThat(table.getViewDefinition()).isEqualTo(viewDefinition);
      assertThat(table.getColumns()).singleElement().returns(typeText, ColumnInfoDAO::getTypeText);
      assertThat(session.get(FunctionInfoDAO.class, functionId).getRoutineDefinition())
          .isEqualTo(routineDefinition);
      assertThat(session.get(TableInfoDAO.class, plainTableId).getViewDefinition()).isNull();
      assertThat(session.get(FunctionInfoDAO.class, plainFunctionId).getRoutineDefinition())
          .isNull();
    }
  }

  /**
   * Stores a credential on PostgreSQL as the release before step 4 did, through pgjdbc's large
   * object path for a {@code @Lob String}, rather than encoding the text in SQL.
   */
  private void insertLargeObjectCredential(String name, String credential) throws SQLException {
    insertWithLargeObject(
        "INSERT INTO uc_credentials (id, name, purpose, created_at, credential, credential_type)"
            + " VALUES (gen_random_uuid(), ?, 0, CURRENT_TIMESTAMP, ?, 'AWS_IAM_ROLE')",
        name,
        credential);
  }

  /**
   * Runs {@code insert} on PostgreSQL with {@code key} as its first parameter and {@code text} as
   * its second, a large object written as pgjdbc writes a {@code @Lob String}.
   */
  private void insertWithLargeObject(String insert, Object key, String text) throws SQLException {
    try (Connection connection = db.dataSource().getConnection()) {
      // A large object is written within a transaction.
      connection.setAutoCommit(false);
      try (PreparedStatement statement = connection.prepareStatement(insert)) {
        statement.setObject(1, key);
        statement.setClob(2, new SerialClob(text.toCharArray()));
        statement.executeUpdate();
      }
      connection.commit();
    }
  }

  private void insertCredential(String name, String credentialSql, DatabaseKind kind) {
    insertCredential(name, credentialSql, "AWS_IAM_ROLE", kind);
  }

  private void insertCredential(
      String name, String credentialSql, String credentialType, DatabaseKind kind) {
    String id =
        kind == DatabaseKind.MYSQL
            ? "UNHEX(REPLACE(UUID(), '-', ''))"
            : "'" + UUID.randomUUID() + "'";
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_credentials (id, name, purpose, created_at, credential, credential_type)"
            + " VALUES ("
            + id
            + ", '"
            + name
            + "', 0, CURRENT_TIMESTAMP, "
            + credentialSql
            + ", '"
            + credentialType
            + "')");
  }

  private String storedCredential(String name) throws SQLException {
    return queryString("SELECT credential FROM uc_credentials WHERE name = '" + name + "'");
  }

  private String queryString(String sql) throws SQLException {
    try (Connection connection = db.dataSource().getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(sql)) {
      assertThat(rs.next()).isTrue();
      return rs.getString(1);
    }
  }

  @Test
  void adoptsABaselineDatabase() {
    UpgradeTestUtils.createBaselineSchema(db);
    List<String> sent = new CopyOnWriteArrayList<>();
    SchemaMigrator migrator = new SchemaMigrator(sending(sent));
    assertThat(migrator.state()).isEqualTo(SchemaState.UNVERSIONED);

    // Step 1 is recorded without running; the steps after it run.
    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
    assertThat(sent).noneMatch(SchemaMigratorTest::isStep1);
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
    assertThat(SchemaSnapshot.of(db.dataSource()))
        .isEqualTo(UpgradeTestUtils.freshInstallSnapshot());
  }

  @Test
  void refusesABaselineDatabaseWhoseSchemaDiffers() {
    UpgradeTestUtils.createBaselineSchema(db);
    UpgradeTestUtils.execute(db, "ALTER TABLE uc_catalogs ADD extra INT");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());

    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining("differs from version 1 in:\nunexpected column uc_catalogs.extra ")
        .hasMessageContaining("must be started once on a 0.7.0 server first");
    assertThat(migrator.state()).isEqualTo(SchemaState.UNVERSIONED);
  }

  @Test
  void adoptsADatabaseWithThisReleasesSchemaWithoutHistory() {
    // What a server that let Hibernate set up a new database leaves: this release's schema, and no
    // schema history. The steps build that schema here; BaselineMatchesEntitiesTest checks that
    // Hibernate builds the same one.
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    UpgradeTestUtils.execute(
        db, "DROP TABLE %1$suc_schema_history%1$s".formatted(identifierQuote(db.dataSource())));
    List<String> sent = new CopyOnWriteArrayList<>();
    SchemaMigrator migrator = new SchemaMigrator(sending(sent));
    assertThat(migrator.state()).isEqualTo(SchemaState.UNVERSIONED);

    // Every step is recorded without running.
    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
    assertThat(sent).noneMatch(sql -> isStep1(sql) || isStep2(sql));
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
  }

  @Test
  void readsTheStepsOnce() {
    // Reading the steps sends queries; the effect schemas come from the classpath and are kept.
    List<String> sent = new CopyOnWriteArrayList<>();
    SchemaMigrator migrator = new SchemaMigrator(sending(sent));
    List<String> steps = migrator.steps();
    sent.clear();

    // Two versions not looked up yet, with different effect schemas: each has its own entry.
    SchemaSnapshot first = migrator.expected(steps.get(0));
    SchemaSnapshot latest = migrator.expected(migrator.latestVersion());
    assertThat(first).isNotEqualTo(latest);

    assertThat(migrator.steps()).isEqualTo(steps);
    assertThat(migrator.expected(steps.get(0))).isSameAs(first);
    assertThat(migrator.expected(migrator.latestVersion())).isSameAs(latest);
    assertThat(sent).isEmpty();
  }

  @Test
  void readsTheStepsAgainAfterTheirReadFails() {
    AtomicBoolean failing = new AtomicBoolean();
    DataSource flaky =
        UpgradeTestUtils.proxy(
            DataSource.class,
            (proxy, method, args) -> {
              if (failing.get() && method.getName().equals("getConnection")) {
                throw new SQLException("Test: no connection");
              }
              return method.invoke(db.dataSource(), args);
            });
    SchemaMigrator migrator = new SchemaMigrator(flaky);
    failing.set(true);
    assertThatThrownBy(migrator::steps).hasStackTraceContaining("Test: no connection");

    failing.set(false);
    assertThat(migrator.steps()).isEqualTo(new SchemaMigrator(db.dataSource()).steps());
  }

  @Test
  void adoptsADatabaseAtAnEarlierStepsSchemaWithoutHistory() {
    // What Hibernate leaves when it updates a database but makes only some steps' changes: the
    // schema of a step before the last, and no schema history. Here, this release's schema, under
    // a build with one more step.
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    UpgradeTestUtils.execute(
        db, "DROP TABLE %1$suc_schema_history%1$s".formatted(identifierQuote(db.dataSource())));
    List<String> sent = new CopyOnWriteArrayList<>();
    SchemaMigrator migrator = new SchemaMigrator(sending(sent), NEXT_RELEASE);

    // This release's steps are recorded without running, and the step after them runs.
    assertThat(migrator.upgradeSchema()).isEqualTo(migrator.steps().size());
    assertThat(sent)
        .filteredOn(sql -> sql.matches("(?is)\\s*(create|alter|drop)\\b.*"))
        .allMatch(sql -> sql.contains("uc_test_only_step") || sql.contains("uc_schema_history"))
        .anyMatch(sql -> sql.contains("uc_test_only_step"));
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
  }

  /** What makes a run with a failed step in the schema history refuse. */
  enum RefusalWithAFailedStep {
    /** A step that was edited after it ran. */
    EDITED_STEP,
    /** The failed step is a newer release's, which this build doesn't have. */
    NEWER_RELEASES_STEP,
    /** The schema is neither the one before the failed step nor the one after it. */
    SCHEMA_NEITHER_BEFORE_NOR_AFTER,
    /** The failed step is below the recorded version, so it is not one that the run retries. */
    FAILED_BELOW_THE_RECORDED_VERSION,
    /** The failed step's script was edited after it failed. */
    EDITED_FAILED_STEP
  }

  @ParameterizedTest
  @EnumSource(RefusalWithAFailedStep.class)
  void keepsTheRecordOfAFailedStepWhenTheRunRefuses(RefusalWithAFailedStep refusal) {
    new SchemaMigrator(db.dataSource(), NEXT_RELEASE).upgradeSchema();
    UpgradeTestUtils.execute(
        db, historyUpdate("UPDATE %1$suc_schema_history%1$s SET %1$ssuccess%1$s = false WHERE"));
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), NEXT_RELEASE);
    String message = "schema history does not match";
    // A history failure is not one that --upgrade-schema gets past: it refuses the same way.
    String advice = "Run the release that applied the steps, or restore the backup";
    switch (refusal) {
      case EDITED_STEP ->
          UpgradeTestUtils.execute(
              db,
              ("UPDATE %1$suc_schema_history%1$s SET %1$schecksum%1$s = %1$schecksum%1$s + 1"
                      + " WHERE %1$sversion%1$s = '1'")
                  .formatted(identifierQuote(db.dataSource())));
      case NEWER_RELEASES_STEP -> {
        // Step 1000 failed on the newer release, and this release runs again.
        UpgradeTestUtils.execute(db, "DROP TABLE uc_test_only_step");
        migrator = new SchemaMigrator(db.dataSource());
        message = "Detected failed migration to version 1000";
        // A server of this release refuses to start on it too.
        assertThatThrownBy(migrator::requireCurrentSchema).hasMessageContaining(message);
      }
      case SCHEMA_NEITHER_BEFORE_NOR_AFTER -> {
        UpgradeTestUtils.execute(db, "DROP TABLE uc_test_only_step");
        UpgradeTestUtils.execute(db, "ALTER TABLE uc_catalogs ADD extra INT");
        message = "so schema step 1000 can't run";
        advice = "then run bin/start-uc-server --upgrade-schema again";
      }
      case FAILED_BELOW_THE_RECORDED_VERSION -> {
        UpgradeTestUtils.execute(
            db, historyUpdate("UPDATE %1$suc_schema_history%1$s SET %1$ssuccess%1$s = true WHERE"));
        UpgradeTestUtils.execute(
            db,
            ("UPDATE %1$suc_schema_history%1$s SET %1$ssuccess%1$s = false"
                    + " WHERE %1$sversion%1$s = '2'")
                .formatted(identifierQuote(db.dataSource())));
        message = "Detected failed migration to version 2";
      }
      case EDITED_FAILED_STEP -> {
        UpgradeTestUtils.execute(db, "DROP TABLE uc_test_only_step");
        UpgradeTestUtils.execute(
            db,
            ("UPDATE %1$suc_schema_history%1$s SET %1$schecksum%1$s = %1$schecksum%1$s + 1"
                    + " WHERE %1$sversion%1$s = '1000'")
                .formatted(identifierQuote(db.dataSource())));
        message = "Its script differs from the one that failed";
      }
    }

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isOne();
    assertThat(out.toString(StandardCharsets.UTF_8)).contains(message).contains(advice);
    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining(message)
        .hasMessageContaining(advice);
    assertThat(failedRecords()).isOne();
  }

  @Test
  void runsAgainAFailedStepOnTheConfiguredPool() {
    // The pool that the server's configuration sets does not commit by itself.
    new SchemaMigrator(db.dataSource(), NEXT_RELEASE).upgradeSchema();
    UpgradeTestUtils.execute(db, "DROP TABLE uc_test_only_step");
    UpgradeTestUtils.execute(
        db,
        ("UPDATE %1$suc_schema_history%1$s SET %1$ssuccess%1$s = false"
                + " WHERE %1$sversion%1$s = '1000'")
            .formatted(identifierQuote(db.dataSource())));

    try (HikariDataSource pool =
        new HikariDataSource(HibernateConfigurator.hikariConfig(db.hibernateProperties()))) {
      assertThat(new SchemaMigrator(pool, NEXT_RELEASE).upgradeSchema()).isOne();
    }
    assertThat(failedRecords()).isZero();
    assertThat(new SchemaMigrator(db.dataSource(), NEXT_RELEASE).state())
        .isEqualTo(SchemaState.CURRENT);
  }

  /** What goes wrong with the connection that deletes a failed step's record. */
  enum ConnectionState {
    /** The restore of the auto-commit setting fails; the connection stays open in a Hikari pool. */
    HEALTHY,
    /** The restore fails because the connection is already lost, which Hikari notices itself. */
    BROKEN,
    /** The restore fails on a pool that keeps its connections as they are. */
    UNPOOLED,
    /**
     * The restore fails on a Hikari pool's connection that the caller's DataSource wraps; the
     * wrapper unwraps to Hikari's connection, so the pool evicts it.
     */
    WRAPPED_POOL,
    /** The delete fails, and the restore fails too. */
    DELETE_FAILS,
    /** The delete and the restore succeed, and closing the connection throws. */
    CLOSE_FAILS,
    /** The restore fails on the run lock's connection, which only PostgreSQL and MySQL have. */
    LOCK_CONNECTION
  }

  /**
   * A connection of the schema migration can't get its auto-commit setting back, or fails to close
   * (see {@link ConnectionState} for each case): the run goes on, and the connection is closed
   * rather than handed out again with auto-commit on. When the delete of the failed step's record
   * fails as well (DELETE_FAILS), its error is the one reported and the record stays. When the
   * delete and the restore succeed and only the close throws (CLOSE_FAILS), the step still runs
   * again and the run succeeds.
   */
  @ParameterizedTest
  @EnumSource(ConnectionState.class)
  void cleansUpTheConnectionWhenItCannotBeRestored(ConnectionState state) throws SQLException {
    assumeFalse(state == ConnectionState.LOCK_CONNECTION && isH2(), "H2 has no run lock");
    new SchemaMigrator(db.dataSource(), NEXT_RELEASE).upgradeSchema();
    UpgradeTestUtils.execute(db, "DROP TABLE uc_test_only_step");
    UpgradeTestUtils.execute(
        db,
        ("UPDATE %1$suc_schema_history%1$s SET %1$ssuccess%1$s = false"
                + " WHERE %1$sversion%1$s = '1000'")
            .formatted(identifierQuote(db.dataSource())));
    boolean unpooled =
        state == ConnectionState.UNPOOLED
            || state == ConnectionState.DELETE_FAILS
            || state == ConnectionState.CLOSE_FAILS;
    boolean restoreFails =
        state != ConnectionState.CLOSE_FAILS && state != ConnectionState.LOCK_CONNECTION;
    AtomicBoolean armed = new AtomicBoolean();
    AtomicReference<Connection> migrators = new AtomicReference<>();
    AtomicReference<Connection> deleters = new AtomicReference<>();
    List<Connection> failed = new CopyOnWriteArrayList<>();
    List<Connection> physical = new CopyOnWriteArrayList<>(); // the database connections of failed
    List<Connection> aborted = new CopyOnWriteArrayList<>();
    AtomicReference<Connection> lockers = new AtomicReference<>();
    DataSource real = db.dataSource();
    Function<Connection, Connection> failing =
        c ->
            (Connection)
                Proxy.newProxyInstance(
                    getClass().getClassLoader(),
                    new Class<?>[] {Connection.class},
                    (pp, mm, aa) -> {
                      // A wrapping pool unwraps the standard way.
                      if (state == ConnectionState.WRAPPED_POOL && mm.getName().equals("unwrap")) {
                        Class<?> iface = (Class<?>) aa[0];
                        return iface.isInstance(c) ? c : c.unwrap(iface);
                      }
                      if (state == ConnectionState.WRAPPED_POOL
                          && mm.getName().equals("isWrapperFor")) {
                        Class<?> iface = (Class<?>) aa[0];
                        return iface.isInstance(c) || c.isWrapperFor(iface);
                      }
                      if (mm.getName().equals("abort")) {
                        aborted.add(c);
                      }
                      if (mm.getName().equals("close")
                          && unpooled
                          && (migrators.get() == c || failed.contains(c))) {
                        return null; // a pool that keeps the connection as it is
                      }
                      if (mm.getName().equals("close")
                          && state == ConnectionState.CLOSE_FAILS
                          && deleters.get() == c) {
                        c.close();
                        throw new SQLException("Test: the close fails");
                      }
                      // The connection that deletes the failed record fails its restore, the next
                      // setAutoCommit(false).
                      if (mm.getName().equals("prepareStatement")
                          && aa[0].toString().contains("DELETE FROM")
                          && armed.get()) {
                        deleters.compareAndSet(null, c);
                        if (restoreFails) {
                          migrators.compareAndSet(null, c);
                        }
                        if (state == ConnectionState.DELETE_FAILS) {
                          throw new SQLException("Test: the delete fails");
                        }
                      }
                      // The run lock's connection is the first to turn auto-commit on.
                      if (mm.getName().equals("setAutoCommit")
                          && (Boolean) aa[0]
                          && state == ConnectionState.LOCK_CONNECTION
                          && armed.get()) {
                        migrators.compareAndSet(null, c);
                      }
                      if (mm.getName().equals("setAutoCommit")
                          && !(Boolean) aa[0]
                          && migrators.compareAndSet(c, null)) {
                        failed.add(c);
                        physical.add(c.unwrap(Connection.class));
                        if (state == ConnectionState.BROKEN) {
                          c.close();
                          throw new SQLException("Test: connection lost", "08003");
                        }
                        throw new SQLException("Test: the restore fails");
                      }
                      if (mm.getName().equals("prepareStatement") && isTryLock(aa[0].toString())) {
                        lockers.set(c);
                      }
                      Object result = invoke(mm, c, aa);
                      if (mm.getName().equals("createStatement")) {
                        // The connection that runs the lock SQL is the run lock's.
                        Statement statement = (Statement) result;
                        return Proxy.newProxyInstance(
                            getClass().getClassLoader(),
                            new Class<?>[] {Statement.class},
                            (ppp, mmm, aaa) -> {
                              if (mmm.getName().equals("executeQuery")
                                  && (aaa[0].toString().contains("advisory_lock")
                                      || aaa[0].toString().contains("GET_LOCK"))) {
                                lockers.set(c);
                              }
                              return invoke(mmm, statement, aaa);
                            });
                      }
                      return result;
                    });
    DataSource unpooledSource =
        (DataSource)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {DataSource.class},
                (p, m, a) -> {
                  if (m.getName().equals("isWrapperFor")) {
                    return false; // not a Hikari pool
                  }
                  Object result = invoke(m, real, a);
                  if (!m.getName().equals("getConnection")) {
                    return result;
                  }
                  Connection c = (Connection) result;
                  c.setAutoCommit(false); // the setting that the restore puts back
                  return failing.apply(c);
                });

    if (unpooled) {
      armed.set(true);
      SchemaMigrator migrator = new SchemaMigrator(unpooledSource, NEXT_RELEASE);
      if (state == ConnectionState.DELETE_FAILS) {
        assertThatThrownBy(migrator::upgradeSchema).hasMessageContaining("Test: the delete fails");
        assertThat(failedRecords()).isOne();
      } else {
        assertThat(migrator.upgradeSchema()).isOne();
        assertThat(failedRecords()).isZero();
      }
      if (state != ConnectionState.CLOSE_FAILS) {
        assertThat(failed).hasSize(1);
      }
      Connection closed = state == ConnectionState.CLOSE_FAILS ? deleters.get() : failed.get(0);
      assertThat(closed.unwrap(Connection.class).isClosed()).isTrue();
      return;
    }
    HikariConfig config = HibernateConfigurator.hikariConfig(db.hibernateProperties());
    if (state != ConnectionState.WRAPPED_POOL) {
      DataSource inner =
          (DataSource)
              Proxy.newProxyInstance(
                  getClass().getClassLoader(),
                  new Class<?>[] {DataSource.class},
                  (p, m, a) -> {
                    Object result = invoke(m, real, a);
                    return m.getName().equals("getConnection")
                        ? failing.apply((Connection) result)
                        : result;
                  });
      config.setDataSource(inner);
      config.setJdbcUrl(null);
      config.setDriverClassName(null);
      config.setUsername(null);
      config.setPassword(null);
    }
    try (HikariDataSource pool = new HikariDataSource(config)) {
      DataSource migrated =
          state != ConnectionState.WRAPPED_POOL
              ? pool
              : (DataSource)
                  Proxy.newProxyInstance(
                      getClass().getClassLoader(),
                      new Class<?>[] {DataSource.class},
                      (p, m, a) -> {
                        Object result = invoke(m, pool, a);
                        return m.getName().equals("getConnection")
                            ? failing.apply((Connection) result)
                            : result;
                      });
      // The pool has set up its first connection: the next restore is the migrator's.
      pool.getConnection().close();
      armed.set(true);
      assertThat(new SchemaMigrator(migrated, NEXT_RELEASE).upgradeSchema()).isOne();
      assertThat(failed).hasSize(1);
      assertThat(failed.get(0).isClosed()).isTrue();
      if (state == ConnectionState.HEALTHY || state == ConnectionState.BROKEN) {
        // The pool evicted the connection; the abort fallback did not run.
        assertThat(aborted).isEmpty();
      }
      if (state == ConnectionState.LOCK_CONNECTION) {
        // The restore failure was injected on the connection that ran the lock SQL.
        assertThat(failed.get(0)).isSameAs(lockers.get());
      }
      if (state == ConnectionState.WRAPPED_POOL) {
        // The pool evicted the connection through the wrapper; the abort fallback did not run.
        assertThat(aborted).isEmpty();
      }
      try (Connection next = pool.getConnection();
          Statement select = next.createStatement()) {
        assertThat(select.execute("SELECT 1")).isTrue();
        if (state == ConnectionState.WRAPPED_POOL) {
          // The connection that failed is not handed out again.
          assertThat(next.unwrap(Connection.class)).isNotSameAs(physical.get(0));
        }
      }
    }
    assertThat(failedRecords()).isZero();
  }

  private static Object invoke(Method method, Object target, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  @ParameterizedTest
  @CsvSource({"false", "true"})
  void runsAgainAfterARunThatStoppedInAStep(boolean beforeItsRecord) {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    DataSource stopping =
        UpgradeTestUtils.failingAt(db, "CREATE TABLE uc_test_only_step (id INT)", beforeItsRecord);
    assertThatThrownBy(new SchemaMigrator(stopping, NEXT_RELEASE)::upgradeSchema)
        .hasStackTraceContaining("Test: the run stops here");

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), NEXT_RELEASE);
    assertThat(migrator.upgradeSchema()).isOne();
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
  }

  /**
   * Every step of each track runs again after a run that stopped at any of its statements, or
   * between its last statement and its history record: {@code --upgrade-schema} then ends with a
   * new install's schema. Runs with {@code UC_TEST_MIGRATION_CHECKS=true}.
   */
  @ParameterizedTest
  @EnumSource(SchemaTrack.class)
  @EnabledIfEnvironmentVariable(named = "UC_TEST_MIGRATION_CHECKS", matches = "true")
  void everyStepRunsAgainAfterARunThatStoppedInIt(SchemaTrack track) {
    SchemaSnapshot newInstall = UpgradeTestUtils.freshInstallSnapshot(track);
    List<String> problems = new ArrayList<>();
    String previous = null;
    for (Map.Entry<String, List<String>> step :
        UpgradeTestUtils.sentStatements(db, track).entrySet()) {
      List<String> statements = step.getValue();
      for (int k = 0; k < 2 * statements.size(); k++) {
        // Stop at statement k / 2, or after it, before the next one or the history record.
        String statement = statements.get(k / 2);
        boolean after = k % 2 == 1;
        if (after && k / 2 + 1 < statements.size()) {
          continue; // the same as stopping at the next statement
        }
        String where =
            "step "
                + step.getKey()
                + (after ? " before its record" : " at statement " + (k / 2 + 1));
        try (TestDatabase stopped = TestDatabases.newEmptyDatabase()) {
          if (previous != null) {
            UpgradeTestUtils.migrateTo(stopped, track, previous);
          }
          DataSource stopping = UpgradeTestUtils.failingAt(stopped, track, statement, after);
          assertThatThrownBy(new SchemaMigrator(stopping, track)::upgradeSchema)
              .as(where)
              .hasStackTraceContaining("Test: the run stops here");
          SchemaMigrator migrator = new SchemaMigrator(stopped.dataSource(), track);
          migrator.upgradeSchema();
          if (!SchemaSnapshot.of(stopped.dataSource(), track).equals(newInstall)) {
            problems.add(where + ": the schema is not a new install's");
          }
        } catch (RuntimeException e) {
          problems.add(where + ": " + e.getMessage());
        }
      }
      previous = step.getKey();
    }
    assertThat(problems).isEmpty();
  }

  /**
   * A first install that stopped in step 1 leaves some of its tables on H2 and MySQL, and on H2 and
   * PostgreSQL may lack an index that the step creates in a statement of its own: the rerun
   * completes it. A table without one of its parts is not what a stopped run leaves, and step 1
   * can't add it, so the run refuses and keeps the failed record.
   */
  @ParameterizedTest
  @CsvSource({
    "DROP TABLE uc_volumes, true",
    "ALTER TABLE uc_catalogs DROP COLUMN comment, false",
    "ALTER TABLE uc_columns DROP CONSTRAINT FK1xslfe25li3uopodup6mylm3l, false",
    "SEPARATE_INDEX, true",
    "PRIMARY_KEY, false"
  })
  void rerunsTheFirstStepWhenItsRunStoppedPartWay(String change, boolean completes) {
    UpgradeTestUtils.migrateTo(db, "1");
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    UpgradeTestUtils.execute(
        db,
        switch (change) {
          case "SEPARATE_INDEX" ->
              kind == DatabaseKind.MYSQL
                  ? "DROP INDEX idx_name ON uc_tables"
                  : "DROP INDEX idx_name";
          case "PRIMARY_KEY" ->
              kind == DatabaseKind.POSTGRESQL
                  ? "ALTER TABLE uc_catalogs DROP CONSTRAINT uc_catalogs_pkey"
                  : "ALTER TABLE uc_catalogs DROP PRIMARY KEY";
          default ->
              kind == DatabaseKind.MYSQL
                  ? change.replace("DROP CONSTRAINT", "DROP FOREIGN KEY")
                  : change;
        });
    UpgradeTestUtils.execute(
        db,
        "UPDATE %1$suc_schema_history%1$s SET %1$ssuccess%1$s = false WHERE %1$sversion%1$s = '1'"
            .formatted(identifierQuote(db.dataSource())));
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());

    // On MySQL, step 1 creates every index inside its table's statement.
    if (completes && !(change.equals("SEPARATE_INDEX") && kind == DatabaseKind.MYSQL)) {
      assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
      assertThat(SchemaSnapshot.of(db.dataSource()))
          .isEqualTo(UpgradeTestUtils.freshInstallSnapshot());
    } else {
      assertThatThrownBy(migrator::upgradeSchema)
          .hasMessageContaining("neither the schema of version 0 nor that of version 1");
      assertThat(failedRecords()).isOne();
    }
  }

  /**
   * Adopting a database at the last step's schema stopped at the history record of the build's
   * first, second or third step: after Flyway created the history table, with the steps before that
   * one recorded. The rerun records the remaining steps. {@code stoppedRecord} counts the inserts
   * into the history table that the watched pool sees, and each is a step's record: the rerun
   * records {@code stoppedRecord - 1} steps fewer than the build has.
   */
  @ParameterizedTest
  @CsvSource({"1", "2", "3"})
  void adoptsAgainAfterAnAdoptionStoppedAtAStepsRecord(int stoppedRecord) {
    SchemaMigrator built = new SchemaMigrator(db.dataSource(), NEXT_RELEASE);
    int steps = built.upgradeSchema();
    UpgradeTestUtils.execute(
        db, "DROP TABLE %1$suc_schema_history%1$s".formatted(identifierQuote(db.dataSource())));
    AtomicInteger inserts = new AtomicInteger();
    DataSource stopping =
        UpgradeTestUtils.watched(
            db.dataSource(),
            (sql, prepared) -> {
              if (sql.toLowerCase(Locale.ROOT).matches("(?s)\\s*insert into .*uc_schema_history.*")
                  && inserts.incrementAndGet() == stoppedRecord) {
                throw new SQLException("Test: the run stops here");
              }
              return sql;
            });
    assertThatThrownBy(new SchemaMigrator(stopping, NEXT_RELEASE)::upgradeSchema)
        .hasStackTraceContaining("Test: the run stops here");

    List<String> sent = new CopyOnWriteArrayList<>();
    SchemaMigrator migrator = new SchemaMigrator(sending(sent), NEXT_RELEASE);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isZero();
    assertThat(out.toString(StandardCharsets.UTF_8)).doesNotContain("will run");
    assertThat(migrator.upgradeSchema()).isEqualTo(steps - (stoppedRecord - 1));
    assertThat(sent)
        .noneMatch(sql -> isStep1(sql) || isStep2(sql) || sql.contains("uc_test_only_step"));
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
  }

  @Test
  void checksAnEmptyDatabaseWithoutChangingIt() {
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isZero();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .containsPattern("\\| V1 +\\| baseline 0 7 +\\| will run +\\|")
        .endsWith("The schema allows the upgrade: --upgrade-schema would run the steps above.\n");
    assertThat(migrator.state()).isEqualTo(SchemaState.EMPTY);
  }

  @Test
  void checksAFailedStepAsOneToRunAgain() {
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), NEXT_RELEASE);
    migrator.upgradeSchema();
    UpgradeTestUtils.execute(db, "DROP TABLE uc_test_only_step");
    String failed =
        historyUpdate("UPDATE %1$suc_schema_history%1$s SET %1$ssuccess%1$s = false WHERE");
    UpgradeTestUtils.execute(db, failed);
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isZero();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .containsPattern("\\| V1000 +\\| test only step +\\| will run +\\|");
    // The failed record is still there: the check changes nothing.
    assertThat(failedRecords()).isOne();
  }

  @Test
  void checksAVersionedDatabaseWithAPendingStep() {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), NEXT_RELEASE);
    String recorded = migrator.recordedVersion();
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isZero();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .containsPattern("\\| V1000 +\\| test only step +\\| will run +\\|");
    assertThat(migrator.recordedVersion()).isEqualTo(recorded);
  }

  @Test
  void checksADatabaseWhoseSchemaDiffers() {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    UpgradeTestUtils.execute(db, "ALTER TABLE uc_catalogs ADD extra INT");
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(
            new SchemaMigrator(db.dataSource())
                .checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8)))
        .isOne();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("unexpected column uc_catalogs.extra ")
        .endsWith("The schema does not allow the upgrade.\n");
  }

  @ParameterizedTest
  @EnumSource(NotCurrent.class)
  void serverRefusesToStartOnADatabaseNotAtThisReleasesSchema(NotCurrent database) {
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), NEXT_RELEASE);
    String q = identifierQuote(db.dataSource());
    String history = "UPDATE %1$suc_schema_history%1$s SET ".formatted(q);
    switch (database) {
      case PENDING -> new SchemaMigrator(db.dataSource()).upgradeSchema();
      case FAILED_STEP -> {
        migrator.upgradeSchema();
        UpgradeTestUtils.execute(db, historyUpdate(history + "%1$ssuccess%1$s = false WHERE"));
      }
      case EDITED_STEP -> {
        migrator.upgradeSchema();
        UpgradeTestUtils.execute(
            db,
            (history + "%1$schecksum%1$s = %1$schecksum%1$s + 1 WHERE %1$sversion%1$s = '2'")
                .formatted(q));
      }
      case STEP_MISSING_BELOW -> {
        migrator.upgradeSchema();
        UpgradeTestUtils.execute(
            db, "DELETE FROM %1$suc_schema_history%1$s WHERE %1$sversion%1$s = '2'".formatted(q));
      }
      case AHEAD -> {
        migrator.upgradeSchema();
        migrator = new SchemaMigrator(db.dataSource());
      }
      case SCHEMA_DIFFERS -> {
        migrator.upgradeSchema();
        UpgradeTestUtils.execute(db, "ALTER TABLE uc_catalogs ADD extra INT");
      }
    }

    assertThatThrownBy(migrator::requireCurrentSchema)
        .hasMessageContaining(
            switch (database) {
              case AHEAD -> "newer than this release";
              case SCHEMA_DIFFERS -> "unexpected column uc_catalogs.extra ";
              case EDITED_STEP, STEP_MISSING_BELOW ->
                  "Run the release that applied the steps, or restore the backup";
              default -> "bin/start-uc-server --upgrade-schema";
            });
    if (database == NotCurrent.EDITED_STEP || database == NotCurrent.STEP_MISSING_BELOW) {
      // --upgrade-schema refuses a history that fails Flyway's validation, so it is no advice.
      assertThatThrownBy(migrator::requireCurrentSchema)
          .hasMessageNotContaining("--upgrade-schema")
          .hasMessageNotContaining("--check-schema");
    }
  }

  /** Databases the server refuses to start on, for a release that ends at step 1000. */
  private enum NotCurrent {
    /** Step 1000 is not applied. */
    PENDING,
    /** Step 1000 failed (H2, MySQL). */
    FAILED_STEP,
    /** Step 2 was edited after it ran. */
    EDITED_STEP,
    /** Step 2 is not recorded, below the recorded step 1000. */
    STEP_MISSING_BELOW,
    /** The database is at step 1000, after this release's last step. */
    AHEAD,
    /** The history records step 1000, but the schema has a column no step adds. */
    SCHEMA_DIFFERS
  }

  @Test
  void refusesAStepWhenTheSchemaIsNeitherBeforeNorAfterIt() {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    UpgradeTestUtils.execute(db, "ALTER TABLE uc_catalogs ADD extra INT");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), NEXT_RELEASE);

    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining("so schema step 1000 can't run")
        .hasMessageContaining("unexpected column uc_catalogs.extra ")
        .hasMessageContaining("bin/start-uc-server --upgrade-schema")
        .hasMessageNotContaining("must be started once on a 0.7.0 server first");
    assertThat(migrator.recordedVersion())
        .isEqualTo(new SchemaMigrator(db.dataSource()).latestVersion());
  }

  @Test
  void upgradesAVersionedDatabase() {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), NEXT_RELEASE);
    assertThat(migrator.state()).isEqualTo(SchemaState.PENDING);

    assertThat(migrator.upgradeSchema()).isOne();
    assertThat(migrator.recordedVersion()).isEqualTo("1000");
  }

  /**
   * Steps 42 to 45 make the users, groups and memberships that exist before it the admin's: owner
   * {@code admin}, and every membership in the admin's list.
   */
  @Test
  void ownershipStepGivesExistingRowsToTheAdmin() throws SQLException {
    UpgradeTestUtils.migrateTo(db, "41");
    String user = idLiteral("00000000-0000-0000-0000-000000000001");
    String group = idLiteral("00000000-0000-0000-0000-000000000002");
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_users (id, name, email, state, created_at) VALUES ("
            + user
            + ", 'Alice', 'alice@localhost', 'ENABLED', CURRENT_TIMESTAMP)");
    UpgradeTestUtils.execute(
        db, "INSERT INTO uc_groups (id, display_name) VALUES (" + group + ", 'data-eng')");
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_group_members (group_id, user_id) VALUES (" + group + ", " + user + ")");

    UpgradeTestUtils.migrateTo(db, "45");

    assertThat(queryOne("SELECT owner FROM uc_users")).isEqualTo("admin");
    assertThat(queryOne("SELECT owner FROM uc_groups")).isEqualTo("admin");
    assertThat(queryOne("SELECT COUNT(*) FROM uc_group_members WHERE admin_added = TRUE"))
        .isEqualTo("1");
    assertThat(queryOne("SELECT COUNT(*) FROM uc_group_members WHERE idp_added = FALSE"))
        .isEqualTo("1");
    assertThat(queryOne("SELECT COUNT(*) FROM uc_group_members")).isEqualTo("1");
  }

  /** An id as an SQL literal: MySQL keeps ids as binary(16). */
  private String idLiteral(String id) {
    return DatabaseKind.of(db.dataSource()) == DatabaseKind.MYSQL
        ? "UNHEX('" + id.replace("-", "") + "')"
        : "'" + id + "'";
  }

  /** The first column of the one row {@code sql} returns, as a string. */
  private String queryOne(String sql) throws SQLException {
    try (Connection connection = db.dataSource().getConnection();
        java.sql.Statement statement = connection.createStatement();
        java.sql.ResultSet rows = statement.executeQuery(sql)) {
      assertThat(rows.next()).as(sql).isTrue();
      return rows.getString(1);
    }
  }

  /** The real launcher mints a SCIM token on a database the upgrade has brought to this release. */
  @Test
  void launcherMintsAScimTokenOnAnUpgradedDatabase(@TempDir Path root) throws Exception {
    Path source = Path.of("bin", "uc-admin-token").toAbsolutePath();
    if (!Files.isRegularFile(source)) {
      source = Path.of("..", "bin", "uc-admin-token").toAbsolutePath().normalize();
    }
    Path script = root.resolve("bin/uc-admin-token");
    Files.createDirectories(script.getParent());
    Files.copy(source, script);
    assertThat(script.toFile().setExecutable(true)).isTrue();
    Path classpath = root.resolve("server/target/classpath");
    Files.createDirectories(classpath.getParent());
    Files.writeString(classpath, System.getProperty("java.class.path"));

    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    KeyPair keyPair = generator.generateKeyPair();
    Path conf = root.resolve("etc/conf");
    Files.createDirectories(conf);
    Files.write(conf.resolve("private_key.der"), keyPair.getPrivate().getEncoded());
    Files.writeString(conf.resolve("server.properties"), "");
    String url = "jdbc:h2:file:" + root.resolve("h2db");
    Files.writeString(
        conf.resolve("hibernate.properties"),
        "hibernate.connection.driver_class=org.h2.Driver\nhibernate.connection.url="
            + url
            + "\nhibernate.hbm2ddl.auto=update\n");
    org.h2.jdbcx.JdbcDataSource dataSource = new org.h2.jdbcx.JdbcDataSource();
    dataSource.setURL(url);
    new SchemaMigrator(dataSource).upgradeSchema();
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          "INSERT INTO uc_users (id, name, email, external_id, state, created_at) VALUES"
              + " ('00000001-0000-0000-0000-000000000000', 'Okta', 'okta-scim', NULL, 'ENABLED',"
              + " CURRENT_TIMESTAMP)");
    }

    Process process =
        new ProcessBuilder(
                script.toString(),
                "--scim-principal",
                "okta-scim",
                "--idp",
                "okta",
                "--lifetime",
                "P1D")
            .directory(root.toFile())
            .redirectErrorStream(true)
            .start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);

    assertThat(process.waitFor()).as(output).isZero();
    Algorithm algorithm =
        Algorithm.RSA512((RSAPublicKey) keyPair.getPublic(), (RSAPrivateKey) keyPair.getPrivate());
    DecodedJWT token = JWT.require(algorithm).build().verify(output.trim());
    assertThat(token.getSubject()).isEqualTo("00000001-0000-0000-0000-000000000000");
    assertThat(token.getClaim("type").asString()).isEqualTo("SCIM");
    assertThat(token.getClaim("idp").asString()).isEqualTo("okta");
    assertThat(token.getExpiresAtAsInstant()).isNotNull();
  }

  @Test
  void scimTokenMintRefusesADatabaseNotAtThisRelease() {
    UpgradeTestUtils.migrateTo(db, "2");
    // As etc/conf/hibernate.properties sets it.
    Properties properties = db.hibernateProperties();
    properties.setProperty("hibernate.hbm2ddl.auto", "update");
    properties.remove("hibernate.hbm2ddl.halt_on_error");
    String[] args = {"--scim-principal", "okta-scim", "--idp", "okta", "--lifetime", "P90D"};
    // The token is never signed: the mint stops before.
    Algorithm algorithm = Algorithm.none();

    assertThatThrownBy(() -> AdminTokenCommand.createScimToken(args, algorithm, properties))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("schema is at version 2, and this release needs version")
        .hasMessageContaining("bin/start-uc-server --upgrade-schema");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator) - 2);
    // On the upgraded database, the mint gets past the schema check to the user.
    assertThatThrownBy(() -> AdminTokenCommand.createScimToken(args, algorithm, properties))
        .isInstanceOf(BaseException.class)
        .hasMessage("User not found: okta-scim");

    // A database of a newer release: the upgrade refuses it too.
    new SchemaMigrator(db.dataSource(), NEXT_RELEASE).upgradeSchema();
    assertThatThrownBy(() -> AdminTokenCommand.createScimToken(args, algorithm, properties))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "The schema is newer than this release (version 1000, this release ends at "
                + releaseSteps(migrator)
                + "). Run the newer release.");

    // An in-memory database lives only in the server's process.
    Properties inMemory = db.hibernateProperties();
    inMemory.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
    inMemory.setProperty("hibernate.connection.url", "jdbc:h2:mem:scim_token_mint");
    assertThatThrownBy(() -> AdminTokenCommand.createScimToken(args, algorithm, inMemory))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "The configured database is in memory, so bin/uc-admin-token can't reach the"
                + " server's users: the server sets up an in-memory database itself.");
  }

  @ParameterizedTest
  @CsvSource({"EDITED_STEP", "SCHEMA_DIFFERS"})
  void scimTokenMintRefusesInvalidCurrentSchema(String problem) {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    if (problem.equals("EDITED_STEP")) {
      UpgradeTestUtils.execute(
          db,
          ("UPDATE %1$suc_schema_history%1$s SET %1$schecksum%1$s = %1$schecksum%1$s + 1"
                  + " WHERE %1$sversion%1$s = '1'")
              .formatted(identifierQuote(db.dataSource())));
    } else {
      UpgradeTestUtils.execute(db, "ALTER TABLE uc_catalogs ADD extra INT");
    }
    String[] args = {"--scim-principal", "okta-scim", "--idp", "okta", "--lifetime", "P90D"};

    assertThatThrownBy(
            () ->
                AdminTokenCommand.createScimToken(args, Algorithm.none(), db.hibernateProperties()))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void scimTokenMintDoesNotCreateAMistypedH2Database(@TempDir Path dir) {
    Properties properties = db.hibernateProperties();
    properties.remove("hibernate.hikari.dataSourceClassName");
    properties.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
    properties.setProperty("hibernate.connection.url", "jdbc:h2:file:" + dir + "/typo");
    String[] args = {"--scim-principal", "okta-scim", "--idp", "okta", "--lifetime", "P90D"};

    assertThatThrownBy(() -> AdminTokenCommand.createScimToken(args, Algorithm.none(), properties))
        .hasMessageContaining("H2 database file that hibernate.connection.url names is not found");
    assertThat(dir).isEmptyDirectory();
  }

  @Test
  void setsUpADatabaseNextToAnotherApplicationsTables() {
    UpgradeTestUtils.execute(db, "CREATE TABLE orders (id INT)");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThat(migrator.state()).isEqualTo(SchemaState.EMPTY);

    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
    // The other table is left alone.
    UpgradeTestUtils.execute(db, "SELECT id FROM orders");
  }

  /**
   * Another application's object holds a name that step 1 gives a table, an index or a constraint,
   * in a namespace that the database shares between tables. {@code clashesOn} names the databases
   * where it does, and {@code name} the name; on the others the upgrade goes through.
   */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "CREATE INDEX idx_name ON other_app (x) | H2 POSTGRESQL | idx_name",
        "CREATE TABLE idx_name (x INT) | POSTGRESQL | idx_name",
        "CREATE VIEW idx_name AS SELECT x FROM other_app | POSTGRESQL | idx_name",
        "ALTER TABLE other_app ADD CONSTRAINT idx_name UNIQUE (x) | POSTGRESQL | idx_name",
        "CREATE INDEX uc_tables_pkey ON other_app (x) | POSTGRESQL | uc_tables_pkey",
        "CREATE INDEX UKknh5y40jwdrv7qixutbl6c96r ON other_app (x)"
            + " | POSTGRESQL | ukknh5y40jwdrv7qixutbl6c96r",
        "ALTER TABLE other_app ADD CONSTRAINT uc_users_external_id_key UNIQUE (x)"
            + " | H2 POSTGRESQL | uc_users_external_id_key",
        "ALTER TABLE other_app ADD CONSTRAINT FKegal88myrpa6m0jle9iv4p37t CHECK (x > 0)"
            + " | H2 | fkegal88myrpa6m0jle9iv4p37t",
        "ALTER TABLE other_app ADD CONSTRAINT FKegal88myrpa6m0jle9iv4p37t"
            + " FOREIGN KEY (x) REFERENCES other_parent (id)"
            + " | H2 MYSQL | fkegal88myrpa6m0jle9iv4p37t",
        "CREATE INDEX FKegal88myrpa6m0jle9iv4p37t ON other_app (x)"
            + " | '' | fkegal88myrpa6m0jle9iv4p37t",
        "CREATE VIEW uc_catalogs AS SELECT x FROM other_app | H2 POSTGRESQL MYSQL | uc_catalogs",
        "CREATE SEQUENCE uc_catalogs | POSTGRESQL | uc_catalogs",
        "CREATE INDEX uc_catalogs ON other_app (x) | POSTGRESQL | uc_catalogs",
        "CREATE VIEW uc_catalogs_pkey AS SELECT x FROM other_app | POSTGRESQL | uc_catalogs_pkey",
        "CREATE SEQUENCE uc_catalogs_pkey | POSTGRESQL | uc_catalogs_pkey",
        "CREATE VIEW uc_users_external_id_key AS SELECT x FROM other_app"
            + " | POSTGRESQL | uc_users_external_id_key",
        "CREATE SYNONYM uc_catalogs FOR other_app | H2 | uc_catalogs",
        "CREATE TABLE uc_catalogs (x INT) PARTITION BY RANGE (x) | POSTGRESQL | uc_catalogs",
        "CREATE TYPE uc_catalogs AS ENUM ('a') | POSTGRESQL | uc_catalogs",
        "CREATE DOMAIN uc_catalogs AS INT | POSTGRESQL | uc_catalogs",
        "CREATE DOMAIN uc_catalogs AS INT | '' | uc_catalogs",
        "CREATE TYPE uc_catalogs_pkey AS ENUM ('a') | '' | uc_catalogs_pkey",
        "CREATE TYPE uc_catalogs AS (a INT) | POSTGRESQL | uc_catalogs",
        "CREATE MATERIALIZED VIEW uc_catalogs AS SELECT x FROM other_app"
            + " | POSTGRESQL | uc_catalogs",
        "CREATE MATERIALIZED VIEW uc_catalogs_pkey AS SELECT x FROM other_app"
            + " | POSTGRESQL | uc_catalogs_pkey",
        "CREATE VIEW unrelated_view AS SELECT x FROM other_app | '' | unrelated_view",
      })
  void refusesWhenAnotherApplicationsObjectTookAStepsName(
      String object, String clashesOn, String name) {
    assumeFalse(
        object.startsWith("CREATE SEQUENCE") && db.jdbcUrl().startsWith("jdbc:mysql:"),
        "MySQL has no sequences");
    // Each statement is only supported by the databases that can clash on it or that accept it.
    String upper = object.toUpperCase(java.util.Locale.ROOT);
    boolean h2 = db.jdbcUrl().startsWith("jdbc:h2:");
    boolean postgres = db.jdbcUrl().startsWith("jdbc:postgresql:");
    assumeFalse(upper.startsWith("CREATE SYNONYM") && !h2, "SYNONYM is H2 only");
    assumeFalse(
        (upper.startsWith("CREATE TYPE")
                || upper.contains("PARTITION BY")
                || upper.startsWith("CREATE MATERIALIZED VIEW"))
            && !postgres,
        "PostgreSQL only");
    assumeFalse(
        upper.startsWith("CREATE DOMAIN") && !clashesOn.isEmpty() && !postgres,
        "PostgreSQL's DOMAIN row");
    assumeFalse(upper.startsWith("CREATE DOMAIN") && clashesOn.isEmpty() && !h2, "H2's DOMAIN row");
    UpgradeTestUtils.execute(db, "CREATE TABLE other_parent (id INT PRIMARY KEY)");
    UpgradeTestUtils.execute(db, "CREATE TABLE other_app (x INT)");
    UpgradeTestUtils.execute(db, object);
    String database =
        db.jdbcUrl().startsWith("jdbc:h2:")
            ? "H2"
            : db.jdbcUrl().startsWith("jdbc:postgresql:") ? "POSTGRESQL" : "MYSQL";
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int check = migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8));

    if (!List.of(clashesOn.split(" ")).contains(database)) {
      assertThat(check).isZero();
      assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
      return;
    }
    assertThat(check).isOne();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("Schema step 1 creates a table, index or constraint named " + name)
        .contains("which is not Unity Catalog's");
    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining("Schema step 1 creates a table, index or constraint named");
    // Refused before the step ran: nothing to restore.
    assertThat(migrator.state()).isEqualTo(SchemaState.EMPTY);
  }

  /**
   * {@code fromBaseline}: a 0.7.0 database without schema history, so that step 2 and the steps
   * after it are all pending and step 2 is simulated first; otherwise only the steps after 2 are
   * pending. {@code onOtherTable}: another application's table has a constraint of the dropped
   * name; PostgreSQL's constraint names are per table, so that is not the constraint that the step
   * drops.
   */
  @ParameterizedTest
  @CsvSource({"false, false", "true, false", "false, true", "true, true"})
  void refusesAStepThatDropsAConstraintTheDatabaseNoLongerHasByThatName(
      boolean fromBaseline, boolean onOtherTable) {
    assumeTrue(db.jdbcUrl().startsWith("jdbc:postgresql:"), "Step 3 drops a CHECK by name there");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    if (fromBaseline) {
      UpgradeTestUtils.createBaselineSchema(db);
    } else {
      // Step 3 is then the newest step applied, whatever steps come after it.
      UpgradeTestUtils.migrateTo(db, "3");
    }
    UpgradeTestUtils.execute(
        db,
        "ALTER TABLE uc_credentials DROP CONSTRAINT uc_credentials_credential_type_check,"
            + " ADD CONSTRAINT renamed_type_check CHECK (credential_type IN ('AWS_IAM_ROLE'))");
    if (onOtherTable) {
      UpgradeTestUtils.execute(db, "CREATE TABLE other_app (x INT)");
      UpgradeTestUtils.execute(
          db,
          "ALTER TABLE other_app ADD CONSTRAINT uc_credentials_credential_type_check"
              + " CHECK (x > 0)");
    }
    if (!fromBaseline) {
      // Every step after 2 pending, so that a later step cannot be applied ahead of step 3.
      UpgradeTestUtils.execute(
          db, "DELETE FROM uc_schema_history WHERE CAST(version AS INTEGER) > 2");
    }
    String recorded = migrator.recordedVersion();
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isOne();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("Schema step 3 drops the constraint uc_credentials_credential_type_check");
    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining("Schema step 3 drops the constraint")
        .hasMessageContaining("uc_credentials_credential_type_check");
    // Refused before any step ran.
    assertThat(migrator.recordedVersion()).isEqualTo(recorded);
    assertThat(recorded).isEqualTo(fromBaseline ? null : "2");
  }

  /** A clash on a later step is refused by the upgrade as the check reports it: before any step. */
  @Test
  void refusesBeforeAnyStepWhenALaterStepsNameIsTaken() {
    UpgradeTestUtils.execute(db, "CREATE TABLE other_app (x INT)");
    UpgradeTestUtils.execute(db, "CREATE VIEW uc_test_only_step AS SELECT x FROM other_app");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), NEXT_RELEASE);
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isOne();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("Schema step 1000 creates a table, index or constraint named uc_test_only_step");
    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining("Schema step 1000 creates a table, index or constraint named");
    // Nothing ran, not even the steps before the one that clashes.
    assertThat(migrator.recordedVersion()).isNull();
  }

  @Test
  void refusesWhenAnotherApplicationsCheckTookV24Name() {
    UpgradeTestUtils.execute(db, "CREATE TABLE other_app (x INT)");
    UpgradeTestUtils.execute(
        db, "ALTER TABLE other_app ADD CONSTRAINT uc_functions_data_type_range CHECK (x > 0)");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int check = migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8));

    if (db.jdbcUrl().startsWith("jdbc:postgresql:")) {
      // PostgreSQL CHECK constraint names are per table, so another table's CHECK does not clash.
      assertThat(check).isZero();
      assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator));
      return;
    }
    assertThat(check).isOne();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains(
            "Schema step 24 creates a table, index or constraint named"
                + " uc_functions_data_type_range")
        .contains("which is not Unity Catalog's");
    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining(
            "Schema step 24 creates a table, index or constraint named"
                + " uc_functions_data_type_range");
    assertThat(migrator.state()).isEqualTo(SchemaState.EMPTY);
  }

  @Test
  void dropRangeCheckHandlesRenamedCheckConstraint() throws SQLException {
    UpgradeTestUtils.migrateTo(db, "23");
    DropRangeCheckMigration v25 = new V25__drop_old_function_data_type_check();
    try (Connection conn = db.dataSource().getConnection()) {
      v25.migrate(
          new org.flywaydb.core.api.migration.Context() {
            @Override
            public org.flywaydb.core.api.configuration.Configuration getConfiguration() {
              return null;
            }

            @Override
            public Connection getConnection() {
              return conn;
            }
          });
    }
    UpgradeTestUtils.execute(
        db,
        "ALTER TABLE uc_functions ADD CONSTRAINT custom_renamed_old_check"
            + " CHECK (data_type BETWEEN 0 AND 21)");

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator) - 23);
    assertThat(SchemaSnapshot.of(db.dataSource()))
        .isEqualTo(UpgradeTestUtils.freshInstallSnapshot());
  }

  @Test
  void dropRangeCheckRefusesZeroMatches() throws SQLException {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    DropRangeCheckMigration v25 = new V25__drop_old_function_data_type_check();
    assertThatThrownBy(() -> v25.verifySingleMatch(db.dataSource(), kind))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Expected exactly one CHECK constraint matching ")
        .hasMessageContaining(" on uc_functions, found []")
        .hasMessageNotContaining("%s");
    try (Connection conn = db.dataSource().getConnection()) {
      assertThatThrownBy(
              () ->
                  v25.migrate(
                      new org.flywaydb.core.api.migration.Context() {
                        @Override
                        public org.flywaydb.core.api.configuration.Configuration
                            getConfiguration() {
                          return null;
                        }

                        @Override
                        public Connection getConnection() {
                          return conn;
                        }
                      }))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Expected exactly one CHECK constraint matching ")
          .hasMessageContaining(" on uc_functions, found []")
          .hasMessageNotContaining("%s");
    }
  }

  @ParameterizedTest
  @CsvSource({
    "23, uc_functions, data_type",
    "23, uc_function_params, type_name",
    "25, uc_function_params, type_name",
  })
  void dropRangeCheckRefusesDuplicateChecksBeforeRunningPriorAddStep(
      String baseVersion, String table, String column) {
    UpgradeTestUtils.migrateTo(db, baseVersion);
    UpgradeTestUtils.execute(
        db,
        "ALTER TABLE %s ADD CONSTRAINT dup_old_check CHECK (%s BETWEEN 0 AND 21)"
            .formatted(table, column));

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isOne();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("Expected exactly one CHECK constraint matching ")
        .contains(" on " + table + ", found [")
        .containsIgnoringCase("dup_old_check")
        .doesNotContain("%s");
    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Expected exactly one CHECK constraint matching ")
        .hasMessageContaining(" on " + table + ", found [")
        .hasMessageNotContaining("%s");
    // Preflight refused before the add step ran, so the database stays at baseVersion untouched.
    assertThat(migrator.recordedVersion()).isEqualTo(baseVersion);
    assertThat(SchemaSnapshot.of(db.dataSource())).isEqualTo(migrator.expected(baseVersion));
  }

  @ParameterizedTest
  @CsvSource({
    "uc_functions, data_type, uc_functions_data_type_range",
    "uc_function_params, type_name, uc_function_params_type_name_range",
  })
  void refusesWhenUcTableAlreadyUsesReplacementCheckName(
      String table, String column, String replacementName) throws SQLException {
    UpgradeTestUtils.migrateTo(db, "23");
    DropRangeCheckMigration dropOld =
        table.equals("uc_functions")
            ? new V25__drop_old_function_data_type_check()
            : new V27__drop_old_function_param_type_name_check();
    try (Connection conn = db.dataSource().getConnection()) {
      dropOld.migrate(
          new org.flywaydb.core.api.migration.Context() {
            @Override
            public org.flywaydb.core.api.configuration.Configuration getConfiguration() {
              return null;
            }

            @Override
            public Connection getConnection() {
              return conn;
            }
          });
    }
    UpgradeTestUtils.execute(
        db,
        "ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s BETWEEN 0 AND 21)"
            .formatted(table, replacementName, column));

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isOne();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("creates the constraint " + replacementName + " on table " + table);
    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("creates the constraint " + replacementName + " on table " + table);
    assertThat(migrator.recordedVersion()).isEqualTo("23");
    assertThat(SchemaSnapshot.of(db.dataSource())).isEqualTo(migrator.expected("23"));
  }

  @Test
  void refusesWhenAnotherUcTableAlreadyUsesReplacementCheckName() throws SQLException {
    UpgradeTestUtils.migrateTo(db, "23");
    String targetName = "uc_function_params_type_name_range";
    boolean isMysql = db.jdbcUrl().startsWith("jdbc:mysql:");
    boolean isPostgres = db.jdbcUrl().startsWith("jdbc:postgresql:");
    if (isMysql) {
      String oldName;
      String clause;
      try (Connection conn = db.dataSource().getConnection();
          java.sql.Statement st = conn.createStatement();
          java.sql.ResultSet rs =
              st.executeQuery(
                  "SELECT tc.CONSTRAINT_NAME, cc.CHECK_CLAUSE"
                      + " FROM information_schema.TABLE_CONSTRAINTS tc"
                      + " JOIN information_schema.CHECK_CONSTRAINTS cc"
                      + " ON cc.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA"
                      + " AND cc.CONSTRAINT_NAME = tc.CONSTRAINT_NAME"
                      + " WHERE tc.CONSTRAINT_SCHEMA = DATABASE()"
                      + " AND tc.TABLE_NAME = 'uc_credentials'"
                      + " AND tc.CONSTRAINT_TYPE = 'CHECK'")) {
        assertThat(rs.next()).isTrue();
        oldName = rs.getString(1);
        clause = rs.getString(2);
      }
      UpgradeTestUtils.execute(db, "ALTER TABLE uc_credentials DROP CHECK `" + oldName + "`");
      UpgradeTestUtils.execute(
          db,
          "ALTER TABLE uc_credentials ADD CONSTRAINT " + targetName + " CHECK (" + clause + ")");
    } else {
      String oldName;
      String query =
          isPostgres
              ? "SELECT conname FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid"
                  + " JOIN pg_namespace n ON n.oid = c.connamespace"
                  + " WHERE n.nspname = current_schema() AND t.relname = 'uc_credentials'"
                  + " AND c.contype = 'c'"
              : "SELECT CONSTRAINT_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS"
                  + " WHERE CONSTRAINT_SCHEMA = SCHEMA() AND TABLE_NAME = 'UC_CREDENTIALS'"
                  + " AND CONSTRAINT_TYPE = 'CHECK'";
      try (Connection conn = db.dataSource().getConnection();
          java.sql.Statement st = conn.createStatement();
          java.sql.ResultSet rs = st.executeQuery(query)) {
        assertThat(rs.next()).isTrue();
        oldName = rs.getString(1);
      }
      UpgradeTestUtils.execute(
          db, "ALTER TABLE uc_credentials RENAME CONSTRAINT \"" + oldName + "\" TO " + targetName);
    }

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    if (isPostgres) {
      // PostgreSQL scopes constraint names per table, so another table's name does not collide.
      assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isZero();
      assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator) - 23);
    } else {
      assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isOne();
      assertThat(out.toString(StandardCharsets.UTF_8))
          .contains("creates the constraint " + targetName + " on table uc_function_params")
          .contains("table uc_credentials already has a constraint of that name");
      assertThatThrownBy(migrator::upgradeSchema)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(
              "creates the constraint " + targetName + " on table uc_function_params")
          .hasMessageContaining("table uc_credentials already has a constraint of that name");
      assertThat(migrator.recordedVersion()).isEqualTo("23");
      assertThat(SchemaSnapshot.of(db.dataSource())).isEqualTo(migrator.expected("23"));
    }
  }

  @Test
  void allowsUpgradeWhenRenamedOldCheckIsDroppedBeforeLaterStepReusesItsName() throws SQLException {
    UpgradeTestUtils.migrateTo(db, "23");
    try (Connection conn = db.dataSource().getConnection()) {
      new V25__drop_old_function_data_type_check()
          .migrate(
              new org.flywaydb.core.api.migration.Context() {
                @Override
                public org.flywaydb.core.api.configuration.Configuration getConfiguration() {
                  return null;
                }

                @Override
                public Connection getConnection() {
                  return conn;
                }
              });
    }
    // V25 drops this CHECK on uc_functions before V26 creates the same name on uc_function_params.
    UpgradeTestUtils.execute(
        db,
        "ALTER TABLE uc_functions ADD CONSTRAINT uc_function_params_type_name_range"
            + " CHECK (data_type BETWEEN 0 AND 21)");

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isZero();
    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator) - 23);
    assertThat(SchemaSnapshot.of(db.dataSource()))
        .isEqualTo(UpgradeTestUtils.freshInstallSnapshot());
  }

  @Test
  void allowsMysqlCheckWhenAnotherTableHasForeignKeyOfSameName() {
    assumeTrue(
        db.jdbcUrl().startsWith("jdbc:mysql:"),
        "only MySQL has separate schema-wide namespaces for FOREIGN KEY and CHECK constraints");
    UpgradeTestUtils.migrateTo(db, "23");
    UpgradeTestUtils.execute(db, "CREATE TABLE other_parent (id INT PRIMARY KEY)");
    UpgradeTestUtils.execute(
        db,
        "CREATE TABLE other_child (id INT PRIMARY KEY, pid INT,"
            + " CONSTRAINT uc_functions_data_type_range FOREIGN KEY (pid)"
            + " REFERENCES other_parent (id))");

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isZero();
    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator) - 23);
    assertThat(SchemaSnapshot.of(db.dataSource()))
        .isEqualTo(UpgradeTestUtils.freshInstallSnapshot());
  }

  @Test
  void dropRangeCheckDropsOldCheckSharingAForeignKeyName() throws SQLException {
    assumeTrue(
        db.jdbcUrl().startsWith("jdbc:mysql:"),
        "only MySQL allows a CHECK to share a foreign key's name");
    UpgradeTestUtils.migrateTo(db, "25");
    try (Connection conn = db.dataSource().getConnection()) {
      new V27__drop_old_function_param_type_name_check()
          .migrate(
              new org.flywaydb.core.api.migration.Context() {
                @Override
                public org.flywaydb.core.api.configuration.Configuration getConfiguration() {
                  return null;
                }

                @Override
                public Connection getConnection() {
                  return conn;
                }
              });
    }
    UpgradeTestUtils.execute(
        db,
        "ALTER TABLE uc_function_params ADD CONSTRAINT FKegal88myrpa6m0jle9iv4p37t"
            + " CHECK (type_name BETWEEN 0 AND 21)");

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThat(migrator.upgradeSchema()).isEqualTo(releaseSteps(migrator) - 25);
    assertThat(SchemaSnapshot.of(db.dataSource()))
        .isEqualTo(UpgradeTestUtils.freshInstallSnapshot());
  }

  @Test
  void refusesRepairedMySqlWhoseWidenedDataTypeCheckIsNotEnforced() {
    assumeTrue(db.jdbcUrl().startsWith("jdbc:mysql:"), "NOT ENFORCED checks are a MySQL feature");
    UpgradeTestUtils.migrateTo(db, "23");
    UpgradeTestUtils.execute(
        db,
        "ALTER TABLE uc_functions ADD CONSTRAINT uc_functions_data_type_range"
            + " CHECK (data_type BETWEEN 0 AND 23) NOT ENFORCED");

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(out, true, StandardCharsets.UTF_8))).isOne();
    assertThat(out.toString(StandardCharsets.UTF_8)).contains("not enforced");
    assertThatThrownBy(migrator::upgradeSchema).isInstanceOf(IllegalStateException.class);
    assertThat(migrator.recordedVersion()).isEqualTo("23");
  }

  @Test
  void unityCatalogsStepsCreateNoOpenSharingTable() {
    new SchemaMigrator(db.dataSource()).upgradeSchema();

    SchemaMigrator openSharing = new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING);
    assertThat(openSharing.state()).isEqualTo(SchemaState.EMPTY);
    assertThat(SchemaSnapshot.of(db.dataSource(), SchemaTrack.OPENSHARING))
        .isEqualTo(SchemaSnapshot.NONE);
  }

  @Test
  void openSharingsStepsCreateItsTablesWithAHistoryOfTheirOwn() {
    SchemaMigrator unityCatalog = new SchemaMigrator(db.dataSource());
    unityCatalog.upgradeSchema();
    String unityCatalogVersion = unityCatalog.recordedVersion();
    SchemaMigrator openSharing = new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING);

    assertThat(openSharing.upgradeSchema()).isEqualTo(openSharing.steps().size());
    assertThat(openSharing.state()).isEqualTo(SchemaState.CURRENT);
    assertThat(openSharing.steps()).first().isEqualTo("1");
    // Unity Catalog's history and schema are as they were.
    assertThat(unityCatalog.recordedVersion()).isEqualTo(unityCatalogVersion);
    unityCatalog.requireCurrentSchema();
    for (String table :
        List.of(
            "os_shares",
            "os_share_properties",
            "os_shared_data_objects",
            "os_share_permissions",
            "os_recipients",
            "os_recipient_tokens")) {
      // Each table exists and is empty.
      UpgradeTestUtils.execute(db, "SELECT 1 FROM " + table + " WHERE 1 = 0");
    }
  }

  /** The wording operators see on every upgrade, and may alert on. */
  @ParameterizedTest
  @EnumSource(SchemaTrack.class)
  void startRefusalNamesTheTrackThatIsBehind(SchemaTrack track) {
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), track);
    List<String> steps = migrator.steps();
    String behind = steps.get(steps.size() - 2);
    UpgradeTestUtils.migrateTo(db, track, behind);

    assertThatThrownBy(migrator::requireCurrentSchema)
        .hasMessage(
            "The database's "
                + track.displayName()
                + " schema is at version "
                + behind
                + ", and this release needs version "
                + migrator.latestVersion()
                + ". Stop every server of the previous release, run bin/start-uc-server"
                + " --upgrade-schema with this release, then start the server.");
  }

  /** Such as another application's table whose name starts with the track's prefix. */
  @Test
  void startRefusalOfTablesWithoutTheirHistoryPointsAtTheCheck() {
    UpgradeTestUtils.execute(db, "CREATE TABLE os_other (x INT)");

    assertThatThrownBy(
            new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING)::requireCurrentSchema)
        .hasMessageContaining("The database's OpenSharing schema is at version none")
        .hasMessageContaining("The database has os_* tables but no os_schema_history")
        .hasMessageContaining("bin/start-uc-server --check-schema");
  }

  /** Sharing can be turned on before or after any Unity Catalog upgrade. */
  @Test
  void openSharingsStepsRunAtAnyUnityCatalogVersion() {
    UpgradeTestUtils.migrateTo(db, "10");
    SchemaMigrator openSharing = new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING);
    openSharing.upgradeSchema();
    SchemaMigrator unityCatalog = new SchemaMigrator(db.dataSource());
    assertThat(unityCatalog.recordedVersion()).isEqualTo("10");

    unityCatalog.upgradeSchema();

    assertThat(unityCatalog.state()).isEqualTo(SchemaState.CURRENT);
    openSharing.requireCurrentSchema();
  }

  /** An OpenSharing step that can't run leaves Unity Catalog's history and schema alone. */
  @Test
  void refusalOfOpenSharingsStepsLeavesUnityCatalogsSchemaAlone() {
    SchemaMigrator unityCatalog = new SchemaMigrator(db.dataSource());
    unityCatalog.upgradeSchema();
    String unityCatalogVersion = unityCatalog.recordedVersion();
    UpgradeTestUtils.execute(db, "CREATE TABLE os_shares (x INT)");

    assertThatThrownBy(
            () -> new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING).upgradeSchema())
        .hasMessageContaining("schema step 1 can't run");
    assertThat(unityCatalog.recordedVersion()).isEqualTo(unityCatalogVersion);
    unityCatalog.requireCurrentSchema();
  }

  /**
   * A track's step index that is missing because another table's index has its name gets that clash
   * noted. Another track's tables are not the track's own; an unknown table of its own is a schema
   * difference instead.
   */
  @ParameterizedTest
  @CsvSource({
    "UNITY_CATALOG, uc_tables, idx_name, other_app, true",
    "UNITY_CATALOG, uc_tables, idx_name, os_other, true",
    "UNITY_CATALOG, uc_tables, idx_name, uc_other, false",
    "OPENSHARING, os_shares, idx_shares_owner_id, other_app, true",
    "OPENSHARING, os_shares, idx_shares_owner_id, uc_other, true",
    "OPENSHARING, os_shares, idx_shares_owner_id, os_other, false",
  })
  void notesAnotherApplicationsIndexOfTheNameOfAMissingOne(
      SchemaTrack track, String table, String index, String holder, boolean noted) {
    assumeFalse(db.jdbcUrl().startsWith("jdbc:mysql:"), "MySQL names indexes per table");
    new SchemaMigrator(db.dataSource(), track).upgradeSchema();
    UpgradeTestUtils.execute(db, "DROP INDEX " + index);
    UpgradeTestUtils.execute(db, "CREATE TABLE " + holder + " (x INT)");
    UpgradeTestUtils.execute(db, "CREATE INDEX " + index + " ON " + holder + " (x)");

    assertThatThrownBy(() -> new SchemaMigrator(db.dataSource(), track).upgradeSchema())
        .hasMessageContaining("missing index " + table + "." + index)
        .satisfies(
            e -> {
              String note =
                  "is used by table " + holder + ", so it could not be created on " + table;
              if (noted) {
                assertThat(e.getMessage())
                    .containsIgnoringCase(note)
                    .contains("drop the " + track.tablePrefix() + "* tables");
              } else {
                assertThat(e.getMessage())
                    .contains("unexpected table " + holder)
                    .doesNotContainIgnoringCase("is used by table");
              }
            });
  }

  /**
   * A step that creates its index only if no index has that name would skip it instead. Another
   * track's table is not the track's own, and neither is a partitioned table of its own prefix,
   * which the schema snapshot doesn't read.
   */
  @ParameterizedTest
  @CsvSource({
    "OPENSHARING, 7, idx_shares_owner_id, other_app, ''",
    "OPENSHARING, 7, idx_shares_owner_id, uc_other, ''",
    "OPENSHARING, 7, idx_shares_owner_id, os_other, PARTITION BY RANGE (x)",
    "UNITY_CATALOG, 23, idx_token_revocations_expires_at, os_other, ''",
    "UNITY_CATALOG, 23, idx_token_revocations_expires_at, uc_other, PARTITION BY RANGE (x)",
  })
  void refusesWhenAnotherApplicationsIndexTookAStepsIndexName(
      SchemaTrack track, int step, String index, String holder, String partitioning) {
    assumeFalse(db.jdbcUrl().startsWith("jdbc:mysql:"), "MySQL names indexes per table");
    assumeTrue(
        partitioning.isEmpty() || db.jdbcUrl().startsWith("jdbc:postgresql:"),
        "PostgreSQL's partitioned tables");
    String before = String.valueOf(step - 1);
    UpgradeTestUtils.migrateTo(db, track, before);
    UpgradeTestUtils.execute(db, "CREATE TABLE " + holder + " (x INT) " + partitioning);
    UpgradeTestUtils.execute(db, "CREATE INDEX " + index + " ON " + holder + " (x)");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), track);

    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining("Schema step " + step + " creates a table, index or constraint named")
        .hasMessageContaining(index + " on table " + holder);
    assertThat(migrator.recordedVersion()).isEqualTo(before);
  }

  @Test
  void readsOnlyTheConfiguredSchema() {
    assumeFalse(db.jdbcUrl().startsWith("jdbc:mysql:"), "MySQL has no schemas within a database");
    // In a metadata search, "_" matches any character: uc_a would also list ucxa's tables.
    UpgradeTestUtils.execute(db, "CREATE SCHEMA uc_a");
    UpgradeTestUtils.execute(db, "CREATE SCHEMA ucxa");
    UpgradeTestUtils.execute(db, "CREATE TABLE ucxa.uc_orders (id INT)");
    HikariConfig config = new HikariConfig();
    config.setDataSource(db.dataSource());
    config.setSchema(isH2() ? "UC_A" : "uc_a");
    try (HikariDataSource onUcA = new HikariDataSource(config)) {
      assertThat(new SchemaMigrator(onUcA).state()).isEqualTo(SchemaState.EMPTY);
    }
  }

  @Test
  void refusesARepeatableStepBeforeChangingTheDatabase() {
    SchemaMigrator migrator =
        new SchemaMigrator(db.dataSource(), List.of("classpath:db/test-steps/repeatable"));

    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining("This build has a repeatable schema step")
        .hasMessageContaining("R__test_only_step.sql");
    assertThat(migrator.state()).isEqualTo(SchemaState.EMPTY);
  }

  @Test
  void refusesAHistoryRepeatableStepAsAnUnknownStep() {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    // What another build that had a repeatable step leaves in the history.
    UpgradeTestUtils.execute(
        db,
        ("INSERT INTO %1$suc_schema_history%1$s (%1$sinstalled_rank%1$s, %1$sversion%1$s,"
                + " %1$sdescription%1$s, %1$stype%1$s, %1$sscript%1$s, %1$schecksum%1$s,"
                + " %1$sinstalled_by%1$s, %1$sexecution_time%1$s, %1$ssuccess%1$s)"
                + " VALUES (100, NULL, 'other', 'SQL', 'R__other.sql', 1, 'uc', 0, true)")
            .formatted(identifierQuote(db.dataSource())));

    assertThatThrownBy(new SchemaMigrator(db.dataSource())::upgradeSchema)
        .hasMessageContaining("schema history does not match")
        .hasMessageNotContaining("This build has a repeatable schema step");
  }

  @Test
  void refusesASchemaNewerThanThisRelease() {
    new SchemaMigrator(db.dataSource(), NEXT_RELEASE).upgradeSchema();
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThat(migrator.state()).isEqualTo(SchemaState.AHEAD);

    assertThatThrownBy(migrator::upgradeSchema).hasMessageContaining("newer than this release");
  }

  @ParameterizedTest
  @CsvSource({
    "jdbc:h2:file:{dir}/uc;AUTO_SERVER=TRUE,,",
    "jdbc:h2:file:{dir}/uc;AUTO_SERVER=1,,",
    "jdbc:h2:file:{dir}/uc;auto_server=yes,,",
    "jdbc:h2:file:{dir}/uc;AUTO\\_SERVER=TRUE,,",
    "jdbc:h2:tcp://localhost/{dir}/uc,,",
    "jdbc:h2:ssl://localhost/{dir}/uc,,",
    "jdbc:p6spy:h2:file:{dir}/uc;AUTO_SERVER=TRUE,,",
    "jdbc:h2:file:{dir}/uc,hibernate.hikari.dataSource.AUTO_SERVER,TRUE",
    "jdbc:h2:file:{dir}/uc,hibernate.hikari.dataSource.URL,jdbc:h2:tcp://localhost/{dir}/uc",
    ",hibernate.hikari.dataSource.URL,jdbc:h2:file:{dir}/uc;AUTO_SERVER=TRUE",
  })
  void refusesH2InServerMode(String url, String key, String value, @TempDir Path dir) {
    Properties properties = db.hibernateProperties();
    if (url == null) {
      // A pool set up by data source class: the URL is a data source property.
      properties.remove("hibernate.connection.url");
      properties.remove("hibernate.connection.driver_class");
      properties.setProperty("hibernate.hikari.dataSourceClassName", "org.h2.jdbcx.JdbcDataSource");
    } else {
      properties.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
      properties.setProperty("hibernate.connection.url", url.replace("{dir}", dir.toString()));
      if (key != null && key.endsWith(".URL")) {
        // Hikari then uses the data source class's URL, not the one above.
        properties.setProperty(
            "hibernate.hikari.dataSourceClassName", "org.h2.jdbcx.JdbcDataSource");
      }
    }
    if (key != null) {
      properties.setProperty(key, value.replace("{dir}", dir.toString()));
    }

    assertThatThrownBy(() -> SchemaMigrator.fromHibernateProperties(properties))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("H2 in server mode is not supported");
  }

  /**
   * The URL as {@code hibernate.connection.url}, with {@code IFEXISTS=FALSE}, or as the URL of a
   * pool set up by data source class.
   */
  @ParameterizedTest
  @CsvSource({"PLAIN", "IFEXISTS_FALSE", "DATA_SOURCE_URL", "WRAPPED"})
  void serverRefusesToStartOnAMissingH2FileWithoutCreatingIt(String form, @TempDir Path dir) {
    Properties properties = db.hibernateProperties();
    java.util.function.Consumer<String> setUrl =
        url -> {
          switch (form) {
            case "PLAIN" -> {
              properties.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
              properties.setProperty("hibernate.connection.url", url);
            }
            case "IFEXISTS_FALSE" -> {
              properties.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
              properties.setProperty("hibernate.connection.url", url + ";IFEXISTS=FALSE");
            }
            case "WRAPPED" -> {
              properties.setProperty(
                  "hibernate.connection.driver_class", WrappingDriver.class.getName());
              properties.setProperty(
                  "hibernate.connection.url",
                  WrappingDriver.PREFIX + url.substring("jdbc:".length()));
            }
            default -> {
              properties.remove("hibernate.connection.url");
              properties.remove("hibernate.connection.driver_class");
              properties.setProperty(
                  "hibernate.hikari.dataSourceClassName", "org.h2.jdbcx.JdbcDataSource");
              properties.setProperty("hibernate.hikari.dataSource.URL", url);
            }
          }
        };
    setUrl.accept("jdbc:h2:file:" + dir + "/typo");

    assertThatThrownBy(() -> SchemaMigrator.requireH2DatabaseExists(properties))
        .hasMessageContaining("H2 database file that hibernate.connection.url names is not found");
    assertThat(dir).isEmptyDirectory();

    // An existing file passes.
    setUrl.accept("jdbc:h2:file:" + dir + "/uc");
    try (SchemaMigrator migrator = SchemaMigrator.fromHibernateProperties(properties)) {
      migrator.upgradeSchema();
    }
    SchemaMigrator.requireH2DatabaseExists(properties);
  }

  @Test
  void runsStartingAtOnceInOneProcessTakeTurns() throws Exception {
    // As two servers on one in-memory database starting together; on H2 no lock call exists.
    CountDownLatch go = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      List<Future<Integer>> runs = new ArrayList<>();
      for (int i = 0; i < 2; i++) {
        runs.add(
            executor.submit(
                () -> {
                  go.await();
                  return new SchemaMigrator(db.dataSource()).upgradeSchema();
                }));
      }
      go.countDown();
      int applied = 0;
      for (Future<Integer> run : runs) {
        applied += run.get(1, TimeUnit.MINUTES);
      }
      SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
      assertThat(applied).isEqualTo(releaseSteps(migrator));
      assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void acceptsH2WithAutoServerOff(@TempDir Path dir) {
    Properties properties = db.hibernateProperties();
    properties.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
    properties.setProperty(
        "hibernate.connection.url", "jdbc:h2:file:" + dir + "/uc;AUTO_SERVER=OFF");

    try (SchemaMigrator migrator = SchemaMigrator.fromHibernateProperties(properties)) {
      assertThat(migrator.state()).isEqualTo(SchemaState.EMPTY);
    }
  }

  @Test
  void refusesPostgresqlWithoutACurrentSchema() {
    assumeFalse(!db.jdbcUrl().startsWith("jdbc:postgresql:"), "only PostgreSQL");
    HikariConfig config = new HikariConfig();
    config.setDataSource(db.dataSource());
    config.setSchema("no_such_schema");
    try (HikariDataSource noSchema = new HikariDataSource(config)) {
      assertThatThrownBy(() -> new SchemaMigrator(noSchema))
          .hasMessageContaining("The connection has no current schema")
          .hasMessageContaining("currentSchema");
    }
  }

  @Test
  void refusesUnityCatalogTablesThatTheSearchPathReachesLater() {
    assumeFalse(!db.jdbcUrl().startsWith("jdbc:postgresql:"), "only PostgreSQL");
    // The tables are in public; then a schema named after the user, first on the search_path,
    // becomes the current schema. Steps run there would hide the tables in public.
    UpgradeTestUtils.createBaselineSchema(db);
    UpgradeTestUtils.execute(
        db, "DO $$ BEGIN EXECUTE format('CREATE SCHEMA %I', current_user); END $$");

    assertThatThrownBy(() -> new SchemaMigrator(db.dataSource()))
        .hasMessageContaining("Unity Catalog tables are in schema public")
        .hasMessageContaining("set currentSchema in the JDBC URL");
    // A schema history alone, as a run that failed in its first step leaves, is no install.
    UpgradeTestUtils.execute(
        db,
        "DO $$ BEGIN EXECUTE format('CREATE TABLE %I.uc_schema_history (id INT)', current_user);"
            + " END $$");
    assertThatThrownBy(() -> new SchemaMigrator(db.dataSource()))
        .hasMessageContaining("Unity Catalog tables are in schema public");
  }

  @Test
  void upgradesTheCurrentSchemaWhenALaterSchemaHasAnOldCopy() {
    assumeFalse(!db.jdbcUrl().startsWith("jdbc:postgresql:"), "only PostgreSQL");
    // Unity Catalog is in the schema named after the user, first on the search_path; public keeps
    // an old copy of one of its tables.
    UpgradeTestUtils.execute(
        db, "DO $$ BEGIN EXECUTE format('CREATE SCHEMA %I', current_user); END $$");
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    UpgradeTestUtils.execute(db, "CREATE TABLE public.uc_tables (id INT)");

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThat(migrator.upgradeSchema()).isZero();
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
  }

  @Test
  void mysqlRunLocksAreScopedToTheDatabaseAndReleased() throws Exception {
    assumeTrue(DatabaseKind.of(db.dataSource()) == DatabaseKind.MYSQL, "only MySQL");
    try (TestDatabase other = TestDatabases.newEmptyDatabase();
        Connection connection = db.dataSource().getConnection();
        Connection otherConnection = other.dataSource().getConnection();
        PreparedStatement free = connection.prepareStatement("SELECT IS_FREE_LOCK(?)")) {
      String name = SchemaMigrator.RunLock.mysqlLockName(currentDatabase(connection));
      String otherName = SchemaMigrator.RunLock.mysqlLockName(currentDatabase(otherConnection));
      assertThat(name).hasSize(51).isNotEqualTo(otherName);
      free.setString(1, name);
      try (ResultSet result = free.executeQuery()) {
        assertThat(result.next()).isTrue();
        assertThat(result.getInt(1)).isEqualTo(1);
      }
      for (TestDatabase database : List.of(db, other)) {
        String lockName = database == db ? name : otherName;
        free.setString(1, lockName);
        try (SchemaMigrator.RunLock held =
            SchemaMigrator.RunLock.acquire(database.dataSource(), DatabaseKind.MYSQL)) {
          try (ResultSet result = free.executeQuery()) {
            assertThat(result.next()).isTrue();
            assertThat(result.getInt(1)).isZero();
          }
        }
        try (ResultSet result = free.executeQuery()) {
          assertThat(result.next()).isTrue();
          assertThat(result.getInt(1)).isEqualTo(1);
        }
      }
    }
  }

  @Test
  void mysqlRunLockMatchesEarlierBuild() throws Exception {
    assumeTrue(DatabaseKind.of(db.dataSource()) == DatabaseKind.MYSQL, "only MySQL");
    try (Connection connection = db.dataSource().getConnection()) {
      assumeTrue(connection.getMetaData().getDatabaseMajorVersion() == 8, "only MySQL 8");
      assertThat(SchemaMigrator.RunLock.mysqlLockName(currentDatabase(connection)))
          .isEqualTo(queryString(connection, "SELECT CONCAT('uc_migrate.', SHA1(DATABASE()))"));
    }
  }

  @Test
  void mysqlRunLockIsIndependentOfResultCharset() throws Exception {
    assumeTrue(DatabaseKind.of(db.dataSource()) == DatabaseKind.MYSQL, "only MySQL");
    String database = "uc_café中_" + UUID.randomUUID().toString().replace("-", "");
    try (Connection admin = db.dataSource().getConnection();
        Statement statement = admin.createStatement()) {
      statement.execute("CREATE DATABASE `" + database + "`");
      try {
        String url =
            db.jdbcUrl().substring(0, db.jdbcUrl().lastIndexOf('/') + 1)
                + URLEncoder.encode(database, StandardCharsets.UTF_8);
        Properties properties = db.hibernateProperties();
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(properties.getProperty("hibernate.connection.username"));
        config.setPassword(properties.getProperty("hibernate.connection.password"));
        HikariConfig latinConfig = new HikariConfig();
        latinConfig.setJdbcUrl(url + "?characterSetResults=latin1");
        latinConfig.setUsername(properties.getProperty("hibernate.connection.username"));
        latinConfig.setPassword(properties.getProperty("hibernate.connection.password"));
        try (HikariDataSource standard = new HikariDataSource(config);
            HikariDataSource latin = new HikariDataSource(latinConfig);
            Connection standardConnection = standard.getConnection();
            Connection latinConnection = latin.getConnection()) {
          assertThat(queryString(standardConnection, "SELECT DATABASE()")).isEqualTo(database);
          assertThat(queryString(latinConnection, "SELECT DATABASE()")).isNotEqualTo(database);
          byte[] standardName = currentDatabase(standardConnection);
          byte[] latinName = currentDatabase(latinConnection);
          assertThat(latinName).isEqualTo(standardName);
          String lockName = SchemaMigrator.RunLock.mysqlLockName(standardName);
          assertThat(SchemaMigrator.RunLock.mysqlLockName(latinName)).isEqualTo(lockName);
          if (standardConnection.getMetaData().getDatabaseMajorVersion() == 8) {
            assertThat(
                    queryString(
                        standardConnection, "SELECT CONCAT('uc_migrate.', SHA1(DATABASE()))"))
                .isEqualTo(lockName);
            assertThat(
                    queryString(latinConnection, "SELECT CONCAT('uc_migrate.', SHA1(DATABASE()))"))
                .isEqualTo(lockName);
          }
          CountDownLatch waiting = new CountDownLatch(1);
          DataSource watched =
              UpgradeTestUtils.watched(
                  latin,
                  (sql, prepared) -> {
                    if (isBlockingLock(sql)) {
                      waiting.countDown();
                    }
                    return sql;
                  });
          ExecutorService executor = Executors.newSingleThreadExecutor();
          try {
            Future<Boolean> other;
            try (SchemaMigrator.RunLock held =
                SchemaMigrator.RunLock.acquire(standard, DatabaseKind.MYSQL)) {
              other =
                  executor.submit(
                      () -> {
                        try (SchemaMigrator.RunLock acquired =
                            SchemaMigrator.RunLock.acquire(watched, DatabaseKind.MYSQL)) {
                          return true;
                        }
                      });
              assertThat(waiting.await(30, TimeUnit.SECONDS)).isTrue();
              assertThat(other.isDone()).isFalse();
            }
            assertThat(other.get(30, TimeUnit.SECONDS)).isTrue();
          } finally {
            executor.shutdownNow();
          }
        }
      } finally {
        statement.execute("DROP DATABASE `" + database + "`");
      }
    }
  }

  private static String queryString(Connection connection, String sql) throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery(sql)) {
      assertThat(result.next()).isTrue();
      return result.getString(1);
    }
  }

  private static byte[] currentDatabase(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("SELECT HEX(DATABASE())")) {
      assertThat(result.next()).isTrue();
      return HexFormat.of().parseHex(result.getString(1));
    }
  }

  @Test
  void mysqlRunLockRefusesAConnectionWithoutACurrentDatabase() {
    assumeTrue(DatabaseKind.of(db.dataSource()) == DatabaseKind.MYSQL, "only MySQL");
    AtomicInteger lockCalls = new AtomicInteger();
    DataSource noDatabase =
        UpgradeTestUtils.watched(
            db.dataSource(),
            (sql, prepared) -> {
              if (sql.contains("GET_LOCK(")) {
                lockCalls.incrementAndGet();
              }
              return sql.equals("SELECT HEX(DATABASE())") ? "SELECT NULL" : sql;
            });
    assertThatThrownBy(() -> SchemaMigrator.RunLock.acquire(noDatabase, DatabaseKind.MYSQL))
        .hasMessageContaining("Could not take the schema migration lock")
        .hasMessageContaining("the connection has no current database");
    assertThat(lockCalls).hasValue(0);
  }

  @Test
  void runsStartingAtOnceOnAnEmptyDatabaseTakeTurns() throws Exception {
    assumeFalse(isH2(), "H2 has no run lock");
    // The test holds the run lock, so both runs must wait for it before they change anything.
    CountDownLatch waitingInTheDatabase = new CountDownLatch(2);
    DataSource watched =
        withLockCall(
            SchemaMigratorTest::isBlockingLock,
            sql -> {
              waitingInTheDatabase.countDown();
              return sql;
            });
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      List<Future<Integer>> runs = new ArrayList<>();
      try (SchemaMigrator.RunLock held =
          SchemaMigrator.RunLock.acquire(db.dataSource(), DatabaseKind.of(db.dataSource()))) {
        for (int i = 0; i < 2; i++) {
          runs.add(executor.submit(() -> new SchemaMigrator(watched).upgradeSchema()));
        }
        assertThat(waitingInTheDatabase.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(new SchemaMigrator(db.dataSource()).state()).isEqualTo(SchemaState.EMPTY);
      }

      int applied = 0;
      for (Future<Integer> run : runs) {
        applied += run.get(1, TimeUnit.MINUTES);
      }
      SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
      assertThat(applied).isEqualTo(releaseSteps(migrator));
      assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void fixingDuplicatesWaitsForTheRunLock() throws Exception {
    assumeFalse(isH2(), "H2 has no run lock");
    CountDownLatch waitingInTheDatabase = new CountDownLatch(1);
    DataSource watched =
        withLockCall(
            SchemaMigratorTest::isBlockingLock,
            sql -> {
              waitingInTheDatabase.countDown();
              return sql;
            });
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<Integer> run;
      try (SchemaMigrator.RunLock held =
          SchemaMigrator.RunLock.acquire(db.dataSource(), DatabaseKind.of(db.dataSource()))) {
        run =
            executor.submit(
                () ->
                    new SchemaMigrator(watched)
                        .fixDuplicates(
                            new ByteArrayInputStream(new byte[0]),
                            new PrintStream(new ByteArrayOutputStream())));
        assertThat(waitingInTheDatabase.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(run.isDone()).isFalse();
      }
      assertThat(run.get(1, TimeUnit.MINUTES)).isZero();
    } finally {
      executor.shutdownNow();
    }
  }

  @ParameterizedTest
  @EnumSource(RefusedLock.class)
  void stopsWhenTheRunLockIsRefused(RefusedLock refused) {
    assumeFalse(isH2(), "H2 has no run lock");
    DataSource refusing =
        switch (refused) {
          case CALL_FAILS -> withLockCall(SchemaMigratorTest::isTryLock, sql -> null);
          case NOT_GRANTED ->
              withLockCall(
                  sql -> isTryLock(sql) || isBlockingLock(sql),
                  sql ->
                      "SELECT "
                          + (isTryLock(sql) ? "false" : "NULL")
                          + (sql.contains("?") ? " WHERE ? IS NOT NULL" : ""));
        };

    AbstractThrowableAssert<?, ? extends Throwable> thrown =
        assertThatThrownBy(new SchemaMigrator(refusing)::upgradeSchema)
            .hasMessageContaining("Could not take the schema migration lock");
    if (refused == RefusedLock.NOT_GRANTED) {
      thrown.hasMessageContaining("returned NULL");
    }
    assertThat(new SchemaMigrator(db.dataSource()).state()).isEqualTo(SchemaState.EMPTY);
  }

  /** How the database refuses the run lock. */
  private enum RefusedLock {
    /** The lock call fails. */
    CALL_FAILS,
    /** The lock is not granted: the blocking call returns NULL (on MySQL: interrupted). */
    NOT_GRANTED
  }

  @Test
  void stopsWhenTheLockIsNotReleased() {
    assumeFalse(isH2(), "H2 has no run lock");
    DataSource failing =
        withLockCall(
            sql -> sql.contains("pg_advisory_unlock(") || sql.equals("SELECT RELEASE_LOCK(?)"),
            sql -> null);

    // The connection that was discarded is not used again.
    AtomicBoolean discarded = new AtomicBoolean();
    AtomicInteger usedAfterwards = new AtomicInteger();
    DataSource watching =
        UpgradeTestUtils.proxy(
            DataSource.class,
            (p, m, a) -> {
              Object result = m.invoke(failing, a);
              if (!m.getName().equals("getConnection")) {
                return result;
              }
              Connection connection = (Connection) result;
              return UpgradeTestUtils.proxy(
                  Connection.class,
                  (pp, mm, aa) -> {
                    if (mm.getName().equals("abort")) {
                      discarded.set(true);
                    } else if (mm.getName().equals("setAutoCommit") && discarded.get()) {
                      usedAfterwards.incrementAndGet();
                    }
                    return mm.invoke(connection, aa);
                  });
            });

    assertThatThrownBy(new SchemaMigrator(watching)::upgradeSchema)
        .hasMessageContaining("Could not release the schema migration lock");
    assertThat(discarded).isTrue();
    assertThat(usedAfterwards).hasValue(0);
    // The lock's database session was closed, so a run on other connections takes it at once.
    try (HikariDataSource other = new HikariDataSource()) {
      Properties properties = db.hibernateProperties();
      other.setJdbcUrl(db.jdbcUrl());
      other.setUsername(properties.getProperty("hibernate.connection.username"));
      other.setPassword(properties.getProperty("hibernate.connection.password"));
      assertThat(
              assertTimeoutPreemptively(
                  Duration.ofSeconds(30), () -> new SchemaMigrator(other).upgradeSchema()))
          .isZero();
    }
  }

  /** The number of steps in this release: they are numbered 1, 2, 3 and so on. */
  static int releaseSteps(SchemaMigrator migrator) {
    return Integer.parseInt(migrator.latestVersion());
  }

  /** The DataSource class of {@code db}'s database. */
  private String dataSourceClass() {
    return switch (DatabaseKind.of(db.dataSource())) {
      case H2 -> "org.h2.jdbcx.JdbcDataSource";
      case POSTGRESQL -> "org.postgresql.ds.PGSimpleDataSource";
      case MYSQL -> "com.mysql.cj.jdbc.MysqlDataSource";
    };
  }

  private boolean isH2() {
    return db.jdbcUrl().startsWith("jdbc:h2:");
  }

  private static boolean isTryLock(String sql) {
    return sql.contains("pg_try_advisory_lock(") || sql.equals("SELECT GET_LOCK(?, 0)");
  }

  private static boolean isBlockingLock(String sql) {
    return sql.contains("pg_advisory_lock(") || sql.equals("SELECT GET_LOCK(?, -1)");
  }

  /**
   * {@code db}'s data source, but a run lock call that {@code matches} runs {@code rewrite}'s SQL
   * instead, or fails when that is {@code null}.
   */
  private DataSource withLockCall(Predicate<String> matches, UnaryOperator<String> rewrite) {
    return UpgradeTestUtils.watched(
        db.dataSource(),
        (sql, prepared) -> {
          if (!matches.test(sql)) {
            return sql;
          }
          String rewritten = rewrite.apply(sql);
          if (rewritten == null) {
            throw new SQLException("Test: the lock call failed");
          }
          return rewritten;
        });
  }

  /** The number of records of failed steps in {@code db}'s schema history. */
  private int failedRecords() {
    String sql =
        "SELECT COUNT(*) FROM %1$suc_schema_history%1$s WHERE %1$ssuccess%1$s = false"
            .formatted(identifierQuote(db.dataSource()));
    try (Connection connection = db.dataSource().getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(sql)) {
      rs.next();
      return rs.getInt(1);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * {@code sql} with {@code %1$s} the identifier quote, then the condition on step 1000's record.
   */
  private String historyUpdate(String sql) {
    return (sql + " %1$sversion%1$s = '1000'").formatted(identifierQuote(db.dataSource()));
  }

  /** {@code db}'s data source, adding each SQL statement it sends to {@code sent}. */
  private DataSource sending(List<String> sent) {
    return UpgradeTestUtils.watched(
        db.dataSource(),
        (sql, prepared) -> {
          sent.add(sql);
          return sql;
        });
  }

  /** Whether {@code sql} is a statement of step 1, which creates every table "if not exists". */
  private static boolean isStep1(String sql) {
    return sql.toLowerCase(Locale.ROOT).contains("create table if not exists uc_");
  }

  /** Whether {@code sql} is the statement of step 2, which widens uc_function_params.type_json. */
  private static boolean isStep2(String sql) {
    return sql.toLowerCase(Locale.ROOT).startsWith("alter table uc_function_params");
  }

  /** The quote for identifiers: Flyway's history table has quoted lower-case column names. */
  private static String identifierQuote(DataSource dataSource) {
    try (Connection connection = dataSource.getConnection()) {
      return connection.getMetaData().getIdentifierQuoteString();
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A driver that wraps the real one, like P6Spy's or AWS's: {@code jdbc:wrapper:h2:...}. */
  public static class WrappingDriver implements Driver {
    static final String PREFIX = "jdbc:wrapper:";

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
      return acceptsURL(url)
          ? DriverManager.getConnection("jdbc:" + url.substring(PREFIX.length()), info)
          : null;
    }

    @Override
    public boolean acceptsURL(String url) {
      return url.startsWith(PREFIX);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
      return new DriverPropertyInfo[0];
    }

    @Override
    public int getMajorVersion() {
      return 1;
    }

    @Override
    public int getMinorVersion() {
      return 0;
    }

    @Override
    public boolean jdbcCompliant() {
      return false;
    }

    @Override
    public java.util.logging.Logger getParentLogger() throws SQLFeatureNotSupportedException {
      throw new SQLFeatureNotSupportedException();
    }
  }
}
