package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Each release of {@link OldServer#releaseChain()}, oldest first, writes its copy of the {@link
 * DataSet} to one database; the current build's schema upgrade then brings it to a new install's
 * schema, and the current server reads every copy back. Only the current server reads them: a
 * release in between would only re-check releases that already shipped.
 *
 * <p>It builds and runs old servers' jars, so it runs only with {@code UC_TEST_UPGRADES=true}.
 */
public class RealUpgradeTest {

  /** The repair SQL for a database that a release before 0.7.0 set up, per database. */
  private static final String REPAIR = "db/repair-0.7.0/<database>.sql";

  @TempDatabase(empty = true)
  TestDatabase db;

  @Test
  @EnabledIfEnvironmentVariable(named = "UC_TEST_UPGRADES", matches = "true")
  void upgradesAndKeepsTheData(@TempDir Path workDir, @TempDir Path storageRoot) {
    List<String> chain = OldServer.releaseChain();
    assertThat(chain).as("no release tags found: git fetch --tags").isNotEmpty();
    List<DataSet> copies = new ArrayList<>();
    for (String release : chain) {
      DataSet copy = new DataSet(release, storageRoot);
      OldServer.run(release, db, workDir, storageRoot, copy::write);
      copies.add(copy);
    }

    new SchemaMigrator(db.dataSource()).upgradeSchema();
    try (TestServer server = TestServer.start(db, storageRoot, workDir.resolve("conf"))) {
      copies.forEach(copy -> copy.assertReadBack(server.apiClient()));
      // The upgraded database also stores what this release writes.
      DataSet current = new DataSet("HEAD", storageRoot);
      current.write(server.apiClient());
      current.assertReadBack(server.apiClient());
    }
  }

  /**
   * A database that release 0.4.0 set up and 0.7.0 then upgraded with Hibernate differs from
   * 0.7.0's own schema, so the schema upgrade refuses it and names the differences. (On such a
   * database 0.7.0 can't store a function with every parameter type.) The repair SQL that
   * docs/server/upgrades.md gives, as this test's copy of it ({@value #REPAIR}), removes them; the
   * upgrade then keeps what both releases wrote, and the current server stores and reads the whole
   * data set.
   */
  @Test
  @EnabledIfEnvironmentVariable(named = "UC_TEST_UPGRADES", matches = "true")
  void upgradesAnOlderDatabaseOnceItIsRepaired(@TempDir Path workDir, @TempDir Path storageRoot)
      throws ApiException {
    for (String release : List.of("v0.4.0", "v0.7.0")) {
      OldServer.run(release, db, workDir, storageRoot, api -> createCatalog(api, release));
    }

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThatThrownBy(migrator::upgradeSchema)
        .hasMessageContaining("differs from version 1 in:")
        .hasMessageContaining("unexpected check uc_functions ")
        .hasMessageContaining("unexpected check uc_function_params ");
    repair();
    migrator.upgradeSchema();

    try (TestServer server = TestServer.start(db, storageRoot, workDir.resolve("conf"))) {
      for (String release : List.of("v0.4.0", "v0.7.0")) {
        String name = catalogOf(release);
        assertThat(new CatalogsApi(server.apiClient()).getCatalog(name, false).getName())
            .isEqualTo(name);
      }
      DataSet data = new DataSet("HEAD", storageRoot);
      data.write(server.apiClient());
      data.assertReadBack(server.apiClient());
    }
  }

  /**
   * An H2 database that release 0.1.0 set up, such as the quickstart's sample database that each
   * release up to 0.7.0 shipped, differs from a database that 0.7.0 set up even after 0.7.0 ran on
   * it: its catalogs', schemas', tables' and volumes' names allow NULL, and 0.1.0's sample also
   * keeps the index idx_updated_at. The schema upgrade refuses it for these too; the repair SQL,
   * with the DROP INDEX that docs/server/upgrades.md gives only where the upgrade lists that index,
   * removes them, and the upgrade then keeps the sample data and what 0.7.0 wrote. Where the index
   * is not listed, another application's index of that name stays. Each distinct sample database
   * file that a release shipped is checked.
   */
  @ParameterizedTest
  @ValueSource(strings = {"v0.1.0", "v0.2.0", "v0.7.0"})
  @EnabledIfEnvironmentVariable(named = "UC_TEST_UPGRADES", matches = "true")
  void upgradesTheSampleDatabaseOnceItIsRepaired(
      String sampleRelease, @TempDir Path workDir, @TempDir Path storageRoot)
      throws ApiException, SQLException {
    String url = db.jdbcUrl();
    assumeTrue(url.startsWith("jdbc:h2:file:"), "the sample database is an H2 file");
    OldServer.exportSampleDatabase(sampleRelease, h2File(url));
    boolean hasIndex = sampleRelease.equals("v0.1.0");
    // Its only user has an empty name and password, and the old server connects as db's user. The
    // DB_CLOSE_DELAY=-1 of the shipped URL is persisted in the file and would keep the database
    // open in this JVM, locking the old server out of it.
    Properties hibernate = db.hibernateProperties();
    try (Connection connection = DriverManager.getConnection(url, "", "");
        Statement statement = connection.createStatement()) {
      statement.execute(
          "CREATE USER "
              + quoteIdentifier(
                  hibernate.getProperty("hibernate.connection.username").toUpperCase(Locale.ROOT))
              + " PASSWORD "
              + quoteString(hibernate.getProperty("hibernate.connection.password"))
              + " ADMIN");
      statement.execute("SET DB_CLOSE_DELAY 0");
      if (!hasIndex) {
        statement.execute("CREATE TABLE audit_events (event_key INT)");
        statement.execute("CREATE UNIQUE INDEX idx_updated_at ON audit_events (event_key)");
      }
    }
    OldServer.run("v0.7.0", db, workDir, storageRoot, api -> createCatalog(api, "v0.7.0"));

    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    String index = "unexpected index uc_tables.idx_updated_at unique=false column=updated_at#1";
    Throwable refused = catchThrowable(migrator::upgradeSchema);
    assertThat(refused)
        .hasMessageContainingAll(
            "unexpected column uc_catalogs.name ",
            "unexpected column uc_schemas.name ",
            "unexpected column uc_tables.name ",
            "unexpected column uc_volumes.name ");
    String refusal = refused.getMessage();
    assertThat(refusal.contains(index)).as("%s lists %s", sampleRelease, index).isEqualTo(hasIndex);
    repair();
    if (refusal.contains(index)) {
      UpgradeTestUtils.executeStatements(db, "DROP INDEX idx_updated_at;");
    }
    migrator.upgradeSchema();
    if (!hasIndex) {
      try (Connection connection = db.dataSource().getConnection();
          Statement statement = connection.createStatement();
          ResultSet rs =
              statement.executeQuery(
                  "SELECT COUNT(*) FROM information_schema.indexes WHERE index_name ="
                      + " 'IDX_UPDATED_AT' AND table_name = 'AUDIT_EVENTS'")) {
        rs.next();
        assertThat(rs.getInt(1)).as("another application's idx_updated_at").isEqualTo(1);
      }
    }

    try (TestServer server = TestServer.start(db, storageRoot, workDir.resolve("conf"))) {
      assertThat(
              new TablesApi(server.apiClient())
                  .getTable("unity.default.numbers", null, null, /* includeBrowse= */ false)
                  .getName())
          .isEqualTo("numbers");
      String name = catalogOf("v0.7.0");
      assertThat(new CatalogsApi(server.apiClient()).getCatalog(name, false).getName())
          .isEqualTo(name);
    }
  }

  /** The H2 database file of a {@code jdbc:h2:file:} URL, without the URL's settings. */
  private static Path h2File(String url) {
    String path = url.substring("jdbc:h2:file:".length());
    int settings = path.indexOf(';');
    return Path.of((settings < 0 ? path : path.substring(0, settings)) + ".mv.db");
  }

  private static String quoteIdentifier(String name) {
    return '"' + name.replace("\"", "\"\"") + '"';
  }

  private static String quoteString(String value) {
    return "'" + value.replace("'", "''") + "'";
  }

  /**
   * Runs the repair SQL as an operator does: each {@code -- <name>: query} line gives the query
   * that finds the name to put in place of {@code <name>} in the statements.
   */
  private void repair() {
    String sql =
        UpgradeTestUtils.resource(
            REPAIR.replace("<database>", DatabaseKind.of(db.dataSource()).folder()));
    Matcher lookup = Pattern.compile("(?m)^-- (<[^>]+>): (.+);$").matcher(sql);
    while (lookup.find()) {
      String name;
      try (Connection connection = db.dataSource().getConnection();
          Statement statement = connection.createStatement();
          ResultSet rs = statement.executeQuery(lookup.group(2))) {
        assertThat(rs.next()).as(lookup.group(1)).isTrue();
        name = rs.getString(1);
      } catch (SQLException e) {
        throw new IllegalStateException(lookup.group(2), e);
      }
      sql = sql.replace(lookup.group(1), name);
    }
    UpgradeTestUtils.executeStatements(db, sql);
  }

  private static void createCatalog(ApiClient api, String release) {
    try {
      new CatalogsApi(api).createCatalog(new CreateCatalog().name(catalogOf(release)));
    } catch (ApiException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String catalogOf(String release) {
    return "older_catalog_" + release.replaceAll("\\W", "_");
  }

  /**
   * This commit's shaded jar sets up an empty database with {@code --upgrade-schema}, then serves
   * it, as a packaged deployment runs it.
   */
  @Test
  @EnabledIfEnvironmentVariable(named = "UC_TEST_UPGRADES", matches = "true")
  void packagedServerSetsUpTheSchema(@TempDir Path workDir, @TempDir Path storageRoot) {
    DataSet data = new DataSet("HEAD", storageRoot);
    OldServer.run(
        "HEAD",
        db,
        workDir,
        storageRoot,
        api -> {
          data.write(api);
          data.assertReadBack(api);
        });
    assertThat(SchemaSnapshot.of(db.dataSource()))
        .isEqualTo(UpgradeTestUtils.freshInstallSnapshot());
  }

  /**
   * A server that cannot bind the port it is given exits, and is started again on another pair. The
   * test holds the first pair's port with a listener that accepts nothing, as a process that took
   * the port would, and runs a release and this commit's server, each of which prints the JDK's
   * {@code BindException} then (this commit's server first prints Armeria's {@code
   * ServerPortBindException}). The test does not show which text ended the attempt; {@link
   * #bindFailureIsRecognisedFromEachTextAlone} does.
   */
  @ParameterizedTest
  @ValueSource(strings = {"v0.7.0", "HEAD"})
  @EnabledIfEnvironmentVariable(named = "UC_TEST_UPGRADES", matches = "true")
  void serverIsStartedAgainWhenItsPortIsTaken(
      String release, @TempDir Path workDir, @TempDir Path storageRoot) throws IOException {
    try (ServerSocket taken = holdFreePortPair()) {
      AtomicBoolean firstPair = new AtomicBoolean(true);
      List<String> served = new ArrayList<>();
      OldServer.run(
          release,
          db,
          workDir,
          storageRoot,
          () -> firstPair.getAndSet(false) ? taken.getLocalPort() : OldServer.freePortPair(),
          api -> served.add(api.getBaseUri()));
      assertThat(served).hasSize(1);
      assertThat(URI.create(served.get(0)).getPort()).isNotEqualTo(taken.getLocalPort());
    }
  }

  /**
   * A child that cannot bind a port prints the JDK's {@code BindException}, or Armeria's {@code
   * ServerPortBindException} alone: over Netty's native transport its cause is not a JDK exception.
   * Each text is enough for the old server to be started again.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "Caused by: java.net.BindException: Address already in use",
        "com.linecorp.armeria.server.ServerPortBindException: Failed to bind to http at"
            + " 0.0.0.0/0.0.0.0:32965"
      })
  void bindFailureIsRecognisedFromEachTextAlone(String line) {
    assertThat(OldServer.isBindFailure(line)).isTrue();
  }

  @Test
  void otherOutputIsNotABindFailure() {
    assertThat(OldServer.isBindFailure("java.io.IOException: Connection refused")).isFalse();
  }

  /** Listens on a port whose next port is free, and accepts no connection. */
  private static ServerSocket holdFreePortPair() throws IOException {
    while (true) {
      ServerSocket first = new ServerSocket(0);
      try (ServerSocket second = new ServerSocket(first.getLocalPort() + 1)) {
        return first;
      } catch (IOException | IllegalArgumentException e) {
        first.close();
      }
    }
  }
}
