package io.unitycatalog.server.migrate;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.migrate.SchemaMigrator.SchemaState;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public class SchemaGateTest {

  @TempDatabase(empty = true)
  TestDatabase db;

  @TempDir Path storageRoot;

  // The server's signing keys and token.txt, instead of the shared etc/conf.
  @TempDir Path configurationFolder;

  @Test
  void refusesToStartOnADatabaseThatIsNotSetUp() {
    assertThatThrownBy(() -> TestServer.start(db, storageRoot, configurationFolder))
        .hasMessageContaining("The database has no Unity Catalog schema yet")
        .hasMessageContaining("bin/start-uc-server --upgrade-schema");
    assertThat(new SchemaMigrator(db.dataSource()).state()).isEqualTo(SchemaState.EMPTY);
  }

  @Test
  void setsUpAnInMemoryDatabaseAtStart() throws ApiException {
    // It lasts only as long as the server, so no command can set it up before the server starts.
    Properties inMemory = db.hibernateProperties();
    inMemory.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
    inMemory.setProperty("hibernate.connection.url", "jdbc:h2:mem:gate;DB_CLOSE_DELAY=-1");

    try (TestServer server = TestServer.start(db, inMemory, storageRoot, configurationFolder)) {
      assertThat(
              new CatalogsApi(server.apiClient())
                  .listCatalogs(null, null, /* includeBrowse= */ false)
                  .getCatalogs())
          .isEmpty();
    }
  }

  /** OpenSharing's tables come only with server.opensharing.enabled, at any later upgrade. */
  @Test
  void upgradeSchemaCommandSetsUpOpenSharingsSchemaOnlyWhereItIsEnabled(@TempDir Path conf)
      throws IOException {
    writeConfiguration(conf, db.jdbcUrl());
    SchemaMigrator openSharing = new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING);

    assertThat(runCommand(true, conf, new PrintStream(new ByteArrayOutputStream()))).isZero();
    assertThat(new SchemaMigrator(db.dataSource()).state()).isEqualTo(SchemaState.CURRENT);
    assertThat(openSharing.state()).isEqualTo(SchemaState.EMPTY);

    writeConfiguration(conf, db.jdbcUrl(), "server.opensharing.enabled=true\n");
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(runCommand(true, conf, new PrintStream(out, true, UTF_8))).isZero();
    assertThat(out.toString(UTF_8)).contains("Unity Catalog's schema:", "OpenSharing's schema:");
    assertThat(openSharing.state()).isEqualTo(SchemaState.CURRENT);
    assertThat(runCommand(false, conf, new PrintStream(new ByteArrayOutputStream()))).isZero();
  }

  /** A refused OpenSharing step must come before Unity Catalog's steps run. */
  @Test
  void sharedObjectNameRefusalLeavesUnityCatalogAtItsStartingVersion(@TempDir Path conf)
      throws IOException {
    UpgradeTestUtils.migrateTo(db, SchemaTrack.UNITY_CATALOG, "36");
    UpgradeTestUtils.migrateTo(db, SchemaTrack.OPENSHARING, "8");
    String now = "CURRENT_TIMESTAMP, CURRENT_TIMESTAMP";
    boolean mysql = DatabaseKind.of(db.dataSource()) == DatabaseKind.MYSQL;
    String share =
        mysql
            ? "UNHEX('00000000000000000000000000000001')"
            : "'00000001-0000-0000-0000-000000000000'";
    String object =
        mysql
            ? "UNHEX('00000000000000000000000000000002')"
            : "'00000002-0000-0000-0000-000000000000'";
    UpgradeTestUtils.execute(
        db,
        ("INSERT INTO os_shares (created_at, updated_at, id, name, owner_id)"
                + " VALUES (%s, %s, 'share1', 'owner')")
            .formatted(now, share));
    UpgradeTestUtils.execute(
        db,
        ("INSERT INTO os_shared_data_objects (created_at, updated_at, type, id, share_id,"
                + " full_name, shared_as_schema, shared_as_name)"
                + " VALUES (%s, 'TABLE', %s, %s, '%s', 's', 'a')")
            .formatted(now, object, share, "İ".repeat(257)));
    writeConfiguration(conf, db.jdbcUrl(), "server.opensharing.enabled=true\n");

    assertThat(runCommand(true, conf, new PrintStream(new ByteArrayOutputStream()))).isOne();

    assertThat(new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING).recordedVersion())
        .isEqualTo("8");
    assertThat(new SchemaMigrator(db.dataSource()).recordedVersion()).isEqualTo("36");
  }

  /**
   * A check goes through every enabled track, so a difference in Unity Catalog's schema doesn't
   * hide OpenSharing's state. OpenSharing's steps would run, so its part allows the upgrade.
   */
  @Test
  void checkSchemaCommandReportsEveryTrack(@TempDir Path conf) throws IOException {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    UpgradeTestUtils.execute(db, "CREATE TABLE uc_other (x INT)");
    writeConfiguration(conf, db.jdbcUrl(), "server.opensharing.enabled=true\n");
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(runCommand(false, conf, new PrintStream(out, true, UTF_8))).isOne();
    String output = out.toString(UTF_8);
    assertThat(output)
        .contains("Unity Catalog's schema:", "unexpected table uc_other", "OpenSharing's schema:");
    assertThat(output.substring(output.indexOf("OpenSharing's schema:")))
        .contains("| Step ", "The schema allows the upgrade");
  }

  /** The server's entities have to match the tracks it checks. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void refusesAConfiguratorThatDoesNotMatchTheOpenSharingSetting(boolean openSharingEnabled) {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING).upgradeSchema();
    HibernateConfigurator mismatched =
        db.openHibernateConfigurator(db.hibernateProperties(), !openSharingEnabled);

    assertThatThrownBy(
            () ->
                TestServer.start(mismatched, openSharingEnabled, storageRoot, configurationFolder))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(
            "maps OpenSharing's entities only when server.opensharing.enabled is set");
  }

  @Test
  void refusesToStartWithOpenSharingEnabledBeforeItsSchemaIsSetUp() {
    new SchemaMigrator(db.dataSource()).upgradeSchema();

    assertThatThrownBy(
            () ->
                TestServer.start(
                    db, db.hibernateProperties(), true, storageRoot, configurationFolder))
        .hasMessageContaining(
            "The database has no OpenSharing schema yet (server.opensharing.enabled needs it)")
        .hasMessageContaining("bin/start-uc-server --upgrade-schema");
  }

  /** Turned off again, OpenSharing's tables stay, and the server does not check or use them. */
  @Test
  void startsWithOpenSharingOffOnADatabaseThatHasItsTables() throws ApiException {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING).upgradeSchema();
    try (TestServer server =
        TestServer.start(db, db.hibernateProperties(), true, storageRoot, configurationFolder)) {
      new CatalogsApi(server.apiClient()).listCatalogs(null, null, /* includeBrowse= */ false);
    }
    // A table of OpenSharing's that the steps don't build would stop a server that checks them.
    UpgradeTestUtils.execute(db, "CREATE TABLE os_other (x INT)");

    try (TestServer server = TestServer.start(db, storageRoot, configurationFolder)) {
      assertThat(
              new CatalogsApi(server.apiClient())
                  .listCatalogs(null, null, /* includeBrowse= */ false)
                  .getCatalogs())
          .isEmpty();
    }
  }

  @Test
  void setsUpOpenSharingsSchemaOfAnInMemoryDatabaseAtStart() {
    Properties inMemory = db.hibernateProperties();
    inMemory.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
    inMemory.setProperty("hibernate.connection.url", "jdbc:h2:mem:gate-sharing;DB_CLOSE_DELAY=-1");

    try (TestServer server =
        TestServer.start(db, inMemory, true, storageRoot, configurationFolder)) {
      HikariConfig config = new HikariConfig();
      config.setJdbcUrl("jdbc:h2:mem:gate-sharing;DB_CLOSE_DELAY=-1");
      config.setUsername(inMemory.getProperty("hibernate.connection.username"));
      config.setPassword(inMemory.getProperty("hibernate.connection.password"));
      try (HikariDataSource memory = new HikariDataSource(config)) {
        assertThat(new SchemaMigrator(memory, SchemaTrack.OPENSHARING).state())
            .isEqualTo(SchemaState.CURRENT);
      }
    }
  }

  @Test
  void upgradeSchemaCommandSetsUpTheConfiguredDatabase(@TempDir Path conf) throws IOException {
    writeConfiguration(conf, db.jdbcUrl());
    // The command's own pool is larger than the server's, which the configuration may set small.
    Files.writeString(
        conf.resolve("hibernate.properties"),
        "\nhibernate.hikari.maximumPoolSize=1\nhibernate.hikari.connectionTimeout=1000\n",
        StandardOpenOption.APPEND);

    assertThat(runCommand(true, conf, new PrintStream(new ByteArrayOutputStream()))).isZero();
    assertThat(new SchemaMigrator(db.dataSource()).state()).isEqualTo(SchemaState.CURRENT);
    // On H2 the check opens the file that now exists, with IFEXISTS=TRUE added to its URL.
    assertThat(runCommand(false, conf, new PrintStream(new ByteArrayOutputStream()))).isZero();
    // Nothing pending breaks a unique key, so there is nothing to fix and no question to answer.
    ByteArrayOutputStream fixed = new ByteArrayOutputStream();
    assertThat(
            SchemaMigrator.runCommand(
                SchemaMigrator.Command.FIX_DUPLICATES,
                conf,
                new ByteArrayInputStream(new byte[0]),
                new PrintStream(fixed, true, UTF_8)))
        .isZero();
    assertThat(fixed.toString(UTF_8)).contains("No unique key of the pending steps is broken");
  }

  /**
   * One run of {@code --fix-duplicates} reads the answers for every track from the same input:
   * groups on Unity Catalog's track and on OpenSharing's are fixed by one piped input.
   */
  @Test
  void fixDuplicatesReadsOneInputForEveryTrack(@TempDir Path conf) throws Exception {
    writeConfiguration(conf, db.jdbcUrl(), "server.opensharing.enabled=true\n");
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    for (SchemaTrack track : SchemaTrack.values()) {
      SchemaMigrator migrator = UpgradeTestUtils.withUniqueTestSteps(db.dataSource(), track);
      UpgradeTestUtils.migrateTo(db, migrator, "1001");
      UpgradeTestUtils.executeStatements(
          db,
          UpgradeTestUtils.resource(
              UpgradeTestUtils.uniqueFixturesFolder(track) + "/" + kind.folder() + "/V1002.sql"));
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(
            SchemaMigrator.runCommand(
                SchemaMigrator.Command.FIX_DUPLICATES,
                conf,
                new ByteArrayInputStream("2\nuc_new\n2\nos_new\n".getBytes(UTF_8)),
                new PrintStream(out, true, UTF_8),
                (properties, track) ->
                    UpgradeTestUtils.withUniqueTestSteps(db.dataSource(), track)))
        .isZero();
    assertThat(out.toString(UTF_8))
        .contains("Unity Catalog's schema:")
        .contains("OpenSharing's schema:")
        .contains("No duplicates are left");
  }

  /**
   * The server sets up an in-memory database itself, so an upgrade has nothing to do and succeeds,
   * and a check has nothing to report.
   */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "in-memory database | jdbc:h2:mem:schema-command",
        "unnamed in-memory database | jdbc:h2:.",
        "in-memory file system | jdbc:h2:memFS:schema-command",
        "compressed in-memory file system | jdbc:h2:memLZF:schema-command",
        "NIO in-memory file system | jdbc:h2:nioMemFS:schema-command",
        "NIO compressed in-memory file system | jdbc:h2:nioMemLZF:schema-command",
      })
  void schemaCommandsLeaveAnInMemoryDatabaseToTheServer(
      String setup, String url, @TempDir Path conf) throws IOException {
    writeConfiguration(conf, url);

    for (boolean upgrade : List.of(false, true)) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      assertThat(runCommand(upgrade, conf, new PrintStream(out, true, UTF_8)))
          .isEqualTo(upgrade ? 0 : 1);
      assertThat(out.toString(UTF_8))
          .contains("The database is in memory: the server sets it up itself when it starts")
          .contains(upgrade ? "nothing to upgrade" : "nothing to check");
    }
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "server.properties missing | | not found: run bin/start-uc-server",
        "hibernate.properties missing | | not found: run bin/start-uc-server",
        "Hibernate default schema | hibernate.default_schema=uc | hibernate.default_schema is not",
        "Hibernate default catalog | hibernate.default_catalog=uc | hibernate.default_catalog is"
            + " not",
      })
  void schemaCommandsRefuse(String setup, String setting, String message, @TempDir Path conf)
      throws IOException {
    boolean memoryUrl = setting != null && setting.startsWith("jdbc:");
    boolean hibernateSetting = setting != null && setting.startsWith("hibernate.");
    writeConfiguration(conf, memoryUrl ? setting : db.jdbcUrl());
    if (hibernateSetting) {
      Files.writeString(
          conf.resolve("hibernate.properties"), "\n" + setting + "\n", StandardOpenOption.APPEND);
    }
    if (setup.endsWith("missing")) {
      Files.delete(conf.resolve(setup.split(" ")[0]));
    }

    for (boolean upgrade : List.of(false, true)) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      assertThat(runCommand(upgrade, conf, new PrintStream(out, true, UTF_8))).isOne();
      assertThat(out.toString(UTF_8)).contains(message);
    }
    assertThat(new SchemaMigrator(db.dataSource()).state()).isEqualTo(SchemaState.EMPTY);
  }

  /**
   * The second column is a Hibernate property that the configuration adds to the URL: H2 reads a
   * data source property as a setting of the URL too, in any case. {@code \;} in a setting's value
   * is H2's escaped semicolon, not the end of the setting.
   */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '"',
      value = {
        "jdbc:h2:file:{file} | ",
        "jdbc:h2:file:{file};IFEXISTS=FALSE | ",
        "jdbc:wrapper:h2:file:{file} | ",
        "jdbc:h2:file:{file};INIT=SET @x 'a\\;IFEXISTS=FALSE' | ",
        "jdbc:h2:file:{file} | hibernate.hikari.dataSource.IFEXISTS=FALSE",
        "jdbc:h2:file:{file} | hibernate.hikari.dataSource.ifexists=false",
      })
  void checkSchemaDoesNotCreateAMissingH2File(
      String url, String property, @TempDir Path conf, @TempDir Path data) throws IOException {
    writeConfiguration(conf, url.replace("{file}", data.resolve("uc").toString()));
    if (property != null) {
      Files.writeString(
          conf.resolve("hibernate.properties"), "\n" + property + "\n", StandardOpenOption.APPEND);
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(runCommand(false, conf, new PrintStream(out, true, UTF_8))).isOne();

    assertThat(out.toString(UTF_8)).contains("is not found").contains("etc/conf");
    // --fix-duplicates reads the database too, and doesn't create it either.
    out.reset();
    assertThat(
            SchemaMigrator.runCommand(
                SchemaMigrator.Command.FIX_DUPLICATES,
                conf,
                new ByteArrayInputStream(new byte[0]),
                new PrintStream(out, true, UTF_8)))
        .isOne();
    assertThat(out.toString(UTF_8)).contains("is not found").contains("etc/conf");
    try (var files = Files.list(data)) {
      assertThat(files).isEmpty();
    }
  }

  /**
   * A pool that tests the connections it hands out with its own query leaves a transaction open on
   * them, and the check, which reads in a read-only transaction, must cope: PostgreSQL refuses to
   * go read-only inside one. Hikari skips the test for a connection used in the last 500 ms, so
   * each borrow waits longer than that.
   */
  @Test
  void checkReadsDuplicatesThroughAPoolThatTestsItsConnections(@TempDir Path conf)
      throws Exception {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator setup = UpgradeTestUtils.withUniqueTestSteps(db.dataSource());
    UpgradeTestUtils.migrateTo(db, setup, "1001");
    UpgradeTestUtils.executeStatements(
        db,
        UpgradeTestUtils.resource(
            UpgradeTestUtils.uniqueFixturesFolder(SchemaTrack.UNITY_CATALOG)
                + "/"
                + kind.folder()
                + "/V1002.sql"));
    writeConfiguration(conf, db.jdbcUrl());
    Files.writeString(
        conf.resolve("hibernate.properties"),
        "\nhibernate.hikari.connectionTestQuery=SELECT 1\n",
        StandardOpenOption.APPEND);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    List<HikariDataSource> pools = new ArrayList<>();

    int exit;
    try {
      exit =
          SchemaMigrator.runCommand(
              SchemaMigrator.Command.CHECK,
              conf,
              InputStream.nullInputStream(),
              new PrintStream(out, true, UTF_8),
              (properties, track) -> {
                HikariDataSource pool =
                    new HikariDataSource(HibernateConfigurator.hikariConfig(properties));
                pools.add(pool);
                DataSource slow =
                    (DataSource)
                        Proxy.newProxyInstance(
                            DataSource.class.getClassLoader(),
                            new Class<?>[] {DataSource.class},
                            (proxy, method, args) -> {
                              if (method.getName().equals("getConnection")) {
                                Thread.sleep(700);
                              }
                              try {
                                return method.invoke(pool, args);
                              } catch (InvocationTargetException e) {
                                throw e.getCause();
                              }
                            });
                return UpgradeTestUtils.withUniqueTestSteps(slow, track);
              });
    } finally {
      pools.forEach(HikariDataSource::close);
    }

    assertThat(out.toString(UTF_8))
        .doesNotContain("Could not check")
        .contains("| uc_unique_test (parent_id, name) |                1 |             2 |");
    assertThat(exit).isOne();
  }

  /** An empty {@code server.properties}, and {@code hibernate.properties} for {@code url}. */
  /** {@code --upgrade-schema} or {@code --check-schema}, with no answers to read. */
  private static int runCommand(boolean upgrade, Path conf, PrintStream out) {
    return SchemaMigrator.runCommand(
        upgrade ? SchemaMigrator.Command.UPGRADE : SchemaMigrator.Command.CHECK,
        conf,
        InputStream.nullInputStream(),
        out);
  }

  private void writeConfiguration(Path conf, String url) throws IOException {
    writeConfiguration(conf, url, "\n");
  }

  /** The same, with {@code serverProperties} as the text of {@code server.properties}. */
  private void writeConfiguration(Path conf, String url, String serverProperties)
      throws IOException {
    Files.writeString(conf.resolve("server.properties"), serverProperties);
    Properties hibernate = db.hibernateProperties();
    hibernate.setProperty("hibernate.connection.url", url);
    if (url.startsWith("jdbc:h2:")) {
      hibernate.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
    }
    if (url.startsWith(SchemaMigratorTest.WrappingDriver.PREFIX)) {
      hibernate.setProperty(
          "hibernate.connection.driver_class", SchemaMigratorTest.WrappingDriver.class.getName());
    }
    if (url.startsWith("jdbc:h2:mem:")) {
      // Without credentials, as the server's default in-memory database: other tests in this JVM
      // open the same one that way.
      hibernate.remove("hibernate.connection.username");
      hibernate.remove("hibernate.connection.password");
    }
    try (OutputStream out = Files.newOutputStream(conf.resolve("hibernate.properties"))) {
      hibernate.store(out, null);
    }
  }
}
