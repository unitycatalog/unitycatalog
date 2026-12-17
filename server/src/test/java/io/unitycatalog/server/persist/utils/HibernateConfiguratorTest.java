package io.unitycatalog.server.persist.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.opensharing.runtime.OpenSharing;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.utils.ServerProperties;
import jakarta.persistence.metamodel.EntityType;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class HibernateConfiguratorTest {

  @Test
  void configuresHikariAndExposesTheSharedDataSource() {
    Properties properties = h2Properties();
    properties.setProperty("hibernate.hikari.maximumPoolSize", "3");
    properties.setProperty("hibernate.hikari.minimumIdle", "1");
    properties.setProperty("hibernate.hikari.poolName", "unity-catalog-test");

    try (HibernateConfigurator configurator = new HibernateConfigurator(properties)) {
      assertThat(configurator.getDataSource().getMaximumPoolSize()).isEqualTo(3);
      assertThat(configurator.getDataSource().getMinimumIdle()).isEqualTo(1);
      assertThat(configurator.getDataSource().getPoolName()).isEqualTo("unity-catalog-test");
      assertThat(configurator.getDataSource().isAutoCommit()).isFalse();
      assertThat(configurator.getDataSource().getUsername()).isEqualTo("sa");
      assertThat(configurator.getSessionFactory().isOpen()).isTrue();
    }
  }

  /** OpenSharing's tables exist only where server.opensharing.enabled ran their schema steps. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void mapsOpenSharingsEntitiesOnlyWhenItIsEnabled(boolean openSharingEnabled) {
    try (HibernateConfigurator configurator =
        new HibernateConfigurator(h2Properties(), openSharingEnabled)) {
      Set<Class<?>> entities =
          configurator.getSessionFactory().getMetamodel().getEntities().stream()
              .map(EntityType::getJavaType)
              .collect(Collectors.toSet());
      assertThat(configurator.isOpenSharingEnabled()).isEqualTo(openSharingEnabled);
      assertThat(entities).contains(CatalogInfoDAO.class);
      if (openSharingEnabled) {
        assertThat(entities).containsAll(OpenSharing.entities());
      } else {
        assertThat(entities).doesNotContainAnyElementsOf(OpenSharing.entities());
      }
    }
  }

  @Test
  void connectionPoolSizeFallsBackToHibernatePoolSize() {
    Properties properties = h2Properties();
    properties.setProperty("hibernate.connection.pool_size", "4");

    try (HibernateConfigurator configurator = new HibernateConfigurator(properties)) {
      assertThat(configurator.getDataSource().getMaximumPoolSize()).isEqualTo(4);
    }
  }

  @Test
  void connectionPoolSizeDefaultsToTwenty() {
    try (HibernateConfigurator configurator = new HibernateConfigurator(h2Properties())) {
      assertThat(configurator.getDataSource().getMaximumPoolSize()).isEqualTo(20);
    }
  }

  @Test
  void resolvesUsernameFromStandardHibernateProperty() {
    Properties properties = new Properties();
    properties.setProperty("hibernate.connection.username", "alice");
    assertThat(HibernateConfigurator.resolveConnectionUsername(properties)).isEqualTo("alice");
  }

  @Test
  void fallsBackToLegacyUserProperty() {
    Properties properties = new Properties();
    properties.setProperty("hibernate.connection.user", "bob");
    assertThat(HibernateConfigurator.resolveConnectionUsername(properties)).isEqualTo("bob");
  }

  @Test
  void prefersStandardUsernameWhenBothPresent() {
    Properties properties = new Properties();
    properties.setProperty("hibernate.connection.username", "alice");
    properties.setProperty("hibernate.connection.user", "bob");
    assertThat(HibernateConfigurator.resolveConnectionUsername(properties)).isEqualTo("alice");
  }

  @Test
  void neverLetsHibernateChangeTheSchema() {
    Properties properties = h2Properties();
    properties.setProperty("hibernate.hbm2ddl.auto", "update");

    assertThat(HibernateConfigurator.withSchemaUpdatesOff(properties))
        .containsEntry("hibernate.hbm2ddl.auto", "none");
    assertThat(
            HibernateConfigurator.setupHibernateProperties(new ServerProperties(new Properties())))
        .containsEntry("hibernate.hbm2ddl.auto", "none");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "hibernate.hbm2ddl.auto",
        "hibernate.hbm2ddl.auto.orm",
        "jakarta.persistence.schema-generation.database.action",
        "javax.persistence.schema-generation.database.action"
      })
  void refusesASchemaActionOtherThanNone(String setting) {
    Properties properties = h2Properties();
    properties.setProperty(setting, "create");

    assertThatThrownBy(() -> new HibernateConfigurator(properties))
        .hasMessageContaining(setting + "=create is not supported");
  }

  /**
   * Hibernate reads JVM system properties when its Environment class loads, so a child JVM sets one
   * and starts a configurator.
   */
  @Test
  void refusesASchemaActionSetAsASystemProperty() throws Exception {
    String setting = "jakarta.persistence.schema-generation.database.action";
    List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    // A coverage run tells this JVM where to write its coverage data. The child gets the same
    // classes, so it gets the same file, instead of writing jacoco.exec to the working directory.
    String coverageFile = System.getProperty("jacoco-agent.destfile");
    if (coverageFile != null) {
      command.add("-Djacoco-agent.destfile=" + coverageFile);
    }
    command.add("-D" + setting + "=drop-and-create");
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(HibernateConfiguratorTest.class.getName());
    Process child = new ProcessBuilder(command).redirectErrorStream(true).start();
    String output = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);

    assertThat(child.waitFor()).isZero();
    assertThat(output).contains(setting + "=drop-and-create is not supported");
  }

  /** The child JVM of {@link #refusesASchemaActionSetAsASystemProperty}. */
  public static void main(String[] args) {
    try (HibernateConfigurator configurator = new HibernateConfigurator(h2Properties())) {
      System.out.println("started");
    } catch (IllegalStateException e) {
      System.out.println(e.getMessage());
    }
  }

  @Test
  void refusesHibernatesOwnDefaultSchema() {
    Properties properties = h2Properties();
    properties.setProperty("hibernate.default_schema", "uc");

    assertThatThrownBy(() -> new HibernateConfigurator(properties))
        .hasMessageContaining("set the schema in the JDBC URL instead");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:h2:mem:",
        "jdbc:h2:mem:;DB_CLOSE_DELAY=-1",
        "JDBC:H2:MEM:;MODE=MySQL",
        "jdbc:h2:.",
        "jdbc:h2:.;DB_CLOSE_DELAY=-1",
        "jdbc:p6spy:h2:mem:",
        "dataSource:jdbc:h2:mem:"
      })
  void refusesAnUnnamedInMemoryDatabase(String url) {
    Properties properties = h2Properties();
    if (url.startsWith("dataSource:")) {
      // A pool set up by data source class: the URL is a data source property.
      properties.remove("hibernate.connection.url");
      properties.setProperty(
          "hibernate.hikari.dataSource.URL", url.substring("dataSource:".length()));
    } else {
      properties.setProperty("hibernate.connection.url", url);
    }

    assertThatThrownBy(() -> new HibernateConfigurator(properties))
        .hasMessageContaining("has no database name")
        .hasMessageContaining("jdbc:h2:mem:<name>;DB_CLOSE_DELAY=-1");
  }

  @Test
  void prefersThePasswordFromTheEnvironmentToTheFile() {
    Properties fileProperties = new Properties();
    fileProperties.setProperty("hibernate.connection.password", "file-password");
    HibernateConfigurator.applyPasswordOverride(
        fileProperties, null, Path.of("hibernate.properties"));
    assertThat(fileProperties.getProperty("hibernate.connection.password"))
        .isEqualTo("file-password");
    HibernateConfigurator.applyPasswordOverride(
        fileProperties, "env-password", Path.of("hibernate.properties"));
    assertThat(fileProperties.getProperty("hibernate.connection.password"))
        .isEqualTo("env-password");

    // setupHibernateProperties takes the password from the environment.
    ServerProperties withPassword =
        new ServerProperties(new Properties()) {
          @Override
          public String getEnv(String key) {
            return key.equals("hibernate.connection.password") ? "env-password" : null;
          }
        };
    assertThat(
            HibernateConfigurator.setupHibernateProperties(withPassword)
                .getProperty("hibernate.connection.password"))
        .isEqualTo("env-password");
  }

  /** server.env is validated without regard to case, so every casing of test must act the same. */
  @ParameterizedTest
  @ValueSource(strings = {"test", "TEST", "Test", "dev"})
  void usesAnInMemoryDatabaseOnlyForTheTestEnvironment(String env, @TempDir Path dir)
      throws IOException {
    String fileUrl = "jdbc:h2:file:./etc/db/h2db";
    Path file =
        Files.writeString(
            dir.resolve("hibernate.properties"), "hibernate.connection.url=" + fileUrl);
    Properties serverProperties = new Properties();
    serverProperties.setProperty("server.env", env);

    Properties result =
        HibernateConfigurator.setupHibernateProperties(
            new ServerProperties(serverProperties), file);

    String url = result.getProperty("hibernate.connection.url");
    if (env.equalsIgnoreCase("test")) {
      assertThat(url).startsWith("jdbc:h2:mem:");
      assertThat(HibernateConfigurator.ownTestDatabaseUrl(result)).isEqualTo(url);
    } else {
      assertThat(url).isEqualTo(fileUrl);
      assertThat(HibernateConfigurator.ownTestDatabaseUrl(result)).isNull();
    }
  }

  /**
   * H2 2.2.224 answers a query from its last run on the connection while it has seen no change to
   * the table, and a run during another connection's commit could leave a result from before the
   * commit for the runs after it.
   */
  @Test
  void queryThatBeginsAfterACommitSeesIt() throws Exception {
    try (HibernateConfigurator configurator = new HibernateConfigurator(h2Properties());
        Connection writer = configurator.getDataSource().getConnection();
        Connection reader = configurator.getDataSource().getConnection()) {
      try (Statement table = writer.createStatement()) {
        table.execute("CREATE TABLE step (n BIGINT)");
        table.execute("INSERT INTO step VALUES (0)");
      }
      writer.commit();
      // Casbin's adapter loads the policy this way: one connection, autocommit, one query text.
      reader.setAutoCommit(true);
      AtomicLong committed = new AtomicLong();
      AtomicLong reads = new AtomicLong();
      AtomicBoolean running = new AtomicBoolean(true);
      CompletableFuture<Void> writes =
          CompletableFuture.runAsync(
              () -> {
                try (PreparedStatement next = writer.prepareStatement("UPDATE step SET n = ?")) {
                  for (long n = 1; n <= 5000 && running.get(); n++) {
                    next.setLong(1, n);
                    next.executeUpdate();
                    writer.commit();
                    committed.set(n);
                    // The reader runs its query at least once more before the next change.
                    long readsAtCommit = reads.get();
                    while (reads.get() < readsAtCommit + 2 && running.get()) {
                      Thread.yield();
                    }
                  }
                } catch (SQLException e) {
                  throw new IllegalStateException(e);
                } finally {
                  running.set(false);
                }
              });
      List<String> missed = new ArrayList<>();
      try (Statement query = reader.createStatement()) {
        while (running.get()) {
          long committedBefore = committed.get();
          try (ResultSet row = query.executeQuery("SELECT n FROM step")) {
            assertThat(row.next()).isTrue();
            if (row.getLong(1) < committedBefore) {
              missed.add(
                  "read " + row.getLong(1) + " after the commit of " + committedBefore + " ended");
              running.set(false);
            }
          }
          reads.incrementAndGet();
        }
      } finally {
        running.set(false);
      }
      writes.join();

      assertThat(missed).isEmpty();
      assertThat(committed.get()).isEqualTo(5000);
    }
  }

  /** Only an admin may change an H2 database's settings. Any other user still starts. */
  @Test
  void startsOnH2AsAUserWhoMayNotChangeItsSettings() throws Exception {
    // No settings in the URL: H2 lets only an admin connect with them.
    String url = "jdbc:h2:mem:" + UUID.randomUUID();
    Properties properties = h2Properties();
    properties.setProperty("hibernate.connection.url", url);
    properties.setProperty("hibernate.connection.user", "plain");
    properties.setProperty("hibernate.connection.password", "plain");
    StringWriter warnings = new StringWriter();
    WriterAppender appender =
        WriterAppender.newBuilder()
            .setName("HibernateConfiguratorTest")
            .setLayout(PatternLayout.newBuilder().setPattern("%level %msg%n%throwable").build())
            .setTarget(warnings)
            .build();
    Logger logger = (Logger) LogManager.getLogger(HibernateConfigurator.class);
    Level previousLevel = logger.getLevel();
    appender.start();
    // The in-memory database lasts as long as this connection.
    try (Connection admin = DriverManager.getConnection(url, "sa", "");
        Statement statement = admin.createStatement()) {
      statement.execute("CREATE USER plain PASSWORD 'plain'");
      Configurator.setLevel(logger.getName(), Level.WARN);
      logger.addAppender(appender);

      try (HibernateConfigurator configurator = new HibernateConfigurator(properties)) {
        assertThat(configurator.getDataSource().getUsername()).isEqualTo("plain");
        assertThat(configurator.getSessionFactory().isOpen()).isTrue();
      }

      assertThat(warnings.toString())
          .contains(
              "WARN Could not turn off H2's reuse of query results",
              "Admin rights are required for this operation");
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previousLevel);
      appender.stop();
    }
  }

  private static Properties h2Properties() {
    Properties properties = new Properties();
    properties.setProperty("hibernate.connection.driver_class", "org.h2.Driver");
    properties.setProperty(
        "hibernate.connection.url", "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
    properties.setProperty("hibernate.connection.user", "sa");
    properties.setProperty("hibernate.hbm2ddl.auto", "none");
    return properties;
  }
}
