package io.unitycatalog.server.persist.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

import io.opensharing.runtime.OpenSharing;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.utils.ServerProperties;
import jakarta.persistence.metamodel.EntityType;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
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

  /**
   * Hibernate passes each hibernate.connection.&lt;name&gt; that is not one of its own settings to
   * the JDBC driver, such as sslmode for PostgreSQL. The pool must too: H2 reads MODE this way.
   */
  @Test
  void passesOtherConnectionPropertiesToTheDriver() throws Exception {
    Properties properties = h2Properties();
    properties.setProperty("hibernate.connection.MODE", "PostgreSQL");

    try (HibernateConfigurator configurator = new HibernateConfigurator(properties);
        Connection connection = configurator.getDataSource().getConnection();
        Statement statement = connection.createStatement();
        ResultSet mode =
            statement.executeQuery(
                "SELECT SETTING_VALUE FROM INFORMATION_SCHEMA.SETTINGS"
                    + " WHERE SETTING_NAME = 'MODE'")) {
      assertThat(mode.next()).isTrue();
      assertThat(mode.getString(1)).isEqualTo("PostgreSQL");
    }
  }

  @Test
  void passesOnlyDriverPropertiesFromTheConnectionSettings() {
    Properties properties = h2Properties();
    properties.setProperty("hibernate.connection.sslmode", "verify-full");
    properties.setProperty("hibernate.connection.sslrootcert", "/etc/uc/root.crt");
    properties.setProperty("hibernate.connection.pool_size", "4");
    properties.setProperty("hibernate.connection.min_pool_size", "1");
    properties.setProperty("hibernate.connection.initial_pool_size", "1");
    properties.setProperty("hibernate.connection.pool_validation_interval", "30");
    properties.setProperty("hibernate.connection.init_sql", "SELECT 1");
    properties.setProperty("hibernate.connection.creator_factory_class", "example.Factory");
    properties.setProperty("hibernate.connection.isolation", "2");
    properties.setProperty("hibernate.connection.autocommit", "true");
    properties.setProperty("hibernate.connection.password", "secret");

    assertThat(HibernateConfigurator.hikariConfig(properties).getDataSourceProperties())
        .containsOnly(entry("sslmode", "verify-full"), entry("sslrootcert", "/etc/uc/root.crt"));
  }

  /** The pool fails on a property that the data source class has no setter for. */
  @Test
  void passesNoConnectionPropertyToADataSourceClass() throws Exception {
    Properties properties = h2Properties();
    String url = (String) properties.remove("hibernate.connection.url");
    properties.remove("hibernate.connection.driver_class");
    properties.setProperty("hibernate.hikari.dataSourceClassName", "org.h2.jdbcx.JdbcDataSource");
    properties.setProperty("hibernate.hikari.dataSource.URL", url);
    properties.setProperty("hibernate.connection.MODE", "PostgreSQL");

    assertThat(HibernateConfigurator.hikariConfig(properties).getDataSourceProperties())
        .containsOnly(entry("URL", url));
    try (HibernateConfigurator configurator = new HibernateConfigurator(properties);
        Connection connection = configurator.getDataSource().getConnection()) {
      assertThat(connection.isValid(5)).isTrue();
    }
  }

  @Test
  void passesNoConnectionPropertyToADataSourceInstance() {
    Properties properties = h2Properties();
    properties.setProperty("hibernate.hikari.dataSource", "org.h2.jdbcx.JdbcDataSource");
    properties.setProperty("hibernate.connection.MODE", "PostgreSQL");

    assertThat(HibernateConfigurator.hikariConfig(properties).getDataSourceProperties()).isEmpty();
  }

  /** H2 and MySQL ignore the case of property names, and H2 refuses one that is set twice. */
  @Test
  void comparesConnectionPropertyNamesIgnoringCase() throws Exception {
    Properties properties = h2Properties();
    properties.setProperty("hibernate.connection.PASSWORD", "other");
    properties.setProperty("hibernate.connection.Pool_Size", "4");
    properties.setProperty("hibernate.connection.mode", "MySQL");
    properties.setProperty("hibernate.hikari.dataSource.MODE", "PostgreSQL");

    assertThat(HibernateConfigurator.hikariConfig(properties).getDataSourceProperties())
        .containsOnly(entry("MODE", "PostgreSQL"));
    try (HibernateConfigurator configurator = new HibernateConfigurator(properties);
        Connection connection = configurator.getDataSource().getConnection()) {
      assertThat(connection.isValid(5)).isTrue();
    }
  }

  @Test
  void prefersTheHikariDataSourcePropertyToTheConnectionProperty() {
    Properties properties = h2Properties();
    properties.setProperty("hibernate.connection.sslmode", "require");
    properties.setProperty("hibernate.hikari.dataSource.sslmode", "verify-full");

    assertThat(HibernateConfigurator.hikariConfig(properties).getDataSourceProperties())
        .containsOnly(entry("sslmode", "verify-full"));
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
