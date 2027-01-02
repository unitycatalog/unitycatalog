package io.unitycatalog.server;

import static io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode.DEFERRED_SINGLE;
import static io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode.LIST;
import static io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode.SINGLE;
import static io.unitycatalog.server.utils.TestUtils.sendRawGet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.util.BlockingTaskExecutor;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.ServerPortBindException;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.prometheus.PrometheusExpositionService;
import io.unitycatalog.server.audit.CapturingAuditSink;
import io.unitycatalog.server.auth.AllowingAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter;
import io.unitycatalog.server.auth.decorator.UnityAccessDecorator;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.BaseExceptionHandler;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.logging.RequestContextDataProvider;
import io.unitycatalog.server.migrate.SchemaMigrator;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.observability.MetricsRegistries;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.security.SecurityConfiguration;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.util.ContextDataProvider;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class UnityCatalogServerTest extends BaseServerTest {

  private static final int MAX_START_ATTEMPTS = 3;

  @Test
  public void opaCannotRunWithAuthorizationDisabled() {
    ServerProperties properties = new ServerProperties(serverProperties);
    properties.set(Property.AUTHORIZATION_PROVIDER, "opa");
    properties.set(Property.OPA_DECISION_URL, "http://localhost:8181/v1/data/uc/authz");
    assertThatThrownBy(
            () ->
                UnityCatalogServer.builder()
                    .port(0)
                    .serverProperties(properties)
                    .hibernateConfigurator(hibernateConfigurator)
                    .configurationFolder(configurationFolder)
                    .build())
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "server.authorization=enable is required when server.authorization.provider=opa")
        .extracting(error -> ((BaseException) error).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }

  @Test
  public void opaRequiresAUrlAndReleasesNativeAuthorizerOnClose() throws Exception {
    ServerProperties properties = new ServerProperties(serverProperties);
    properties.set(Property.AUTHORIZATION_ENABLED, "enable");
    properties.set(Property.AUTHORIZATION_PROVIDER, "opa");
    assertThatThrownBy(
            () ->
                UnityCatalogServer.builder()
                    .port(0)
                    .serverProperties(properties)
                    .hibernateConfigurator(hibernateConfigurator)
                    .configurationFolder(configurationFolder)
                    .build())
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("server.authorization.opa.decision-url is required");

    properties.set(Property.OPA_DECISION_URL, "http://localhost:8181/v1/data/uc/authz");
    int connections =
        hibernateConfigurator.getDataSource().getHikariPoolMXBean().getActiveConnections();
    UnityCatalogServer server =
        UnityCatalogServer.builder()
            .port(0)
            .serverProperties(properties)
            .hibernateConfigurator(hibernateConfigurator)
            .configurationFolder(configurationFolder)
            .build();
    try (Connection connection = hibernateConfigurator.getDataSource().getConnection()) {
      connection.createStatement().execute("CREATE TABLE callers_table (id INT)");
      if (!connection.getAutoCommit()) {
        connection.commit();
      }
    }
    try {
      assertThat(hibernateConfigurator.getDataSource().getHikariPoolMXBean().getActiveConnections())
          .isEqualTo(connections + 1);
    } finally {
      server.close();
    }
    // A database the caller injected stays the caller's, with its data.
    try (Connection connection = hibernateConfigurator.getDataSource().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("SELECT id FROM callers_table");
      statement.execute("DROP TABLE callers_table");
      if (!connection.getAutoCommit()) {
        connection.commit();
      }
    }
    assertThat(hibernateConfigurator.getDataSource().getHikariPoolMXBean().getActiveConnections())
        .isEqualTo(connections);
    assertThat(hibernateConfigurator.getSessionFactory().isOpen()).isTrue();
  }

  /**
   * A server that builds its own database configuration refuses an H2 file that does not exist, and
   * does not create it.
   */
  @Test
  public void startRefusesAMissingH2FileWithoutCreatingIt(@TempDir Path dir) throws Exception {
    Path hibernateFile = dir.resolve("hibernate.properties");
    Files.writeString(
        hibernateFile,
        "hibernate.connection.driver_class=org.h2.Driver\n"
            + "hibernate.connection.url=jdbc:h2:file:"
            + dir.resolve("typo")
            + "\n");

    assertThatThrownBy(() -> ownedServer(new Properties(), hibernateFile))
        .hasMessageContaining("H2 database file that hibernate.connection.url names is not found");

    try (var files = Files.list(dir)) {
      assertThat(files).containsExactly(hibernateFile);
    }
  }

  /**
   * An in-memory test database lasts as long as its server, whether server.env=test or a missing
   * hibernate.properties chose it. A server's database is its own: closing one server leaves
   * another that is running with its tables.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void closingAServerDropsItsOwnInMemoryTestDatabaseOnly(
      boolean serverEnvTest, @TempDir Path dir) throws Exception {
    Properties properties = new Properties();
    Path hibernateFile = dir.resolve("hibernate.properties");
    if (serverEnvTest) {
      properties.setProperty(Property.SERVER_ENV.getKey(), "test");
    }

    UnityCatalogServer first = ownedServer(properties, hibernateFile);
    String firstUrl = databaseUrl(first);
    try (UnityCatalogServer second = ownedServer(properties, hibernateFile)) {
      assertThat(databaseUrl(second)).isNotEqualTo(firstUrl);
      try (Connection connection = DriverManager.getConnection(firstUrl, "", "")) {
        connection.createStatement().execute("CREATE TABLE first_servers_data (id INT)");
      }
      first.close();

      // The database itself is gone, not only its tables.
      assertThatThrownBy(() -> DriverManager.getConnection(firstUrl + ";IFEXISTS=TRUE", "", ""))
          .hasMessageContaining("not found");
      assertThat(tableCount(databaseUrl(second), "UC_CATALOGS")).isOne();
    }
  }

  /** A database that the configuration names is never dropped: another server may use it. */
  @Test
  public void closingAServerLeavesAConfiguredInMemoryDatabaseAlone(@TempDir Path dir)
      throws Exception {
    String url = "jdbc:h2:mem:configured;DB_CLOSE_DELAY=-1";
    Path hibernateFile = dir.resolve("hibernate.properties");
    Files.writeString(
        hibernateFile,
        "hibernate.connection.driver_class=org.h2.Driver\nhibernate.connection.url=" + url + "\n");

    ownedServer(new Properties(), hibernateFile).close();

    assertThat(tableCount(url, "UC_CATALOGS")).isOne();
  }

  private static String databaseUrl(UnityCatalogServer server) {
    return server
        .hibernateConfigurator()
        .getHibernateProperties()
        .getProperty("hibernate.connection.url");
  }

  private static int tableCount(String url, String table) throws Exception {
    try (Connection connection = DriverManager.getConnection(url, "", "");
        ResultSet tables =
            connection
                .createStatement()
                .executeQuery(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '"
                        + table
                        + "'")) {
      tables.next();
      return tables.getInt(1);
    }
  }

  /**
   * Whether the database is in memory is decided from the connection the pool opens. A data source
   * class's file URL wins over a leftover in-memory {@code hibernate.connection.url}, and closing
   * the server, after a start or a refused start, leaves that file database alone.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void closingAServerLeavesAFileDatabaseAloneWhenAnotherUrlSettingIsInMemory(
      boolean schemaSetUp, @TempDir Path dir) throws Exception {
    Path hibernateFile = dir.resolve("hibernate.properties");
    String fileUrl = "jdbc:h2:file:" + dir.resolve("db");
    Files.writeString(
        hibernateFile,
        "hibernate.hikari.dataSourceClassName=org.h2.jdbcx.JdbcDataSource\n"
            + "hibernate.hikari.dataSource.url="
            + fileUrl
            + "\n"
            + "hibernate.connection.url=jdbc:h2:mem:leftover;DB_CLOSE_DELAY=-1\n");
    try (Connection connection = DriverManager.getConnection(fileUrl, "", "");
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE TABLE kept_data (id INT)");
      statement.execute("INSERT INTO kept_data VALUES (1)");
    }
    if (schemaSetUp) {
      JdbcDataSource dataSource = new JdbcDataSource();
      dataSource.setURL(fileUrl);
      new SchemaMigrator(dataSource).upgradeSchema();
    }

    if (schemaSetUp) {
      ownedServer(new Properties(), hibernateFile).close();
    } else {
      assertThatThrownBy(() -> ownedServer(new Properties(), hibernateFile))
          .hasMessageContaining("no Unity Catalog schema");
    }

    try (Connection connection = DriverManager.getConnection(fileUrl, "", "");
        ResultSet rows =
            connection.createStatement().executeQuery("SELECT COUNT(*) FROM kept_data")) {
      rows.next();
      assertThat(rows.getInt(1)).isEqualTo(1);
    }
  }

  /**
   * A server that builds its own database configuration from {@code hibernateFile}. {@code
   * TestServer} injects the configurator; this builds one as the launcher does.
   */
  private UnityCatalogServer ownedServer(Properties properties, Path hibernateFile) {
    return UnityCatalogServer.builder()
        .port(0)
        .serverProperties(new ServerProperties(properties))
        .configurationFolder(configurationFolder)
        .hibernatePropertiesFile(hibernateFile)
        .build();
  }

  @Test
  public void startFailsWhenThePortIsTaken() throws Exception {
    assertThatThrownBy(() -> UnityCatalogServer.builder().configurationFolder(null))
        .isInstanceOf(NullPointerException.class);
    // A second setUp() in the same test fails before it starts another server.
    assertThatThrownBy(this::setUp)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("setUp() ran twice in one test");

    try (ServerSocket occupied = new ServerSocket(0)) {
      // A server deletes the admin token file that earlier versions wrote there.
      Files.writeString(configurationFolder.resolve("token.txt"), "a stale admin token");
      UnityCatalogServer server =
          UnityCatalogServer.builder()
              .port(occupied.getLocalPort())
              .serverProperties(new ServerProperties(serverProperties))
              .hibernateConfigurator(hibernateConfigurator)
              .configurationFolder(configurationFolder)
              .build();
      assertThat(configurationFolder.resolve("token.txt")).doesNotExist();
      // One it cannot delete stays, and the server is still built. A non-empty directory cannot be
      // deleted by any user, root included, unlike a file in a read-only folder.
      Files.createDirectories(configurationFolder.resolve("token.txt").resolve("x"));
      UnityCatalogServer.builder()
          .port(0)
          .serverProperties(new ServerProperties(serverProperties))
          .hibernateConfigurator(hibernateConfigurator)
          .configurationFolder(configurationFolder)
          .build()
          .close();
      assertThat(configurationFolder.resolve("token.txt")).isDirectory();
      // BaseServerTest retries only a ServerPortBindException, so the cause is part of the
      // contract, as is a close() that releases what the failed start left behind.
      assertThatThrownBy(server::start)
          .isInstanceOf(CompletionException.class)
          .hasCauseInstanceOf(ServerPortBindException.class);
      assertThatCode(server::close).doesNotThrowAnyException();
    }
  }

  @Test
  public void startupUsesTheTokenSigningKeyFileSettings() {
    Properties properties = new Properties();
    properties.putAll(serverProperties);
    properties.setProperty("server.token-signing-private-key-file", "/no/such/private_key.pem");
    assertThatThrownBy(
            () ->
                UnityCatalogServer.builder()
                    .port(0)
                    .serverProperties(new ServerProperties(properties))
                    .hibernateConfigurator(hibernateConfigurator)
                    .build())
        .hasMessageContaining("No token signing key file");

    // With a key file set, the server generates no key of its own in the configuration folder.
    Path folder = configurationFolder.resolve("with-key-file");
    properties.setProperty(
        "server.token-signing-private-key-file",
        configurationFolder.resolve("private_key.der").toString());
    try (UnityCatalogServer server =
        UnityCatalogServer.builder()
            .port(0)
            .serverProperties(new ServerProperties(properties))
            .hibernateConfigurator(hibernateConfigurator)
            .configurationFolder(folder)
            .build()) {
      // The server's tokens are signed with the configured key.
      Algorithm configured =
          SecurityConfiguration.load(new ServerProperties(properties), folder).algorithmRSA();
      JWT.require(configured).build().verify(server.securityContext().createServiceToken());
    }
    assertThat(folder.resolve("private_key.der")).doesNotExist();
    assertThat(folder.resolve("public_key.der")).doesNotExist();
  }

  @Test
  public void startupKeepsASigningKeyFileNamedTokenTxt() throws Exception {
    Path folder = configurationFolder.resolve("key-named-token");
    Files.createDirectories(folder);
    Path keyFile = folder.resolve("token.txt");
    Files.copy(configurationFolder.resolve("private_key.der"), keyFile);
    Properties properties = new Properties();
    properties.putAll(serverProperties);
    properties.setProperty("server.token-signing-private-key-file", keyFile.toString());
    for (int i = 0; i < 2; i++) {
      UnityCatalogServer.builder()
          .port(0)
          .serverProperties(new ServerProperties(properties))
          .hibernateConfigurator(hibernateConfigurator)
          .configurationFolder(folder)
          .build()
          .close();
      assertThat(keyFile).exists();
    }
  }

  @Test
  public void failedConstructionClosesTheAuditSink() {
    Properties audited = new Properties();
    audited.putAll(serverProperties);
    audited.setProperty(Property.AUDIT_SINK.getKey(), CapturingAuditSink.class.getName());
    CapturingAuditSink.reset();
    // The decorator runs inside the Repositories constructor, after the sink is created.
    assertThatThrownBy(
            () ->
                UnityCatalogServer.builder()
                    .port(0)
                    .serverProperties(new ServerProperties(audited))
                    .hibernateConfigurator(hibernateConfigurator)
                    .configurationFolder(configurationFolder)
                    .fileOperationsDecorator(
                        fileOperations -> {
                          throw new IllegalStateException("decorator failed");
                        })
                    .build())
        .hasMessage("decorator failed");
    assertThat(CapturingAuditSink.CLOSE_COUNT.get()).isEqualTo(1);
  }

  @Test
  public void closeClosesTheAuditSinkOnce() {
    Properties audited = new Properties();
    audited.putAll(serverProperties);
    audited.setProperty(Property.AUDIT_SINK.getKey(), CapturingAuditSink.class.getName());
    CapturingAuditSink.reset();
    UnityCatalogServer server =
        UnityCatalogServer.builder()
            .port(0)
            .serverProperties(new ServerProperties(audited))
            .hibernateConfigurator(hibernateConfigurator)
            .configurationFolder(configurationFolder)
            .build();
    server.start();
    server.close();
    server.close();
    assertThat(CapturingAuditSink.CLOSE_COUNT.get()).isEqualTo(1);
  }

  @Test
  public void leavesObservabilityPortUnboundWhenDisabled() throws Exception {
    int observabilityPort = URI.create(observabilityServerConfig.getServerUrl()).getPort();
    try (ServerSocket unusedObservabilityPort = new ServerSocket(observabilityPort)) {
      assertThat(sendRawGet(serverConfig, "/").statusCode()).isEqualTo(200);
      for (String path : List.of("/livez", "/readyz", "/metrics")) {
        assertThat(sendRawGet(serverConfig, path).statusCode()).as(path).isEqualTo(404);
      }
    }
  }

  @Test
  public void logLinesCarryTheRequestId() {
    // Log4j finds the provider through ServiceLoader, the same lookup as here.
    assertThat(ServiceLoader.load(ContextDataProvider.class))
        .anyMatch(RequestContextDataProvider.class::isInstance);
    RequestContextDataProvider provider = new RequestContextDataProvider();
    ServiceRequestContext ctx = ServiceRequestContext.of(HttpRequest.of(HttpMethod.GET, "/"));
    try (SafeCloseable ignored = ctx.push()) {
      assertThat(provider.supplyContextData())
          .containsExactly(Map.entry("request_id", ctx.id().text()));
    }
    assertThat(provider.supplyContextData()).isEmpty();
  }

  @Test
  public void requestLogsExcludeQueryStringAndCorrelateWithErrorLogs() throws Exception {
    CapturingAppender appender = new CapturingAppender();
    Logger requestLogger = (Logger) LogManager.getLogger(ArmeriaServerBuilder.REQUEST_LOGGER_NAME);
    Logger errorLogger = (Logger) LogManager.getLogger(BaseExceptionHandler.class);
    Level previousRequestLevel = requestLogger.getLevel();
    Level previousErrorLevel = errorLogger.getLevel();
    try {
      Configurator.setLevel(requestLogger.getName(), Level.INFO);
      Configurator.setLevel(errorLogger.getName(), Level.ERROR);
      appender.start();
      requestLogger.addAppender(appender);
      errorLogger.addAppender(appender);

      var okResponse =
          sendRawGet(serverConfig, "/api/2.1/unity-catalog/catalogs?max_results=1&token=secret");
      assertThat(okResponse.statusCode()).isEqualTo(200);
      List<CapturedEvent> okEvents = List.copyOf(appender.events());
      assertThat(okEvents).hasSize(1);
      CapturedEvent okEvent = okEvents.get(0);
      assertThat(okEvent.level()).isEqualTo(Level.INFO);
      assertThat(okEvent.loggerName()).isEqualTo(requestLogger.getName());
      assertThat(okEvent.message()).isEqualTo("GET /api/2.1/unity-catalog/catalogs");
      assertThat(okEvent.message())
          .doesNotContain("?")
          .doesNotContain("max_results")
          .doesNotContain("token")
          .doesNotContain("secret");
      assertThat(okEvent.requestId()).isNotBlank();

      // Unmatched routes (404) on the API virtual host also hit the request-start decorator.
      appender.clear();
      var notFoundResponse = sendRawGet(serverConfig, "/api/2.1/unity-catalog/does-not-exist");
      assertThat(notFoundResponse.statusCode()).isEqualTo(404);
      assertThat(appender.events())
          .singleElement()
          .satisfies(
              event -> {
                assertThat(event.level()).isEqualTo(Level.INFO);
                assertThat(event.message()).isEqualTo("GET /api/2.1/unity-catalog/does-not-exist");
                assertThat(event.requestId()).isNotBlank();
              });

      // Verify request_id correlates with a 5xx error log, observability endpoints stay silent,
      // and 401 rejections are logged when authorization is enabled.
      unityCatalogServer.stop();
      Properties properties = new Properties();
      properties.putAll(serverProperties);
      properties.setProperty(Property.AUTHORIZATION_ENABLED.getKey(), "enable");
      appender.clear();
      try (UnityCatalogServer authServer =
          startOnFreePorts(
              (apiPort, observabilityPort) ->
                  UnityCatalogServer.builder()
                      .port(apiPort)
                      .observabilityPort(observabilityPort)
                      .serverProperties(new ServerProperties(properties))
                      .hibernateConfigurator(hibernateConfigurator)
                      .configurationFolder(configurationFolder)
                      .build(),
              UnityCatalogServer::start)) {
        assertThat(sendRawGet(observabilityServerConfig, "/livez").statusCode()).isEqualTo(200);
        assertThat(appender.events()).isEmpty();

        var unauthorized = sendRawGet(serverConfig, "/api/2.1/unity-catalog/catalogs?token=secret");
        assertThat(unauthorized.statusCode()).isEqualTo(401);
        assertThat(appender.events())
            .singleElement()
            .satisfies(
                event -> {
                  assertThat(event.level()).isEqualTo(Level.INFO);
                  assertThat(event.message()).isEqualTo("GET /api/2.1/unity-catalog/catalogs");
                  assertThat(event.requestId()).isNotBlank();
                });
      }

      // Now verify a 5xx handler error shares the exact same request_id as the request-start log.
      appender.clear();
      BlockingTaskExecutor executor = BlockingTaskExecutor.builder().numThreads(1).build();
      try (Server server =
          startOnFreePorts(
              (apiPort, observabilityPort) ->
                  new ArmeriaServerBuilder(
                          apiPort,
                          "/api/",
                          "/control/",
                          new ServerProperties(serverProperties),
                          executor)
                      .annotate("failing", new FailingService())
                      .withRequestLogging()
                      .build(),
              candidate -> candidate.start().join())) {
        var errorResponse = sendRawGet(serverConfig, "/api/failing?debug=true");
        assertThat(errorResponse.statusCode()).isEqualTo(500);
        List<CapturedEvent> errorEvents = List.copyOf(appender.events());
        assertThat(errorEvents).hasSize(2);
        assertThat(errorEvents.get(0).level()).isEqualTo(Level.INFO);
        assertThat(errorEvents.get(0).message()).isEqualTo("GET /api/failing");
        assertThat(errorEvents.get(1).level()).isEqualTo(Level.ERROR);
        assertThat(errorEvents.get(1).message()).isEqualTo("Request failed");
        assertThat(errorEvents.get(0).requestId()).isNotBlank();
        assertThat(errorEvents.get(1).requestId()).isEqualTo(errorEvents.get(0).requestId());
      } finally {
        executor.shutdown();
      }
    } finally {
      requestLogger.removeAppender(appender);
      errorLogger.removeAppender(appender);
      Configurator.setLevel(requestLogger.getName(), previousRequestLevel);
      Configurator.setLevel(errorLogger.getName(), previousErrorLevel);
      appender.stop();
    }
  }

  @Test
  public void responseAuthorizationRejectionIsRecorded() throws Exception {
    // Reuse the fixture's database with a handler that deliberately omits filtering.
    unityCatalogServer.stop();
    ServerProperties properties = new ServerProperties(serverProperties);
    Repositories repositories =
        new Repositories(hibernateConfigurator.getSessionFactory(), properties);

    UnfilteredResponseService service = new UnfilteredResponseService();
    BlockingTaskExecutor blockingTaskExecutor =
        BlockingTaskExecutor.builder().numThreads(1).build();
    // One registry per start attempt, so a server that failed to bind leaves nothing in the next.
    List<MetricsRegistries.PrometheusMetrics> registries = new CopyOnWriteArrayList<>();
    try {
      try (Server server =
          startOnFreePorts(
              (apiPort, observabilityPort) -> {
                MetricsRegistries.PrometheusMetrics metrics = MetricsRegistries.createPrometheus();
                registries.add(metrics);
                return new ArmeriaServerBuilder(
                        apiPort, "/api/", "/control/", properties, blockingTaskExecutor)
                    .observabilityPort(observabilityPort)
                    .observabilityService(
                        "/metrics",
                        PrometheusExpositionService.of(metrics.registry().getPrometheusRegistry()))
                    .annotate("unfiltered", service)
                    .withSecurityDecorators(
                        new UnityAccessDecorator(
                            new AllowingAuthorizer(), repositories, properties),
                        (delegate, ctx, req) -> delegate.serve(ctx, req))
                    .meterRegistry(metrics.registry())
                    .build();
              },
              candidate -> candidate.start().join())) {
        var response = sendRawGet(serverConfig, "/api/unfiltered");
        assertThat(response.statusCode()).isEqualTo(403);
        TestUtils.assertHttpApiException(
            response, ErrorCode.PERMISSION_DENIED, UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
        assertThat(response.body()).doesNotContain("sensitive_data");
        TestUtils.assertHttpRequestMetric(
            serverConfig,
            observabilityServerConfig,
            "io.unitycatalog.server.UnityCatalogServerTest$UnfilteredResponseService",
            "unfilteredResponse",
            403,
            1.0);
        assertThat(
                sendRawGet(observabilityServerConfig, "/metrics")
                    .body()
                    .lines()
                    .filter(line -> line.startsWith("http_server_requests_total{"))
                    .toList())
            .hasSize(1);

        for (String query : List.of("", "?include_browse=false")) {
          var denied = sendRawGet(serverConfig, "/api/unfiltered/denied" + query);
          assertThat(denied.statusCode()).isEqualTo(403);
          TestUtils.assertHttpApiException(denied, ErrorCode.PERMISSION_DENIED, "Access denied.");
        }
        TestUtils.assertHttpApiException(
            sendRawGet(serverConfig, "/api/unfiltered/legacy-single"),
            ErrorCode.PERMISSION_DENIED,
            "Access denied.");
        assertThat(service.deniedCalls.get()).isZero();
        var list = sendRawGet(serverConfig, "/api/unfiltered/default-list");
        assertThat(list.statusCode()).isEqualTo(200);
        assertThat(list.body()).isEqualTo("[]");
        TestUtils.assertHttpApiException(
            sendRawGet(serverConfig, "/api/unfiltered/deferred-unchecked"),
            ErrorCode.PERMISSION_DENIED,
            UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
        var absent = sendRawGet(serverConfig, "/api/unfiltered/deferred-absent");
        assertThat(absent.statusCode()).isEqualTo(200);
        assertThat(absent.body()).isEqualTo("{\"table_exists\":false}");
        assertThat(service.deferredCalls.get()).isEqualTo(2);
      }
    } finally {
      registries.forEach(MetricsRegistries.PrometheusMetrics::close);
      blockingTaskExecutor.shutdown();
    }
  }

  /** Builds a server that listens on the given API and observability ports. */
  private interface ServerOnPorts<S> {
    S build(int apiPort, int observabilityPort) throws Exception;
  }

  /**
   * Starts a built server; a port that is already taken fails with a {@link CompletionException}.
   */
  private interface ServerStarter<S> {
    void start(S server) throws Exception;
  }

  /**
   * Builds a server on two fresh ports and starts it, as the fixture does, for a test that stops
   * the fixture's server and runs another on the same database. The ports are only free when
   * picked, so another process can bind one before the server does; that start is retried with
   * fresh ports. Any other failure is rethrown at once. After a start succeeds, {@code
   * serverConfig} and {@code observabilityServerConfig} point at the ports of the server that
   * started.
   */
  private <S extends AutoCloseable> S startOnFreePorts(
      ServerOnPorts<S> serverOnPorts, ServerStarter<S> starter) throws Exception {
    for (int attempt = 1; ; attempt++) {
      int[] ports = findTwoAvailablePorts();
      S server = serverOnPorts.build(ports[0], ports[1]);
      try {
        starter.start(server);
      } catch (CompletionException e) {
        server.close();
        if (!(e.getCause() instanceof ServerPortBindException) || attempt == MAX_START_ATTEMPTS) {
          throw e;
        }
        continue;
      }
      serverConfig.setServerUrl("http://localhost:" + ports[0]);
      observabilityServerConfig = new ServerConfig("http://localhost:" + ports[1], "");
      return server;
    }
  }

  @Test
  public void conflictingResponseAuthorizationPreventsServerStartup() {
    int port = URI.create(serverConfig.getServerUrl()).getPort();
    BlockingTaskExecutor executor = BlockingTaskExecutor.builder().numThreads(1).build();
    try {
      assertThatThrownBy(
              () ->
                  new ArmeriaServerBuilder(
                          port,
                          "/api/",
                          "/control/",
                          new ServerProperties(serverProperties),
                          executor)
                      .annotate("conflicting", new ConflictingResponseService())
                      .build())
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("ConflictingResponseService#conflictingModes")
          .hasMessageContaining("remove the deprecated isList setting");
    } finally {
      executor.shutdown();
    }
  }

  @Test
  public void deferredResponseWithBrowseFallbackPreventsServerStartup() {
    int port = URI.create(serverConfig.getServerUrl()).getPort();
    BlockingTaskExecutor executor = BlockingTaskExecutor.builder().numThreads(1).build();
    try {
      assertThatThrownBy(
              () ->
                  new ArmeriaServerBuilder(
                          port,
                          "/api/",
                          "/control/",
                          new ServerProperties(serverProperties),
                          executor)
                      .annotate("deferred-browse", new DeferredBrowseResponseService())
                      .build())
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("DeferredBrowseResponseService#deferredBrowse")
          .hasMessageContaining("include any BROWSE condition in the authorization expression");
    } finally {
      executor.shutdown();
    }
  }

  public static class DeferredBrowseResponseService implements UnityCatalogRestService {
    @Get("")
    @AuthorizeExpression("true")
    @ResponseAuthorizeFilter(mode = DEFERRED_SINGLE, browse = "true")
    public HttpResponse deferredBrowse() {
      return HttpResponse.ofJson(List.of());
    }
  }

  @SuppressWarnings("deprecation")
  public static class ConflictingResponseService implements UnityCatalogRestService {
    @Get("")
    @AuthorizeExpression("true")
    @ResponseAuthorizeFilter(isList = false, mode = LIST)
    public HttpResponse conflictingModes() {
      return HttpResponse.ofJson(List.of());
    }
  }

  @SuppressWarnings("deprecation") // Exercise the annotation used by existing handlers.
  public static class UnfilteredResponseService implements UnityCatalogRestService {
    private final AtomicInteger deniedCalls = new AtomicInteger();
    private final AtomicInteger deferredCalls = new AtomicInteger();

    @Get("/legacy-single")
    @AuthorizeExpression("false")
    @ResponseAuthorizeFilter(isList = false)
    public HttpResponse legacySingleResponse() {
      deniedCalls.incrementAndGet();
      return HttpResponse.ofJson(List.of());
    }

    @Get("/default-list")
    @AuthorizeExpression("false")
    @ResponseAuthorizeFilter
    public HttpResponse defaultList() {
      var items = List.of();
      ServiceRequestContext.current()
          .attr(UnityAccessDecorator.RESULT_FILTER_ATTR)
          .filter(SecurableType.TABLE, items);
      return HttpResponse.ofJson(items);
    }

    @Get("/deferred-unchecked")
    @AuthorizeExpression("false")
    @ResponseAuthorizeFilter(mode = DEFERRED_SINGLE)
    public HttpResponse uncheckedDeferredResponse() {
      deferredCalls.incrementAndGet();
      return HttpResponse.ofJson(Map.of("sensitive_data", "must-not-leak"));
    }

    @Get("/deferred-absent")
    @AuthorizeExpression("false")
    @ResponseAuthorizeFilter(mode = DEFERRED_SINGLE)
    public HttpResponse absentDeferredResponse() {
      deferredCalls.incrementAndGet();
      ServiceRequestContext.current()
          .attr(UnityAccessDecorator.RESULT_FILTER_ATTR)
          .completeAbsentResult();
      return HttpResponse.ofJson(Map.of("table_exists", false));
    }

    @Get("/denied")
    @AuthorizeExpression("false")
    @ResponseAuthorizeFilter(mode = SINGLE, browse = "true")
    public HttpResponse deniedResponse(@Param("include_browse") Optional<Boolean> includeBrowse) {
      deniedCalls.incrementAndGet();
      return HttpResponse.ofJson(Map.of("sensitive_data", "must-not-leak"));
    }

    @Get("")
    @AuthorizeExpression("true")
    @ResponseAuthorizeFilter(mode = SINGLE)
    public HttpResponse unfilteredResponse() {
      return HttpResponse.ofJson(Map.of("sensitive_data", "must-not-leak"));
    }
  }

  public static class FailingService implements UnityCatalogRestService {
    @Get("")
    public HttpResponse fail() {
      throw new IllegalStateException("boom");
    }
  }

  private record CapturedEvent(Level level, String message, String requestId, String loggerName) {}

  private static final class CapturingAppender extends AbstractAppender {

    private final List<CapturedEvent> events = new CopyOnWriteArrayList<>();

    private CapturingAppender() {
      super(
          "UnityCatalogServerTest",
          null,
          null,
          true,
          org.apache.logging.log4j.core.config.Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      events.add(
          new CapturedEvent(
              event.getLevel(),
              event.getMessage().getFormattedMessage(),
              event.getContextData().getValue("request_id"),
              event.getLoggerName()));
    }

    List<CapturedEvent> events() {
      return events;
    }

    void clear() {
      events.clear();
    }
  }
}
