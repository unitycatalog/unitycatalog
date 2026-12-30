package io.unitycatalog.cli;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.base.Throwables;
import com.sun.net.httpserver.HttpServer;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.exceptions.CommitStateUnknownException;
import io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException;
import io.delta.storage.commit.uccommitcoordinator.UCTokenBasedRestClient;
import io.unitycatalog.cli.delta.DeltaKernelUtils;
import io.unitycatalog.cli.delta.DeltaKernelWriteUtils;
import io.unitycatalog.cli.utils.CliException;
import io.unitycatalog.cli.utils.Oauth2CliExchange;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.auth.TokenProvider;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/** Checks which URL each CLI client sends its requests to, and the reason for a failure. */
public class UnityCatalogCliTest {

  private HttpServer server;
  private int responseStatus = 200;
  private String responseBody;
  private int requestsUntilStop;
  private final List<String> requestPaths = new CopyOnWriteArrayList<>();
  private final List<String> authorizationHeaders = new CopyOnWriteArrayList<>();
  private final List<String> upgradeHeaders = new CopyOnWriteArrayList<>();

  @BeforeEach
  public void setUp() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          requestPaths.add(exchange.getRequestURI().getRawPath());
          authorizationHeaders.add(
              String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
          upgradeHeaders.add(String.valueOf(exchange.getRequestHeaders().getFirst("Upgrade")));
          byte[] body = responseBody.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          // The next request needs a new connection, which a stopped server refuses.
          exchange.getResponseHeaders().set("Connection", "close");
          exchange.sendResponseHeaders(responseStatus, body.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
          }
          if (requestPaths.size() == requestsUntilStop) {
            server.stop(0);
          }
        });
    server.start();
  }

  @AfterEach
  public void tearDown() {
    server.stop(0);
  }

  static Stream<Arguments> serverPaths() {
    return Stream.of(
        Arguments.of("", ""),
        Arguments.of("/", ""),
        Arguments.of("/uc", "/uc"),
        Arguments.of("/uc/", "/uc"),
        Arguments.of("/gateway/uc//", "/gateway/uc"),
        Arguments.of("/my%20gateway", "/my%20gateway"),
        Arguments.of("/api/2.1/unity-catalog", ""),
        Arguments.of("/api/2.1/unity-catalog/", ""),
        Arguments.of("/api/1.0/unity-control", ""),
        Arguments.of("/api/1.0/unity-control/", ""),
        Arguments.of("/uc/api/2.1/unity-catalog", "/uc"),
        Arguments.of("/uc//api/1.0/unity-control/", "/uc"),
        Arguments.of("/api/2.1/unity-catalog/uc", "/api/2.1/unity-catalog/uc"),
        Arguments.of("/api/2.1", "/api/2.1"));
  }

  @ParameterizedTest
  @MethodSource("serverPaths")
  public void testCatalogClientKeepsServerPath(String serverPath, String expectedPrefix) {
    responseBody = "{\"catalogs\":[]}";
    runCli(serverPath, "catalog", "list");
    assertThat(requestPaths).containsExactly(expectedPrefix + "/api/2.1/unity-catalog/catalogs");
    assertThat(authorizationHeaders).containsExactly("Bearer test-token");
    // HTTP/1.1, without the h2c upgrade that can corrupt a large response.
    assertThat(upgradeHeaders).containsExactly("null");
  }

  @ParameterizedTest
  @MethodSource("serverPaths")
  public void testControlClientKeepsServerPath(String serverPath, String expectedPrefix) {
    responseBody = "{\"Resources\":[]}";
    runCli(serverPath, "user", "list");
    assertThat(requestPaths).containsExactly(expectedPrefix + "/api/1.0/unity-control/scim2/Users");
    assertThat(authorizationHeaders).containsExactly("Bearer test-token");
    assertThat(upgradeHeaders).containsExactly("null");
  }

  @ParameterizedTest
  @MethodSource("serverPaths")
  public void testAuthLoginKeepsServerPath(String serverPath, String expectedPrefix) {
    responseBody = "{\"access_token\":\"exchanged-token\"}";
    JsonNode output = runCli(serverPath, "auth", "login", "--identity_token", "identity-token");
    assertThat(requestPaths).containsExactly(expectedPrefix + "/api/1.0/unity-control/auth/tokens");
    assertThat(output.get("access_token").asText()).isEqualTo("exchanged-token");
  }

  static Stream<Arguments> deltaServerPaths() {
    // Delta's client builds its base path from the decoded URI path, so an encoded path such as
    // /my%20gateway fails there whatever URI the CLI passes.
    return serverPaths().filter(arguments -> !((String) arguments.get()[0]).contains("%"));
  }

  @ParameterizedTest
  @MethodSource("deltaServerPaths")
  public void testManagedTableCreateHandsServerUriToDeltaCommitClient(
      String serverPath, String expectedPrefix) throws Exception {
    responseBody =
        "{\"id\":\"staging-id\",\"staging_location\":\"file:///tmp/staging\","
            + "\"metastore_id\":\"metastore-id\"}";
    List<String> commitClientUris = new CopyOnWriteArrayList<>();
    try (MockedStatic<DeltaKernelUtils> deltaKernelUtils =
        Mockito.mockStatic(DeltaKernelUtils.class)) {
      deltaKernelUtils
          .when(
              () ->
                  DeltaKernelUtils.createDeltaTable(
                      any(), any(), any(), any(), any(), any(), any()))
          .thenAnswer(
              invocation -> {
                commitClientUris.add(invocation.getArgument(4));
                return Map.of();
              });
      runCli(
          serverPath,
          "table",
          "create",
          "--full_name",
          "c.s.t",
          "--columns",
          "id INT",
          "--table_type",
          "MANAGED");
    }
    assertThat(commitClientUris).hasSize(1);

    requestPaths.clear();
    try (UCTokenBasedRestClient commitClient =
        new UCTokenBasedRestClient(
            commitClientUris.get(0),
            TokenProvider.create(Map.of("type", "static", "token", "test-token")),
            Map.of())) {
      assertThat(commitClient.getMetastoreId()).isEqualTo("metastore-id");
    }
    assertThat(requestPaths)
        .containsExactly(expectedPrefix + "/api/2.1/unity-catalog/metastore_summary");
  }

  @ParameterizedTest
  @CsvSource({
    "s3://bucket/table, DELTA, true",
    "s3://bucket/table, PARQUET, false",
    "/tmp/uc-cli-table, DELTA, false"
  })
  public void testExternalTableCreateRequestsPathCredentialsForDeltaOnCloudStorage(
      String location, String format, boolean isPathCredentialRequested) {
    responseBody = "{}";
    try (MockedStatic<DeltaKernelUtils> deltaKernelUtils =
        Mockito.mockStatic(DeltaKernelUtils.class)) {
      deltaKernelUtils
          .when(
              () ->
                  DeltaKernelUtils.createDeltaTable(
                      any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(Map.of());
      runCli(
          "",
          "table",
          "create",
          "--full_name",
          "c.s.t",
          "--columns",
          "id INT",
          "--storage_location",
          location,
          "--format",
          format);
    }
    assertThat(requestPaths.contains("/api/2.1/unity-catalog/temporary-path-credentials"))
        .isEqualTo(isPathCredentialRequested);
    assertThat(requestPaths).contains("/api/2.1/unity-catalog/tables");
  }

  static Stream<Arguments> failures() {
    String error = "{\"error_code\":\"NOT_FOUND\",\"message\":\"No x\"}";
    return Stream.of(
        // From the server, through each client and through an error of the CLI that wraps it.
        Arguments.of("table get --full_name c.s.t", error, "No x (NOT_FOUND)"),
        Arguments.of("user get --id u", error, "No x (NOT_FOUND)"),
        // The login does not send the auth token, so an invalid one must not stop it.
        Arguments.of("auth login --identity_token t --auth_token x\n", error, "No x (NOT_FOUND)"),
        Arguments.of("function call --full_name c.s.f --input_params 1", error, "No x (NOT_FOUND)"),
        // A Delta API error, a SCIM error, and answers from a proxy in front of the server.
        Arguments.of(
            "table read --full_name c.s.t",
            "{\"error\":{\"message\":\"No t\",\"type\":\"NoSuchTableException\"}}",
            "No t (NoSuchTableException)"),
        Arguments.of("user get --id u", "{\"detail\":\"No user\"}", "No user"),
        Arguments.of("catalog list", "<html>", "listCatalogs call failed with: 404 - <html>"),
        Arguments.of("auth login --identity_token t", "", "Error authenticating - 404 "),
        // From the CLI itself.
        Arguments.of(
            "catalog list --server http://127.0.0.1:1",
            "",
            "Cannot connect to http://127.0.0.1:1. Is the server running?"),
        Arguments.of(
            "user get --id u --server http://127.0.0.1:1",
            "",
            "Cannot connect to http://127.0.0.1:1. Is the server running?"),
        Arguments.of(
            "function call --full_name c.s.f --input_params 1 --server http://127.0.0.1:1",
            "",
            "Cannot connect to http://127.0.0.1:1. Is the server running?"),
        // An unknown host. An uppercase scheme gets the default port too.
        Arguments.of(
            "catalog list --server HTTP://uc.invalid",
            "",
            "Cannot connect to HTTP://uc.invalid:8080. Is the server running?"),
        Arguments.of(
            "catalog list --server HTTPS://uc.invalid",
            "",
            "Cannot connect to HTTPS://uc.invalid:443. Is the server running?"),
        Arguments.of(
            "catalog list --server http://my_host:80",
            "",
            "Invalid server URL: http://my_host:80. It must start with http:// or https:// and have"
                + " a valid host name."),
        Arguments.of(
            "catalog list --server 127.0.0.1:8080",
            "",
            "Invalid server URL: 127.0.0.1:8080. It must start with http:// or https:// and have a"
                + " valid host name."),
        Arguments.of(
            "table create --full_name c.s.t --columns id --storage_location /tmp/t",
            "",
            "Invalid column definition: id\nCaused by: Expected <name> <type>, got: id"));
  }

  @ParameterizedTest
  @MethodSource("failures")
  public void testFailureReason(String command, String response, String reason) {
    responseStatus = 404;
    responseBody = response;
    assertThatThrownBy(() -> runCli("", command.split(" ")))
        .extracting(UnityCatalogCli::getReason)
        .isEqualTo(reason);
  }

  @ParameterizedTest
  @ValueSource(strings = {"catalog list", "user get --id u"})
  public void testInvalidAuthTokenIsNotPrinted(String command) {
    assertThatThrownBy(() -> runCli("", (command + " --auth_token secret\n").split(" ")))
        .extracting(UnityCatalogCli::getReason, Throwables::getStackTraceAsString)
        .satisfiesExactly(
            reason -> assertThat(reason).isEqualTo("The auth token contains an invalid character"),
            stackTrace -> assertThat(stackTrace).asString().doesNotContain("secret"));
  }

  @Test
  public void testFailureReasonOfPythonInvocation() {
    responseBody =
        """
        {"name":"f","input_params":{"parameters":[{"name":"a","type_name":"INT","position":0}]}}
        """;
    assertThatThrownBy(
            () -> runCli("", "function", "call", "--full_name", "c.s.f", "--input_params", "x"))
        .extracting(UnityCatalogCli::getReason)
        .isEqualTo(
            "Failed to execute function c.s.f: Error invoking Python script: For input string:"
                + " \"x\"");
  }

  @Test
  public void testFailureReasonWithoutMessage() {
    assertThat(UnityCatalogCli.getReason(new IllegalStateException()))
        .isEqualTo("java.lang.IllegalStateException");
    assertThat(UnityCatalogCli.getReason(new CliException("outer", new ClosedChannelException())))
        .isEqualTo("outer\nCaused by: java.nio.channels.ClosedChannelException");
    // The message of this one is only the path.
    assertThat(UnityCatalogCli.getReason(new CliException("outer", new AccessDeniedException("f"))))
        .isEqualTo("outer\nCaused by: java.nio.file.AccessDeniedException: f");
  }

  /** The server stops once it has sent the table, or the table and its credentials. */
  @ParameterizedTest
  @CsvSource({"read, 1", "read, 2", "write, 1", "write, 2"})
  public void testServerStopsDuringTableOperation(String operation, int requests) {
    responseBody =
        """
        {"catalog_name":"c","schema_name":"s","name":"t","table_id":"id","table_type":"MANAGED",
         "data_source_format":"DELTA","storage_location":"file:///tmp/t",
         "properties":{"delta.feature.catalogManaged":"supported"}}
        """;
    requestsUntilStop = requests;
    assertThatThrownBy(() -> runCli("", "table", operation, "--full_name", "c.s.t"))
        .extracting(UnityCatalogCli::getReason)
        .asString()
        .startsWith("Cannot connect to http://127.0.0.1:");
    assertThat(requestPaths).hasSize(requests);
  }

  static Stream<Arguments> lostCommitReplies() {
    String conflict = "{\"error\":{\"message\":\"v1 exists\",\"type\":\"ConflictException\"}}";
    String busy = "{\"error_code\":\"BUSY\",\"message\":\"Too many requests\"}";
    return Stream.of(
        // The server saved the first attempt, so it refuses the second one.
        Arguments.of(
            new CommitStateUnknownException(
                1,
                2,
                new CommitFailedException(true, true, "", new ApiException(409, null, conflict))),
            "v1 exists (ConflictException)\n"),
        // The last retry got an error, no answer, or no connection.
        Arguments.of(
            new MaxCommitRetryLimitReachedException(1, 200, new ApiException(429, null, busy)),
            "Too many requests (BUSY)\n"),
        Arguments.of(
            new MaxCommitRetryLimitReachedException(
                1, 200, new ApiException(503, null, "{\"detail\":\"No server\"}")),
            "No server\n"),
        Arguments.of(
            new MaxCommitRetryLimitReachedException(
                1, 200, new ApiException(new EOFException("EOF"))),
            "Failed to write sample data to Delta table s3://bucket/t\nCaused by: EOF\n"),
        Arguments.of(
            new MaxCommitRetryLimitReachedException(
                1, 200, new ApiException(new ConnectException())),
            "Cannot connect to http://127.0.0.1:"));
  }

  @ParameterizedTest
  @MethodSource("lostCommitReplies")
  public void testLostCommitReply(RuntimeException commitError, String reason) {
    responseBody = "{\"data_source_format\":\"DELTA\",\"storage_location\":\"s3://bucket/t\"}";
    try (MockedStatic<DeltaKernelWriteUtils> deltaKernelWriteUtils =
        Mockito.mockStatic(DeltaKernelWriteUtils.class)) {
      deltaKernelWriteUtils
          .when(() -> DeltaKernelWriteUtils.writeSampleDataToDeltaTable(any(), any(), any(), any()))
          .thenThrow(commitError);
      assertThatThrownBy(() -> runCli("", "table", "write", "--full_name", "c.s.t"))
          .hasStackTraceContaining("for version 1 failed")
          .extracting(UnityCatalogCli::getReason)
          .asString()
          .startsWith(reason)
          .contains("for version 1 failed")
          .endsWith(
              "\nThe commit may have been saved anyway. Check the table before you try again.");
    }
  }

  /** Runs {@code main} in a child JVM, because it exits, and outside the Unity Catalog folder. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testMainFailure(boolean isDebug, @TempDir Path dir) throws Exception {
    Path out = dir.resolve("out");
    Path err = dir.resolve("err");
    // In a coverage run, the child adds to the file of this JVM instead of writing its own.
    String coverageFile = System.getProperty("jacoco-agent.destfile", "jacoco.exec");
    ProcessBuilder cli =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Djacoco-agent.destfile=" + Path.of(coverageFile).toAbsolutePath(),
                "-cp",
                System.getProperty("java.class.path"),
                UnityCatalogCli.class.getName(),
                "auth",
                "login")
            .directory(dir.toFile())
            .redirectOutput(out.toFile())
            .redirectError(err.toFile());
    cli.environment().compute("UC_DEBUG", (name, value) -> isDebug ? "1" : null);

    Process child = cli.start();
    try {
      assertThat(child.waitFor(30, TimeUnit.SECONDS)).as("CLI process exited").isTrue();
      assertThat(child.exitValue()).isEqualTo(1);
    } finally {
      if (child.isAlive()) {
        child.destroyForcibly();
        child.waitFor(5, TimeUnit.SECONDS);
      }
    }
    assertThat(out).isEmptyFile();
    assertThat(err)
        .content()
        .contains("Error: Cannot find etc/conf/server.properties. Run the command from the Unity")
        .doesNotContain("Caused by")
        .matches(text -> text.contains("\tat io.unitycatalog.cli.AuthCli.login(") == isDebug);
  }

  @Test
  public void testUnreachableIdentityProviderIsNotTakenForTheServer() {
    try (MockedConstruction<Oauth2CliExchange> exchange =
        Mockito.mockConstruction(
            Oauth2CliExchange.class,
            (mock, context) ->
                Mockito.when(mock.authenticate()).thenThrow(new ConnectException("Refused")))) {
      testFailureReason(
          "auth login", "", "Cannot log in with the identity provider\nCaused by: Refused");
    }
  }

  private JsonNode runCli(String serverPath, String... args) {
    String serverUrl = "http://127.0.0.1:" + server.getAddress().getPort() + serverPath;
    return TestUtils.executeCliCommand(
        Stream.concat(
                Stream.of(args),
                Stream.of("--server", serverUrl, "--auth_token", "test-token", "--output", "json"))
            .toList());
  }
}
