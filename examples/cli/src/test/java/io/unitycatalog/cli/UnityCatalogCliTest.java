package io.unitycatalog.cli;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import io.delta.storage.commit.uccommitcoordinator.UCTokenBasedRestClient;
import io.unitycatalog.cli.delta.DeltaKernelUtils;
import io.unitycatalog.cli.utils.Oauth2CliExchange;
import io.unitycatalog.client.auth.TokenProvider;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * Checks which URL each CLI client sends its requests to for a given {@code --server}, and what the
 * CLI prints when a command fails.
 */
public class UnityCatalogCliTest {

  private HttpServer server;
  private int responseStatus = 200;
  private String responseBody;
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
          exchange.sendResponseHeaders(responseStatus, body.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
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
    String notFound = "{\"error_code\":\"NOT_FOUND\",\"message\":\"x does not exist\"}";
    return Stream.of(
        Arguments.of("table get --full_name c.s.t", notFound, "x does not exist (NOT_FOUND)"),
        Arguments.of("user get --id u", notFound, "x does not exist (NOT_FOUND)"),
        Arguments.of("auth login --identity_token t", notFound, "x does not exist (NOT_FOUND)"),
        Arguments.of(
            "function call --full_name c.s.f --input_params 1",
            notFound,
            "x does not exist (NOT_FOUND)"),
        // The SCIM format, which the user API uses for some errors.
        Arguments.of(
            "user create --name a --email a@b.c",
            "{\"status\":\"409\",\"detail\":\"User already exists: a@b.c\"}",
            "User already exists: a@b.c"),
        // Not from the server, but from a proxy in front of it.
        Arguments.of("catalog list", "<html>", "listCatalogs call failed with: 404 - <html>"),
        Arguments.of(
            "catalog list --server http://127.0.0.1:1",
            "",
            "Cannot connect to http://127.0.0.1:1. Is the server running?"),
        Arguments.of(
            "user list --server http://127.0.0.1:1",
            "",
            "Cannot connect to http://127.0.0.1:1. Is the server running?"),
        // The message of the JDK for this repeats the token.
        Arguments.of(
            "catalog list --auth_token secret\r",
            "",
            "The auth token has a character that an HTTP header cannot contain"),
        Arguments.of(
            "table create --full_name c.s.t --columns id --storage_location /tmp/uc-cli-table",
            "",
            "Invalid column definition: id\nCaused by: Expected <name> <type>, got: id"));
  }

  @ParameterizedTest
  @MethodSource("failures")
  public void testFailurePrintsItsReasonWithoutStackTrace(
      String command, String response, String reason) {
    responseStatus = 404;
    responseBody = response;
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    int exitCode = execute(err, command.split(" "));
    assertThat(err.toString()).isEqualToNormalizingNewlines("Error: " + reason + "\n");
    assertThat(exitCode).isEqualTo(1);
  }

  @Test
  public void testUnreachableIdentityProviderIsNotTakenForTheServer() {
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    try (MockedConstruction<Oauth2CliExchange> exchange =
        Mockito.mockConstruction(
            Oauth2CliExchange.class,
            (mock, context) ->
                Mockito.when(mock.authenticate())
                    .thenThrow(new ConnectException("Connection refused")))) {
      execute(err, "auth", "login");
    }
    assertThat(err.toString())
        .isEqualToNormalizingNewlines(
            "Error: Cannot log in with the identity provider\nCaused by: Connection refused\n");
  }

  @Test
  public void testSuccessPrintsNoError() {
    responseBody = "{\"catalogs\":[]}";
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    int exitCode = execute(err, "catalog", "list");
    assertThat(err.toString()).isEmpty();
    assertThat(exitCode).isZero();
  }

  private int execute(ByteArrayOutputStream err, String... args) {
    return UnityCatalogCli.execute(
        withServer("", args).toArray(String[]::new), new PrintStream(err, /* autoFlush= */ true));
  }

  private JsonNode runCli(String serverPath, String... args) {
    return TestUtils.executeCliCommand(withServer(serverPath, args));
  }

  /** Adds the stub server and a token. An option that {@code args} already has keeps its value. */
  private List<String> withServer(String serverPath, String... args) {
    String serverUrl = "http://127.0.0.1:" + server.getAddress().getPort() + serverPath;
    return Stream.concat(
            Stream.of(args),
            Stream.of("--server", serverUrl, "--auth_token", "test-token", "--output", "json"))
        .toList();
  }
}
