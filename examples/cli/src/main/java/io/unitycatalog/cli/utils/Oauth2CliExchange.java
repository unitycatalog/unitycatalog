package io.unitycatalog.cli.utils;

import static java.net.HttpURLConnection.HTTP_BAD_REQUEST;
import static java.net.HttpURLConnection.HTTP_OK;
import static java.net.URLDecoder.decode;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.mapping;
import static java.util.stream.Collectors.toList;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.unitycatalog.control.model.AuthorizationGrantType;
import io.unitycatalog.control.model.OAuthAccessTokenForm;
import io.unitycatalog.control.model.OAuthAuthorizationForm;
import io.unitycatalog.control.model.OAuthAuthorizationInfo;
import io.unitycatalog.control.model.ResponseType;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.regex.Pattern;
import org.apache.commons.codec.binary.Hex;

/** Simple OAuth2 authentication flow for the CLI. */
public class Oauth2CliExchange {

  private static final ObjectMapper mapper = new ObjectMapper();

  Properties serverProperties = new Properties();

  public Oauth2CliExchange() throws IOException {
    // TODO: Probably should retrieve this from the server or do exchange server side
    try (InputStream input = Files.newInputStream(Paths.get("etc/conf/server.properties"))) {
      serverProperties.load(input);
    }
  }

  /**
   * The client secret from {@code UC_SERVER_CLIENT_SECRET}, or else from {@code
   * server.client-secret} in the file. The variable name and the line-break trimming match the
   * server (see Secrets in configuration.md).
   */
  public static String clientSecret(Map<String, String> env, Properties fileProperties) {
    String secret = env.getOrDefault("UC_SERVER_CLIENT_SECRET", "").replaceAll("[\\r\\n]+$", "");
    return secret.isEmpty() ? fileProperties.getProperty("server.client-secret") : secret;
  }

  // TODO: Some of this should probably be done server side.
  public String authenticate() throws IOException {

    // TODO: These properties, especially client-secret should probably be server side.
    String authorizationUrl = serverProperties.getProperty("server.authorization-url");
    String tokenUrl = serverProperties.getProperty("server.token-url");
    String clientId = serverProperties.getProperty("server.client-id");
    String clientSecret = clientSecret(System.getenv(), serverProperties);

    // Find a random available port
    int port = findAvailablePort();

    byte[] stateBytes = new byte[16];
    new SecureRandom().nextBytes(stateBytes);
    String state = Hex.encodeHexString(stateBytes);

    // Listen on the loopback address only, so that other hosts can't send a code to the callback.
    HttpServer server =
        HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0);

    AuthCallbackHandler authCallbackHandler = new AuthCallbackHandler(state);
    // Create a context for the root path "/"
    server.createContext("/", authCallbackHandler);

    // Set the server executor (optional)
    server.setExecutor(null); // Use default executor

    // Start the server
    server.start();

    System.out.println("Listening on port: " + port);

    String redirectUrl = "http://localhost:" + port;

    String authUrl =
        authorizationUrl
            + "?"
            + new OAuthAuthorizationForm()
                .responseType(ResponseType.CODE)
                .clientId(clientId)
                .redirectUri(redirectUrl)
                .scope("openid profile email")
                .state(state)
                .toUrlQueryString();

    System.out.println("Attempting to open the authorization page in your default browser.");
    System.out.println("If the browser does not open, you can manually open the following URL:");
    System.out.println();
    System.out.println(authUrl);
    System.out.println();

    Runtime runtime = Runtime.getRuntime();

    try {
      // TODO: Make this work on different operating-systems.
      Process exec = runtime.exec("/usr/bin/open " + authUrl);
      exec.waitFor();

      //      try (BufferedInputStream errorStream = new BufferedInputStream(exec.getErrorStream()))
      // {
      //        String errorResponse = new String(errorStream.readAllBytes());
      //        if (!errorResponse.isEmpty()) {
      //          System.out.println(errorResponse);
      //        }
      //      }
    } catch (InterruptedException e) {
      // IGNORE - we couldn't automatically open a browser tab.
    }

    String authCode;
    try {
      authCode = authCallbackHandler.value().get();
      System.out.println("Received authentication response.");
    } catch (InterruptedException | ExecutionException e) {
      // Bail if we get interrupted.
      return null;
    }

    server.stop(0);

    String tokenBody =
        new OAuthAccessTokenForm()
            .grantType(AuthorizationGrantType.AUTHORIZATION_CODE)
            .code(authCode)
            .redirectUri(redirectUrl)
            .toUrlQueryString();

    String authorization =
        "Basic " + Base64.getEncoder().encodeToString((clientId + ":" + clientSecret).getBytes());

    // TODO: Replace this with a more modern web-client
    HttpURLConnection urlConnection = (HttpURLConnection) new URL(tokenUrl).openConnection();
    urlConnection.setRequestMethod("POST");
    urlConnection.setDoInput(true);
    urlConnection.setDoOutput(true);
    urlConnection.setUseCaches(false);
    urlConnection.setRequestProperty("accept", "application/json");
    urlConnection.setRequestProperty("content-type", "application/x-www-form-urlencoded");
    urlConnection.setRequestProperty("authorization", authorization);
    PrintStream printStream =
        new PrintStream(new BufferedOutputStream(urlConnection.getOutputStream()));
    printStream.print(tokenBody);
    printStream.close();
    urlConnection.connect();

    if (urlConnection.getResponseCode() == HTTP_OK) {
      String tokenResponse;
      try (InputStream inputStream = urlConnection.getInputStream()) {
        tokenResponse = new String(inputStream.readAllBytes());
      }
      System.out.println("Received token response.");
      Map<String, String> tokenResponseParams =
          mapper.readValue(tokenResponse, new TypeReference<>() {});
      urlConnection.disconnect();
      return tokenResponseParams.get("id_token");
    } else {
      String errorResponse;
      try (InputStream inputStream = urlConnection.getErrorStream()) {
        errorResponse = new String(inputStream.readAllBytes());
      }
      System.out.println(errorResponse);
      urlConnection.disconnect();
      return null;
    }
  }

  private int findAvailablePort() throws IOException {
    String port = serverProperties.getProperty("server.redirect-port");
    if (port != null && !port.isBlank()) {
      return Integer.parseInt(port);
    } else {
      try (ServerSocket serverSocket = new ServerSocket(0)) {
        return serverSocket.getLocalPort();
      }
    }
  }

  static class AuthCallbackHandler implements HttpHandler {

    CompletableFuture<String> futureValue = new CompletableFuture<>();

    private final String expectedState;

    AuthCallbackHandler(String expectedState) {
      this.expectedState = expectedState;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {

      // Get request query parameters
      String query = exchange.getRequestURI().getQuery();
      Map<String, List<String>> parameters =
          Pattern.compile("&")
              .splitAsStream(query == null ? "" : query)
              .filter(s -> !s.isEmpty())
              .map(s -> Arrays.copyOf(s.split("=", 2), 2))
              .collect(
                  groupingBy(
                      s -> decode(s[0], StandardCharsets.UTF_8),
                      mapping(s -> decode(s[1], StandardCharsets.UTF_8), toList())));

      // Ignore a callback that doesn't carry the state this login sent: it was not started by it.
      List<String> states = parameters.get(OAuthAuthorizationInfo.JSON_PROPERTY_STATE);
      if (states == null || !states.equals(List.of(expectedState))) {
        respond(exchange, HTTP_BAD_REQUEST, "The state parameter does not match this login.");
        return;
      }

      // Get the authorization flow code
      String value = parameters.get(OAuthAuthorizationInfo.JSON_PROPERTY_CODE).get(0);

      respond(exchange, HTTP_OK, "User validated with identity provider.");

      // Set the response value
      futureValue.complete(value);
    }

    private static void respond(HttpExchange exchange, int status, String response)
        throws IOException {
      exchange.sendResponseHeaders(status, response.getBytes().length);
      OutputStream os = exchange.getResponseBody();
      os.write(response.getBytes());
      os.close();
    }

    Future<String> value() {
      return futureValue;
    }
  }
}
