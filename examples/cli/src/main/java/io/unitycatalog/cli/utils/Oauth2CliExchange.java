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
import java.awt.Desktop;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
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

    // Create HttpServer instance
    HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);

    AuthCallbackHandler authCallbackHandler = new AuthCallbackHandler();
    // Create a context for the root path "/"
    server.createContext("/", authCallbackHandler);

    // Set the server executor (optional)
    server.setExecutor(null); // Use default executor

    // Start the server
    server.start();

    System.out.println("Listening on port: " + port);

    String redirectUrl = "http://localhost:" + port;

    byte[] stateBytes = new byte[16];
    new SecureRandom().nextBytes(stateBytes);

    String authUrl =
        authorizationUrl
            + "?"
            + new OAuthAuthorizationForm()
                .responseType(ResponseType.CODE)
                .clientId(clientId)
                .redirectUri(redirectUrl)
                .scope("openid profile email")
                .state(Hex.encodeHexString(stateBytes))
                .toUrlQueryString();

    System.out.println("Attempting to open the authorization page in your default browser.");
    System.out.println("If the browser does not open, you can manually open the following URL:");
    System.out.println();
    System.out.println(authUrl);
    System.out.println();

    if (!openInBrowser(authUrl)) {
      System.out.println("Could not open a browser. Open the URL above to continue.");
    }

    String authCode;
    try {
      authCode = authCallbackHandler.value().get();
      System.out.println("Received authentication response.");
    } catch (InterruptedException e) {
      // Bail if we get interrupted.
      return null;
    } catch (ExecutionException e) {
      throw new IOException(e.getCause().getMessage(), e.getCause());
    } finally {
      server.stop(0);
    }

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

  /** Opens the url in the default browser, and returns whether that worked. */
  private static boolean openInBrowser(String url) {
    if (Desktop.isDesktopSupported() && Desktop.getDesktop().isSupported(Desktop.Action.BROWSE)) {
      try {
        Desktop.getDesktop().browse(URI.create(url));
        return true;
      } catch (IOException e) {
        // Fall back to the launcher of the operating system.
      }
    }
    return launch(browserCommand(System.getProperty("os.name"), url));
  }

  /** The command that opens the url in the default browser on the operating system osName. */
  static List<String> browserCommand(String osName, String url) {
    String os = osName.toLowerCase(Locale.ROOT);
    if (os.startsWith("mac")) {
      return List.of("open", url);
    } else if (os.startsWith("windows")) {
      return List.of("rundll32", "url.dll,FileProtocolHandler", url);
    } else {
      return List.of("xdg-open", url);
    }
  }

  /** Starts the command, and returns false if it could not be started. */
  static boolean launch(List<String> command) {
    try {
      new ProcessBuilder(command).start();
      return true;
    } catch (IOException e) {
      return false;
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

      // The identity provider sends an error instead of a code when the login fails (RFC 6749,
      // section 4.1.2.1), for example when the user denies access.
      List<String> errors = parameters.get("error");
      if (errors != null) {
        respond(exchange, HTTP_BAD_REQUEST, "Login failed. See the terminal for details.");
        List<String> descriptions = parameters.get("error_description");
        String detail = descriptions == null ? "" : " (" + descriptions.get(0) + ")";
        futureValue.completeExceptionally(
            new IOException("Login failed: " + errors.get(0) + detail));
        return;
      }

      // Get the authorization flow code
      List<String> codes = parameters.get(OAuthAuthorizationInfo.JSON_PROPERTY_CODE);
      if (codes == null) {
        // Not a response from the identity provider: keep waiting for it.
        respond(exchange, HTTP_BAD_REQUEST, "No authorization code in the request.");
        return;
      }

      respond(exchange, HTTP_OK, "User validated with identity provider.");

      // Set the response value
      futureValue.complete(codes.get(0));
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
