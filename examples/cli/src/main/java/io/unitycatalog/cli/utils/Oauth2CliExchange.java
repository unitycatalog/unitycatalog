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
import java.awt.AWTError;
import java.awt.Desktop;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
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
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.apache.commons.codec.binary.Hex;

/** Simple OAuth2 authentication flow for the CLI. */
public class Oauth2CliExchange {

  private static final ObjectMapper mapper = new ObjectMapper();

  Properties serverProperties = new Properties();

  private String accessToken;

  public Oauth2CliExchange() throws IOException {
    // TODO: Probably should retrieve this from the server or do exchange server side
    try (InputStream input = Files.newInputStream(Paths.get("etc/conf/server.properties"))) {
      serverProperties.load(input);
    }
  }

  Oauth2CliExchange(Properties serverProperties) {
    this.serverProperties = serverProperties;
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

  /** The tokens in an identity provider's token response. */
  public record IdpTokens(String idToken, String accessToken) {}

  /** Reads the tokens from the body of an identity provider's token response. */
  public static IdpTokens idpTokens(String tokenResponse) throws IOException {
    Map<String, String> params = mapper.readValue(tokenResponse, new TypeReference<>() {});
    return new IdpTokens(params.get("id_token"), params.get("access_token"));
  }

  /** The identity provider's access token from the last {@link #authenticate()}, or null. */
  public String accessToken() {
    return accessToken;
  }

  // TODO: Some of this should probably be done server side.
  public String authenticate() throws IOException {
    return authenticate(Oauth2CliExchange::openInBrowser);
  }

  /** Runs the login with browser, which opens the authorization url and returns whether it did. */
  String authenticate(Predicate<String> browser) throws IOException {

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

    String authCode;
    try {
      // Inside the try, so the listener stops even if opening the browser throws.
      if (!browser.test(authUrl)) {
        System.out.println("Could not open a browser. Open the URL above to continue.");
      }
      authCode = authCallbackHandler.value().get();
      System.out.println("Received authentication response.");
    } catch (InterruptedException e) {
      // Bail if we get interrupted.
      Thread.currentThread().interrupt();
      return null;
    } catch (ExecutionException e) {
      throw new IOException(e.getCause().getMessage(), e.getCause());
    } finally {
      server.stop(0);
    }

    return requestTokens(tokenUrl, clientId, clientSecret, authCode, redirectUrl);
  }

  /**
   * Trades the authorization code for the identity provider's tokens at {@code tokenUrl}, and keeps
   * the access token for {@link #accessToken()}.
   *
   * @return the identity token, or null if the identity provider refused the code
   */
  public String requestTokens(
      String tokenUrl, String clientId, String clientSecret, String authCode, String redirectUrl)
      throws IOException {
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
      IdpTokens tokens = idpTokens(tokenResponse);
      urlConnection.disconnect();
      accessToken = tokens.accessToken();
      return tokens.idToken();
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

  /** Opens a uri in a browser, and returns false if it can't. */
  interface UriBrowser {
    boolean browse(URI uri) throws IOException;
  }

  /** Opens the uri with the desktop API, and returns false if that is not supported. */
  private static boolean browseWithDesktop(URI uri) throws IOException {
    if (Desktop.isDesktopSupported() && Desktop.getDesktop().isSupported(Desktop.Action.BROWSE)) {
      Desktop.getDesktop().browse(uri);
      return true;
    }
    return false;
  }

  /** Opens the url in the default browser, and returns whether that worked. */
  private static boolean openInBrowser(String url) {
    return openInBrowser(
        url,
        Oauth2CliExchange::browseWithDesktop,
        Oauth2CliExchange::launch,
        System.getProperty("os.name"));
  }

  /**
   * Opens the url with desktop, and falls back to the launcher of the operating system osName when
   * desktop can't open it. That includes a desktop that throws, for example an AWTError when
   * DISPLAY is set but unreachable, and a url that is not a valid URI.
   */
  static boolean openInBrowser(
      String url, UriBrowser desktop, Predicate<List<String>> launcher, String osName) {
    try {
      if (desktop.browse(URI.create(url))) {
        return true;
      }
    } catch (IOException | RuntimeException | AWTError e) {
      // Fall back to the launcher of the operating system.
    }
    return launcher.test(browserCommand(osName, url));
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
      new ProcessBuilder(command)
          .redirectOutput(ProcessBuilder.Redirect.DISCARD)
          .redirectError(ProcessBuilder.Redirect.DISCARD)
          .start();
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

    private final String expectedState;

    AuthCallbackHandler(String expectedState) {
      this.expectedState = expectedState;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {

      // Get request query parameters, decoding each once. A parameter without "=" has an empty
      // value.
      String query = exchange.getRequestURI().getRawQuery();
      Map<String, List<String>> parameters =
          Pattern.compile("&")
              .splitAsStream(query == null ? "" : query)
              .filter(s -> !s.isEmpty())
              .map(s -> Arrays.copyOf(s.split("=", 2), 2))
              .collect(
                  groupingBy(
                      s -> decode(s[0], StandardCharsets.UTF_8),
                      mapping(
                          s -> decode(s[1] == null ? "" : s[1], StandardCharsets.UTF_8),
                          toList())));

      // Ignore a callback that doesn't carry the state this login sent: it was not started by it.
      List<String> states = parameters.get(OAuthAuthorizationInfo.JSON_PROPERTY_STATE);
      if (states == null || !states.equals(List.of(expectedState))) {
        respond(exchange, HTTP_BAD_REQUEST, "The state parameter does not match this login.");
        return;
      }

      // The identity provider sends an error instead of a code when the login fails (RFC 6749,
      // section 4.1.2.1), for example when the user denies access. The future is completed even if
      // the response can't be written, so the login never waits for a callback that already came.
      // An empty error is treated like a missing one, as an empty code is below.
      List<String> errors = parameters.get("error");
      if (errors != null && !errors.get(0).isEmpty()) {
        List<String> descriptions = parameters.get("error_description");
        String detail = descriptions == null ? "" : " (" + descriptions.get(0) + ")";
        try {
          respond(exchange, HTTP_BAD_REQUEST, "Login failed. See the terminal for details.");
        } finally {
          futureValue.completeExceptionally(
              new IOException("Login failed: " + errors.get(0) + detail));
        }
        return;
      }

      // Get the authorization flow code
      List<String> codes = parameters.get(OAuthAuthorizationInfo.JSON_PROPERTY_CODE);
      if (codes == null || codes.get(0).isEmpty()) {
        // Not a response from the identity provider: keep waiting for it.
        respond(exchange, HTTP_BAD_REQUEST, "No authorization code in the request.");
        return;
      }

      try {
        respond(exchange, HTTP_OK, "User validated with identity provider.");
      } finally {
        futureValue.complete(codes.get(0));
      }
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
