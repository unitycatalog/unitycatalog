package io.unitycatalog.cli.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

import com.sun.net.httpserver.HttpServer;
import java.awt.AWTError;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class Oauth2CliExchangeTest {

  private static final String URL = "https://idp.example.com/authorize?a=1&b=2";
  private static final String STATE = "0123456789abcdef";
  // What the desktop API throws on Linux when DISPLAY is set but the display can't be reached.
  private static final AWTError UNREACHABLE_DISPLAY =
      new AWTError("Can't connect to X11 window server");

  private final HttpClient httpClient = HttpClient.newHttpClient();
  private Oauth2CliExchange.AuthCallbackHandler handler;
  private HttpServer server;

  @BeforeEach
  public void startCallbackServer() throws IOException {
    handler = new Oauth2CliExchange.AuthCallbackHandler(STATE);
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/", handler);
    server.start();
  }

  @AfterEach
  public void stopCallbackServer() {
    server.stop(0);
  }

  private HttpResponse<String> callback(String query) throws Exception {
    URI uri = URI.create("http://localhost:" + server.getAddress().getPort() + "/" + query);
    return httpClient.send(
        HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString());
  }

  @Test
  public void acceptsTheCodeWithTheExpectedState() throws Exception {
    HttpResponse<String> response = callback("?code=the-code&state=" + STATE);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(handler.value().get(5, TimeUnit.SECONDS)).isEqualTo("the-code");
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "?error=access_denied&state=" + STATE + " | Login failed: access_denied",
        "?error=access_denied&error_description=User+denied+access&state="
            + STATE
            + " | "
            + "Login failed: access_denied (User denied access)",
        // Each component is decoded once, so an encoded percent sign stays a percent sign.
        "?error=access_denied&error_description=100%25+denied&state="
            + STATE
            + " | "
            + "Login failed: access_denied (100% denied)"
      })
  public void failsTheLoginOnAnErrorResponse(String query, String message) throws Exception {
    assertThat(callback(query).statusCode()).isEqualTo(400);
    assertThatThrownBy(() -> handler.value().get(5, TimeUnit.SECONDS))
        .isInstanceOf(ExecutionException.class)
        .cause()
        .isInstanceOf(IOException.class)
        .hasMessage(message);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "?state=" + STATE,
        "?other=1&state=" + STATE,
        "?code&state=" + STATE,
        "?error=&state=" + STATE,
        "?error&state=" + STATE
      })
  public void keepsWaitingOnARequestWithoutACode(String query) throws Exception {
    assertThat(callback(query).statusCode()).isEqualTo(400);
    assertThat(handler.value().isDone()).isFalse();

    assertThat(callback("?code=the-code&state=" + STATE).statusCode()).isEqualTo(200);
    assertThat(handler.value().get(5, TimeUnit.SECONDS)).isEqualTo("the-code");
  }

  @ParameterizedTest
  @CsvSource({"Mac OS X, open", "Windows 11, rundll32", "Linux, xdg-open", "FreeBSD, xdg-open"})
  public void picksTheBrowserLauncherOfTheOperatingSystem(String osName, String launcher) {
    List<String> command = Oauth2CliExchange.browserCommand(osName, URL);
    assertThat(command.get(0)).isEqualTo(launcher);
    assertThat(command.get(command.size() - 1)).isEqualTo(URL);
  }

  @Test
  public void opensTheUrlWithTheDesktopWithoutTheLauncher() {
    List<URI> browsed = new ArrayList<>();
    boolean opened =
        Oauth2CliExchange.openInBrowser(
            URL,
            uri -> browsed.add(uri),
            command -> fail("The launcher should not run: " + command),
            "Linux");
    assertThat(opened).isTrue();
    assertThat(browsed).containsExactly(URI.create(URL));
  }

  private static Stream<Arguments> desktopsThatCannotOpenTheUrl() {
    Oauth2CliExchange.UriBrowser unsupported = uri -> false;
    Oauth2CliExchange.UriBrowser browseFails =
        uri -> {
          throw new IOException("No browser");
        };
    Oauth2CliExchange.UriBrowser unreachableDisplay =
        uri -> {
          throw UNREACHABLE_DISPLAY;
        };
    Oauth2CliExchange.UriBrowser unchecked =
        uri -> {
          throw new UnsupportedOperationException("BROWSE is not supported");
        };
    return Stream.of(
        Arguments.of("unsupported", unsupported, URL),
        Arguments.of("IOException", browseFails, URL),
        Arguments.of("AWTError", unreachableDisplay, URL),
        Arguments.of("RuntimeException", unchecked, URL),
        // URI.create throws IllegalArgumentException before the desktop is asked.
        Arguments.of(
            "invalid URI",
            (Oauth2CliExchange.UriBrowser) uri -> fail("The desktop should not be asked"),
            "https://idp.example.com/authorize?scope=openid profile"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("desktopsThatCannotOpenTheUrl")
  public void fallsBackToTheLauncherWhenTheDesktopCannotOpenTheUrl(
      String name, Oauth2CliExchange.UriBrowser desktop, String url) {
    List<List<String>> launched = new ArrayList<>();
    boolean opened = Oauth2CliExchange.openInBrowser(url, desktop, launched::add, "Linux");
    assertThat(opened).isTrue();
    assertThat(launched).containsExactly(List.of("xdg-open", url));
  }

  @Test
  public void reportsWhenNeitherTheDesktopNorTheLauncherCanOpenTheUrl() {
    assertThat(
            Oauth2CliExchange.openInBrowser(
                URL,
                uri -> {
                  throw UNREACHABLE_DISPLAY;
                },
                command -> false,
                "Linux"))
        .isFalse();
  }

  @Test
  public void reportsALauncherThatCannotStart() {
    assertThat(Oauth2CliExchange.launch(List.of("uc-test-no-such-browser-launcher", URL)))
        .isFalse();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        "?code=attacker-code",
        "?code=attacker-code&state=",
        "?code=attacker-code&state=fedcba9876543210",
        "?code=attacker-code&state=" + STATE + "&state=fedcba9876543210",
        "?error=access_denied",
        "?error=access_denied&state=fedcba9876543210",
        "?code&state"
      })
  public void rejectsACallbackWithoutTheExpectedStateAndKeepsWaiting(String query)
      throws Exception {
    HttpResponse<String> response = callback(query);

    assertThat(response.statusCode()).isEqualTo(400);
    assertThat(handler.value().isDone()).isFalse();

    // The real callback can still complete the login afterwards.
    assertThat(callback("?code=the-code&state=" + STATE).statusCode()).isEqualTo(200);
    assertThat(handler.value().get(5, TimeUnit.SECONDS)).isEqualTo("the-code");
  }

  @Test
  public void answersBadPercentEncodingWith400AndKeepsWaiting() throws Exception {
    // The server rejects it before the handler runs. HttpClient won't send it, so write it by hand.
    try (Socket socket =
            new Socket(InetAddress.getLoopbackAddress(), server.getAddress().getPort());
        OutputStream out = socket.getOutputStream();
        BufferedReader in =
            new BufferedReader(
                new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII))) {
      out.write(
          ("GET /?code=attacker-code&state=%zz HTTP/1.1\r\n"
                  + "Host: localhost\r\n"
                  + "Connection: close\r\n\r\n")
              .getBytes(StandardCharsets.US_ASCII));
      out.flush();
      assertThat(in.readLine()).startsWith("HTTP/1.1 400");
    }
    assertThat(handler.value().isDone()).isFalse();

    assertThat(callback("?code=the-code&state=" + STATE).statusCode()).isEqualTo(200);
    assertThat(handler.value().get(5, TimeUnit.SECONDS)).isEqualTo("the-code");
  }

  @Test
  public void stopsTheListenerWhenTheLoginFails() {
    int[] port = new int[1];
    assertThatThrownBy(
            () ->
                newExchange()
                    .authenticate(
                        authUrl -> {
                          Map<String, String> parameters = queryParameters(authUrl);
                          port[0] = URI.create(parameters.get("redirect_uri")).getPort();
                          send(port[0], "?error=access_denied&state=" + parameters.get("state"));
                          return true;
                        }))
        .isInstanceOf(IOException.class)
        .hasMessage("Login failed: access_denied");
    assertThat(isListening(port[0])).isFalse();
  }

  @Test
  public void stopsTheListenerWhenOpeningTheBrowserThrows() {
    int[] port = new int[1];
    assertThatThrownBy(
            () ->
                newExchange()
                    .authenticate(
                        authUrl -> {
                          port[0] =
                              URI.create(queryParameters(authUrl).get("redirect_uri")).getPort();
                          throw new IllegalArgumentException("no browser");
                        }))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("no browser");
    assertThat(isListening(port[0])).isFalse();
  }

  private static Oauth2CliExchange newExchange() {
    Properties properties = new Properties();
    properties.setProperty("server.authorization-url", "https://idp.example.com/authorize");
    return new Oauth2CliExchange(properties);
  }

  private static Map<String, String> queryParameters(String url) {
    return Arrays.stream(URI.create(url).getRawQuery().split("&"))
        .map(parameter -> parameter.split("=", 2))
        .collect(
            Collectors.toMap(
                parameter -> URLDecoder.decode(parameter[0], StandardCharsets.UTF_8),
                parameter -> URLDecoder.decode(parameter[1], StandardCharsets.UTF_8)));
  }

  private void send(int port, String query) {
    try {
      httpClient.send(
          HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/" + query)).build(),
          HttpResponse.BodyHandlers.discarding());
    } catch (IOException | InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  private static boolean isListening(int port) {
    try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
      return true;
    } catch (IOException e) {
      return false;
    }
  }
}
