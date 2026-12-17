package io.unitycatalog.cli.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public class Oauth2CliExchangeTest {

  private static final String URL = "https://idp.example.com/authorize?a=1&b=2";

  private final HttpClient httpClient = HttpClient.newHttpClient();
  private Oauth2CliExchange.AuthCallbackHandler handler;
  private HttpServer server;

  @BeforeEach
  public void startCallbackServer() throws IOException {
    handler = new Oauth2CliExchange.AuthCallbackHandler();
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/", handler);
    server.start();
  }

  @AfterEach
  public void stopCallbackServer() {
    server.stop(0);
  }

  private HttpResponse<String> callback(String query) throws Exception {
    URI uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/" + query);
    return httpClient.send(
        HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString());
  }

  @Test
  public void completesWithTheCode() throws Exception {
    assertThat(callback("?code=the-code&state=s").statusCode()).isEqualTo(200);
    assertThat(handler.value().get(5, TimeUnit.SECONDS)).isEqualTo("the-code");
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "?error=access_denied&state=s | Login failed: access_denied",
        "?error=access_denied&error_description=User+denied+access | "
            + "Login failed: access_denied (User denied access)"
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
  @ValueSource(strings = {"", "?state=s", "favicon.ico"})
  public void keepsWaitingOnARequestWithoutACode(String query) throws Exception {
    assertThat(callback(query).statusCode()).isEqualTo(400);
    assertThat(handler.value().isDone()).isFalse();

    assertThat(callback("?code=the-code").statusCode()).isEqualTo(200);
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
  public void reportsALauncherThatCannotStart() {
    assertThat(Oauth2CliExchange.launch(List.of("uc-test-no-such-browser-launcher", URL)))
        .isFalse();
  }
}
