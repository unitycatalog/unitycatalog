package io.unitycatalog.cli.utils;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class Oauth2CliExchangeTest {

  private static final String STATE = "0123456789abcdef";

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
    URI uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/" + query);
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
  @ValueSource(
      strings = {
        "",
        "?code=attacker-code",
        "?code=attacker-code&state=",
        "?code=attacker-code&state=fedcba9876543210",
        "?code=attacker-code&state=" + STATE + "&state=fedcba9876543210"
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
}
