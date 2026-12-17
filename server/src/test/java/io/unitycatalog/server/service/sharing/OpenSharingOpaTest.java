package io.unitycatalog.server.service.sharing;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import com.linecorp.armeria.common.RequestHeadersBuilder;
import com.sun.net.httpserver.HttpServer;
import io.unitycatalog.server.base.auth.BaseAuthCRUDTest;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Embedded OpenSharing on a UC server whose privileges an OPA policy decides. The policy also says
 * who owns a share or recipient as UC checks it, and OpenSharing still goes by the owner it
 * recorded.
 */
public class OpenSharingOpaTest extends BaseAuthCRUDTest {

  private static final String PROVIDER = "/api/2.1/unity-catalog/opensharing/provider";
  private static final String COMMENT = "{\"comment\": \"x\"}";
  private static final ObjectMapper JSON = new ObjectMapper();

  private HttpServer opa;
  private WebClient client;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    // A policy that allows every request: it makes every user an owner of every share.
    try {
      opa = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    opa.createContext(
        "/",
        exchange -> {
          byte[] allow = "{\"result\": {\"allow\": true}}".getBytes(UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, allow.length);
          exchange.getResponseBody().write(allow);
          exchange.close();
        });
    opa.start();
    serverProperties.setProperty(Property.AUTHORIZATION_PROVIDER.getKey(), "opa");
    serverProperties.setProperty(
        Property.OPA_DECISION_URL.getKey(),
        "http://127.0.0.1:" + opa.getAddress().getPort() + "/v1/data/unitycatalog/authz");
    serverProperties.setProperty(Property.OPENSHARING_ENABLED.getKey(), "true");
    serverProperties.setProperty(
        Property.OPENSHARING_PUBLIC_URL.getKey(), "https://sharing.example.com");
  }

  @AfterEach
  public void stopOpa() {
    opa.stop(0);
  }

  @Test
  public void ownerByPolicyAloneCanReadButNotChange() {
    client = WebClient.of(serverConfig.getServerUrl());
    createEnabledUser("alice@example.com");
    createEnabledUser("bob@example.com");
    String alice = securityContext.createAccessToken("alice@example.com", Duration.ofHours(1));
    String bob = securityContext.createAccessToken("bob@example.com", Duration.ofHours(1));
    // Alice creates a share and a recipient, which OpenSharing records her as the owner of.
    expect(201, alice, HttpMethod.POST, PROVIDER + "/shares", "{\"name\": \"alice_share\"}");
    expect(
        201,
        alice,
        HttpMethod.POST,
        PROVIDER + "/recipients",
        "{\"name\": \"acme\", \"authenticationType\": \"TOKEN\", \"tokenExpirationDays\": 1}");
    String share = PROVIDER + "/shares/alice_share";
    String recipient = PROVIDER + "/recipients/acme";

    // The policy makes bob an owner of both, so UC lets his requests through. He can read them.
    expect(200, bob, HttpMethod.GET, share, null);
    expect(200, bob, HttpMethod.GET, recipient, null);
    // OpenSharing compares him with the owner it recorded, and refuses every change.
    expectRefusedByOpenSharing(bob, HttpMethod.PATCH, share, COMMENT, "share 'alice_share'");
    expectRefusedByOpenSharing(
        bob,
        HttpMethod.PATCH,
        share + "/permissions",
        "{\"changes\": [{\"recipientName\": \"acme\", \"add\": [\"SELECT\"]}]}",
        "share 'alice_share'");
    expectRefusedByOpenSharing(bob, HttpMethod.DELETE, share, null, "share 'alice_share'");
    expectRefusedByOpenSharing(bob, HttpMethod.PATCH, recipient, COMMENT, "recipient 'acme'");
    expectRefusedByOpenSharing(bob, HttpMethod.DELETE, recipient, null, "recipient 'acme'");

    // Alice, the owner OpenSharing recorded, can change both.
    expect(200, alice, HttpMethod.PATCH, share, COMMENT);
    expect(200, alice, HttpMethod.PATCH, recipient, COMMENT);
  }

  /** Expects OpenSharing's own refusal, which names the object, not UC's "Access denied.". */
  private void expectRefusedByOpenSharing(
      String token, HttpMethod method, String path, String body, String object) {
    JsonNode refused = expect(403, token, method, path, body);
    assertThat(refused.path("errorCode").asText()).isEqualTo("PERMISSION_DENIED");
    assertThat(refused.path("message").asText())
        .as("%s %s", method, path)
        .isEqualTo("user 'bob@example.com' does not own " + object);
  }

  private JsonNode expect(int status, String token, HttpMethod method, String path, String body) {
    RequestHeadersBuilder headers =
        RequestHeaders.builder(method, path).add(HttpHeaderNames.AUTHORIZATION, "Bearer " + token);
    AggregatedHttpResponse response =
        (body == null
                ? client.execute(headers.build())
                : client.execute(
                    headers.contentType(MediaType.JSON).build(), HttpData.ofUtf8(body)))
            .aggregate()
            .join();
    assertThat(response.status().code())
        .as("%s %s: %s", method, path, response.contentUtf8())
        .isEqualTo(status);
    try {
      return response.content().isEmpty()
          ? JSON.createObjectNode()
          : JSON.readTree(response.contentUtf8());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
