package io.unitycatalog.server.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.base.BaseServerTest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

public class OntologyMcpProtocolTest extends BaseServerTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  public void initializeNegotiatesVersion() throws Exception {
    var request =
        HttpRequest.newBuilder(
                URI.create(serverConfig.getServerUrl() + "/api/2.1/unity-catalog/mcp/ontology"))
            .header("Content-Type", "application/json")
            .POST(
                HttpRequest.BodyPublishers.ofString(
                    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\","
                        + "\"params\":{\"protocolVersion\":\"2025-03-26\"}}"))
            .build();
    var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(JSON.readTree(response.body()).path("result").path("protocolVersion").asText())
        .isEqualTo("2025-03-26");
    var result = JSON.readTree(response.body()).path("result");
    assertThat(result.path("serverInfo").path("version").asText()).isNotEmpty();
    assertThat(result.path("capabilities").path("tools").isObject()).isTrue();
    assertThat(result.path("capabilities").path("tools").isEmpty()).isTrue();
  }

  private HttpResponse<String> send(String method, String body, String origin) throws Exception {
    var builder =
        HttpRequest.newBuilder(
                URI.create(serverConfig.getServerUrl() + "/api/2.1/unity-catalog/mcp/ontology"))
            .header("Content-Type", "application/json");
    if (origin != null) builder.header("Origin", origin);
    var request =
        builder
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body))
            .build();
    return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
  }

  private HttpResponse<String> rpc(String body) throws Exception {
    return send("POST", body, null);
  }

  @Test
  public void transportAndProtocolErrors() throws Exception {
    var parse = rpc("{");
    assertThat(parse.statusCode()).isEqualTo(400);
    assertThat(JSON.readTree(parse.body()).path("error").path("code").asInt()).isEqualTo(-32700);
    for (String invalid : new String[] {"[]", "{}", "{\"jsonrpc\":\"2.0\"}"}) {
      var response = rpc(invalid);
      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(JSON.readTree(response.body()).path("error").path("code").asInt())
          .isEqualTo(-32600);
    }
    var unknown = rpc("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"missing\"}");
    assertThat(unknown.statusCode()).isEqualTo(200);
    assertThat(JSON.readTree(unknown.body()).path("error").path("code").asInt()).isEqualTo(-32601);
    var notify = rpc("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");
    assertThat(notify.statusCode()).isEqualTo(202);
    assertThat(notify.body()).isEmpty();
    var ping = rpc("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}");
    assertThat(JSON.readTree(ping.body()).path("result").isObject()).isTrue();
    for (String method : new String[] {"GET", "DELETE"}) {
      var response = send(method, null, null);
      assertThat(response.statusCode()).isEqualTo(405);
      assertThat(response.headers().firstValue("Allow")).contains("POST");
    }
    assertThat(send("POST", "{}", "http://example.invalid").statusCode()).isEqualTo(403);
    assertThat(
            send(
                    "POST",
                    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}",
                    serverConfig.getServerUrl())
                .statusCode())
        .isEqualTo(200);
  }

  @Test
  public void schemasAndInvalidToolArguments() throws Exception {
    var list = rpc("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}");
    var tools = JSON.readTree(list.body()).path("result").path("tools");
    assertThat(tools.size()).isEqualTo(5);
    for (var tool : tools) {
      assertThat(tool.path("inputSchema").path("type").asText()).isEqualTo("object");
      assertThat(tool.path("description").asText().toLowerCase())
          .doesNotContain("vendor", "product");
    }
    String prefix = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":";
    String[] bad = {
      "{\"name\":\"missing\",\"arguments\":{}}",
      "{\"name\":\"ontology_search\",\"arguments\":{}}",
      "{\"name\":\"ontology_search\",\"arguments\":{\"search_query\":\""
          + "x".repeat(1001)
          + "\"}}",
      "{\"name\":\"ontology_search\",\"arguments\":{\"search_query\":\"x\",\"max_results\":0}}",
      "{\"name\":\"ontology_search\",\"arguments\":{\"search_query\":\"x\",\"max_results\":11}}"
    };
    for (String params : bad) {
      var response = rpc(prefix + params + "}");
      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(JSON.readTree(response.body()).path("error").path("code").asInt())
          .isEqualTo(-32602);
    }
  }
}
