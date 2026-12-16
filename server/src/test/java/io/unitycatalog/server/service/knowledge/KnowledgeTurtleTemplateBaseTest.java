package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** Tests the configured metastore placeholder in live exports. */
public class KnowledgeTurtleTemplateBaseTest extends SnippetTestBase {
  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(
        Property.KNOWLEDGE_IRI_BASE.getKey(), "urn:unitycatalog:{metastore_id}:");
  }

  @Test
  @SneakyThrows
  public void configured_template_expands_metastore_id() {
    String page = createExportPage("Template");
    var http = HttpClient.newHttpClient();
    String api = serverConfig.getServerUrl() + "/api/2.1/unity-catalog";
    var summary =
        http.send(
            HttpRequest.newBuilder(URI.create(api + "/metastore_summary")).GET().build(),
            HttpResponse.BodyHandlers.ofString());
    String id = new ObjectMapper().readTree(summary.body()).path("metastore_id").asText();
    var response =
        http.send(
            HttpRequest.newBuilder(URI.create(api + "/knowledge/export?format=TURTLE"))
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(response.body()).contains("<urn:unitycatalog:" + id + ":" + page + ">");
  }
}
