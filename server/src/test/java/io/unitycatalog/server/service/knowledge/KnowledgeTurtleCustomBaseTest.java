package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.utils.ServerProperties.Property;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** Checks configured resource IRIs on a live export. */
public class KnowledgeTurtleCustomBaseTest extends SnippetTestBase {
  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(
        Property.KNOWLEDGE_IRI_BASE.getKey(), "https://catalog.example.org/uc/");
  }

  @Test
  @SneakyThrows
  public void configured_base_is_used_for_records_and_assets() {
    String page = createExportPage("Custom base");
    HttpRequest request =
        HttpRequest.newBuilder(
                URI.create(
                    serverConfig.getServerUrl()
                        + "/api/2.1/unity-catalog/knowledge/export?format=TURTLE"))
            .GET()
            .build();
    HttpResponse<String> response =
        HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(response.body())
        .contains(
            "<https://catalog.example.org/uc/" + page + ">",
            "<https://catalog.example.org/uc/tables/" + ordersId + ">");
  }
}
