package io.unitycatalog.server.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.common.AggregatedHttpRequest;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.auth.AllowingAuthorizer;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

public class OntologyMcpCandidateCapTest extends BaseServerTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final HttpClient http = HttpClient.newHttpClient();

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.KNOWLEDGE_SEARCH_CANDIDATE_CAP.getKey(), "1");
  }

  private JsonNode post(String path, String body) throws Exception {
    var request =
        HttpRequest.newBuilder(
                URI.create(serverConfig.getServerUrl() + "/api/2.1/unity-catalog" + path))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
    var response = http.send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return JSON.readTree(response.body());
  }

  @Test
  public void eachRecordKindContributesItsOwnCappedCandidates() throws Exception {
    var api = TestUtils.createApiClient(serverConfig);
    new SdkCatalogOperations(api).createCatalog(new CreateCatalog().name("cap"));
    new SdkSchemaOperations(api).createSchema(new CreateSchema().catalogName("cap").name("s"));
    var column =
        new ColumnInfo()
            .name("amount")
            .typeText("DOUBLE")
            .typeName(ColumnTypeName.DOUBLE)
            .typeJson("{\"name\":\"amount\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}")
            .position(0)
            .nullable(true);
    new SdkTableOperations(api)
        .createTable(
            new CreateTable()
                .name("orders")
                .catalogName("cap")
                .schemaName("s")
                .columns(List.of(column))
                .tableType(TableType.EXTERNAL)
                .dataSourceFormat(DataSourceFormat.DELTA)
                .storageLocation(
                    Files.createTempDirectory(testDirectoryRoot, "orders").toString()));
    new SdkTableOperations(api)
        .createTable(
            new CreateTable()
                .name("refunds")
                .catalogName("cap")
                .schemaName("s")
                .columns(List.of(column))
                .tableType(TableType.EXTERNAL)
                .dataSourceFormat(DataSourceFormat.DELTA)
                .storageLocation(
                    Files.createTempDirectory(testDirectoryRoot, "refunds").toString()));
    post("/domains?domain_id=cap", "{\"tag_key\":\"cap\"}");
    var tagRequest =
        HttpRequest.newBuilder(
                URI.create(
                    serverConfig.getServerUrl() + "/api/2.1/unity-catalog/catalogs/cap/tags/cap"))
            .header("Content-Type", "application/json")
            .PUT(HttpRequest.BodyPublishers.ofString("{}"))
            .build();
    assertThat(http.send(tagRequest, HttpResponse.BodyHandlers.ofString()).statusCode())
        .isEqualTo(200);
    post(
        "/knowledge/pages",
        "{\"domain\":\"domains/cap\",\"display_name\":\"Signal\"," + "\"state\":\"PUBLISHED\"}");
    String source =
        post("/knowledge/sources", "{\"display_name\":\"Manual\"}")
            .path("name")
            .asText()
            .substring("sources/".length());
    String base = "/knowledge/sources/" + source;
    String run = post(base + "/runs", "{}").path("run_id").asText();
    var merge = JSON.createObjectNode().put("run_id", run);
    var snippet =
        merge
            .putArray("items")
            .addObject()
            .put("external_id", "one")
            .putObject("snippet")
            .put("display_name", "Other")
            .put("body", "signal");
    snippet
        .putArray("asset_links")
        .addObject()
        .put("category", "RELATED_ASSETS")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", "cap.s.orders");
    snippet
        .withArray("asset_links")
        .addObject()
        .put("category", "RELATED_ASSETS")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", "cap.s.refunds");
    assertThat(post(base + "/merge", merge.toString()).path("results").toString())
        .doesNotContain("FAILED");
    post(base + "/runs/" + run + "/finish", "{}");
    JsonNode result =
        post(
                "/mcp/ontology",
                "{\"jsonrpc\":\"2.0\",\"id\":1,"
                    + "\"method\":\"tools/call\",\"params\":{\"name\":\"ontology_search\","
                    + "\"arguments\":{\"search_query\":\"signal\"}}}")
            .path("result")
            .path("structuredContent");
    assertThat(result.path("partial").asBoolean()).isTrue();
    assertThat(result.path("results").size()).isEqualTo(2);
    assertThat(result.has("hint")).isFalse();
    assertThat(result.path("results").get(0).path("kind").asText()).isEqualTo("page");
    assertThat(result.path("results").get(1).path("kind").asText()).isEqualTo("snippet");
    assertThat(result.path("results").get(1).path("domains").toString()).contains("domains/cap");
    var props = new ServerProperties(serverProperties);
    var real = new Repositories(hibernateConfigurator.getSessionFactory(), props);
    var repositories = Mockito.spy(real);
    var pageRepository = Mockito.spy(real.getPageRepository());
    var snippetRepository = Mockito.spy(real.getSnippetRepository());
    var domainRepository = Mockito.spy(real.getDomainRepository());
    Mockito.doReturn(pageRepository).when(repositories).getPageRepository();
    Mockito.doReturn(snippetRepository).when(repositories).getSnippetRepository();
    Mockito.doReturn(domainRepository).when(repositories).getDomainRepository();
    var authorizer = new AllowingAuthorizer();
    var filter = new KnowledgeReadFilter(authorizer, repositories, props);
    try {
      var access = new ServerKnowledgeAccess(authorizer, repositories, filter, props);
      var context =
          ServiceRequestContext.of(AggregatedHttpRequest.of(HttpMethod.POST, "/").toHttpRequest());
      try (var ignored = context.push()) {
        access.recordCallerRole();
        assertThat(access.search("signal", 5).results()).hasSize(2);
        assertThat(access.asset("table", "cap.s.orders", 0, 50).domains())
            .containsExactly("domains/cap");
      }
      Mockito.verify(pageRepository)
          .renderAll(
              ArgumentMatchers.any(), ArgumentMatchers.anyList(), ArgumentMatchers.same(filter));
      Mockito.verify(pageRepository, Mockito.never())
          .get(ArgumentMatchers.any(), ArgumentMatchers.any());
      Mockito.verify(snippetRepository).getAll(ArgumentMatchers.anyList());
      Mockito.verify(domainRepository)
          .domainsOf(ArgumentMatchers.any(), ArgumentMatchers.anyCollection());
      Mockito.verify(domainRepository, Mockito.never())
          .list(ArgumentMatchers.any(), ArgumentMatchers.any());
    } finally {
      real.getOwnedCloudCredentialVendor().ifPresent(vendor -> vendor.close());
    }
  }
}
