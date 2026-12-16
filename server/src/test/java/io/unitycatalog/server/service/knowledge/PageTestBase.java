package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.base.BaseServerTest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.BeforeEach;

abstract class PageTestBase extends BaseServerTest {
  protected static final ObjectMapper JSON = new ObjectMapper();
  private final HttpClient client = HttpClient.newHttpClient();

  @BeforeEach
  public void createDomain() throws Exception {
    ok(request("POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}"));
  }

  protected HttpResponse<String> request(String method, String path, String body) throws Exception {
    HttpRequest request =
        HttpRequest.newBuilder(
                URI.create(serverConfig.getServerUrl() + "/api/2.1/unity-catalog" + path))
            .header("Content-Type", "application/json")
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.ofString());
  }

  protected JsonNode ok(HttpResponse<String> response) throws Exception {
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return JSON.readTree(response.body());
  }

  protected JsonNode createPage(String name, String state) throws Exception {
    var body = JSON.createObjectNode().put("domain", "domains/finance").put("display_name", name);
    if (state != null) body.put("state", state);
    return ok(request("POST", "/knowledge/pages", body.toString()));
  }

  protected String id(JsonNode page) {
    return page.path("name").asText().substring("pages/".length());
  }

  protected void error(HttpResponse<String> response, int status, String code) throws Exception {
    assertThat(response.statusCode()).as(response.body()).isEqualTo(status);
    assertThat(JSON.readTree(response.body()).path("error_code").asText()).isEqualTo(code);
  }

  protected String pagePath(JsonNode page) {
    return "/knowledge/pages/" + id(page);
  }

  protected String scopeId() throws Exception {
    return ok(request("GET", "/metastore_summary", null)).path("metastore_id").asText();
  }

  protected String linksPath(JsonNode page, String category) {
    return pagePath(page) + "/asset-link-categories/" + category + "/asset-links";
  }

  protected String linkBody(String type, String target) throws Exception {
    return JSON.createObjectNode()
        .put("asset_type", type)
        .put("asset_scope_id", scopeId())
        .put("asset_id", target)
        .toString();
  }

  protected long pageRows(String entity, String idField, JsonNode page) {
    try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
      return session
          .createSelectionQuery(
              "select count(*) from " + entity + " where " + idField + " = :id", Long.class)
          .setParameter("id", java.util.UUID.fromString(id(page)))
          .getSingleResult();
    }
  }

  protected String createOrdersTable() throws Exception {
    var api = io.unitycatalog.server.utils.TestUtils.createApiClient(serverConfig);
    new io.unitycatalog.server.sdk.catalog.SdkCatalogOperations(api)
        .createCatalog(new io.unitycatalog.client.model.CreateCatalog().name("kp"));
    new io.unitycatalog.server.sdk.schema.SdkSchemaOperations(api)
        .createSchema(new io.unitycatalog.client.model.CreateSchema().catalogName("kp").name("s"));
    return createTable("orders");
  }

  protected String createTable(String name) throws Exception {
    var api = io.unitycatalog.server.utils.TestUtils.createApiClient(serverConfig);
    var column =
        new io.unitycatalog.client.model.ColumnInfo()
            .name("amount")
            .typeText("DOUBLE")
            .typeJson("{\"name\":\"amount\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}")
            .typeName(io.unitycatalog.client.model.ColumnTypeName.DOUBLE)
            .position(0)
            .nullable(true);
    return new io.unitycatalog.server.sdk.tables.SdkTableOperations(api)
        .createTable(
            new io.unitycatalog.client.model.CreateTable()
                .name(name)
                .catalogName("kp")
                .schemaName("s")
                .columns(java.util.List.of(column))
                .tableType(io.unitycatalog.client.model.TableType.EXTERNAL)
                .dataSourceFormat(io.unitycatalog.client.model.DataSourceFormat.DELTA)
                .storageLocation(
                    java.nio.file.Files.createTempDirectory(testDirectoryRoot, name).toString()))
        .getTableId();
  }

  protected void createFunction() throws Exception {
    var api = io.unitycatalog.server.utils.TestUtils.createApiClient(serverConfig);
    var function =
        new io.unitycatalog.client.model.CreateFunction()
            .name("net_amount")
            .catalogName("kp")
            .schemaName("s")
            .parameterStyle(io.unitycatalog.client.model.CreateFunction.ParameterStyleEnum.S)
            .isDeterministic(true)
            .dataType(io.unitycatalog.client.model.ColumnTypeName.DOUBLE)
            .fullDataType("DOUBLE")
            .isNullCall(false)
            .routineBody(io.unitycatalog.client.model.CreateFunction.RoutineBodyEnum.SQL)
            .routineDefinition("1.0")
            .securityType(io.unitycatalog.client.model.CreateFunction.SecurityTypeEnum.DEFINER)
            .specificName("net_amount")
            .sqlDataAccess(
                io.unitycatalog.client.model.CreateFunction.SqlDataAccessEnum.CONTAINS_SQL)
            .inputParams(
                new io.unitycatalog.client.model.FunctionParameterInfos()
                    .parameters(java.util.List.of()));
    new io.unitycatalog.server.sdk.function.SdkFunctionOperations(api)
        .createFunction(
            new io.unitycatalog.client.model.CreateFunctionRequest().functionInfo(function));
  }

  protected void deleteOrdersTable() throws Exception {
    var api = io.unitycatalog.server.utils.TestUtils.createApiClient(serverConfig);
    new io.unitycatalog.server.sdk.tables.SdkTableOperations(api).deleteTable("kp.s.orders");
  }
}
