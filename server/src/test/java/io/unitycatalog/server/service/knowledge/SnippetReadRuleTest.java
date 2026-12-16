package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.auth0.jwt.JWT;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.api.KnowledgeSourcesApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateFunction;
import io.unitycatalog.client.model.CreateFunctionRequest;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.FunctionParameterInfos;
import io.unitycatalog.client.model.KnowledgeSource;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.server.auth.AllowingAuthorizer;
import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.knowledge.AssetResolver;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.function.SdkFunctionOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.service.AuthDecorator;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** The read rule used by non-REST knowledge consumers. */
class SnippetReadRuleTest extends SdkAccessControlBaseCRUDTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String READER = "d054-reader@localhost";
  private static final String OTHER = "d054-other@localhost";
  private static final String CATALOG = "read_rule";
  private static final String SCHEMA = CATALOG + ".facts";
  private static final String VISIBLE = SCHEMA + ".visible";
  private static final String HIDDEN = SCHEMA + ".hidden";

  @Test
  @SneakyThrows
  void every_linked_table_requires_metadata_read_and_unlinked_is_open() {
    createTestUser(READER, "Reader");
    createTestUser(OTHER, "Other");
    ApiClient admin = TestUtils.createApiClient(adminConfig);
    new SdkCatalogOperations(admin).createCatalog(new CreateCatalog().name(CATALOG));
    new SdkSchemaOperations(admin)
        .createSchema(new CreateSchema().catalogName(CATALOG).name("facts"));
    CreateFunction function =
        new CreateFunction()
            .name("legacyfunc")
            .catalogName(CATALOG)
            .schemaName("facts")
            .parameterStyle(CreateFunction.ParameterStyleEnum.S)
            .isDeterministic(true)
            .dataType(ColumnTypeName.DOUBLE)
            .fullDataType("DOUBLE")
            .isNullCall(false)
            .routineBody(CreateFunction.RoutineBodyEnum.SQL)
            .routineDefinition("1.0")
            .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
            .specificName("legacyfunc")
            .sqlDataAccess(CreateFunction.SqlDataAccessEnum.CONTAINS_SQL)
            .inputParams(new FunctionParameterInfos().parameters(List.of()));
    UUID functionId =
        UUID.fromString(
            new SdkFunctionOperations(admin)
                .createFunction(new CreateFunctionRequest().functionInfo(function))
                .getFunctionId());
    TablesApi tables = new TablesApi(admin);
    createExternalTable(
        tables,
        CATALOG,
        "facts",
        "visible",
        Files.createTempDirectory(testDirectoryRoot, "visible").toString());
    createExternalTable(
        tables,
        CATALOG,
        "facts",
        "hidden",
        Files.createTempDirectory(testDirectoryRoot, "hidden").toString());
    grantPermissions(
        READER, SecurableType.CATALOG, CATALOG, Privileges.USE_CATALOG, Privileges.BROWSE);
    grantPermissions(READER, SecurableType.SCHEMA, SCHEMA, Privileges.USE_SCHEMA);
    grantPermissions(READER, SecurableType.TABLE, VISIBLE, Privileges.SELECT);
    grantPermissions(READER, SecurableType.FUNCTION, SCHEMA + ".legacyfunc", Privileges.EXECUTE);

    KnowledgeSourcesApi sources = new KnowledgeSourcesApi(admin);
    KnowledgeSource source =
        sources.createKnowledgeSource(new KnowledgeSource().displayName("Read rule"), null);
    String sourceId = source.getName().substring("sources/".length());
    String runId = sources.startSyncRun(sourceId).getRunId();
    ObjectNode request = JSON.createObjectNode().put("run_id", runId);
    var items = request.putArray("items");
    items.add(item("none"));
    items.add(item("url", "https://example.org/doc"));
    items.add(item("visible", VISIBLE));
    items.add(item("hidden", HIDDEN));
    items.add(item("both", VISIBLE, HIDDEN));
    items.add(item("extra-1", HIDDEN));
    items.add(item("extra-2", HIDDEN));
    items.add(item("extra-3", VISIBLE, HIDDEN));
    var response =
        TestUtils.sendRawJsonPost(
            adminConfig,
            "/api/2.1/unity-catalog/knowledge/sources/" + sourceId + "/merge",
            request.toString(),
            "application/json");
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    List<UUID> ids = new ArrayList<>();
    for (JsonNode result : JSON.readTree(response.body()).path("results")) {
      assertThat(result.path("outcome").asText()).isEqualTo("CREATED");
      ids.add(UUID.fromString(result.path("name").asText().substring("snippets/".length())));
    }
    assertThat(ids).hasSize(8);
    var responseList =
        TestUtils.sendRaw(
            adminConfig,
            "GET",
            "/api/2.1/unity-catalog/knowledge/snippets?page_size=100",
            java.util.Optional.empty());
    assertThat(responseList.statusCode()).as(responseList.body()).isEqualTo(200);
    JSON.readTree(responseList.body())
        .path("snippets")
        .forEach(
            snippet -> {
              snippet
                  .path("asset_links")
                  .forEach(
                      link ->
                          assertThat(link.path("asset_type").asText())
                              .isIn("ASSET_TYPE_UC_TABLE", "ASSET_TYPE_EXTERNAL_URL"));
            });
    assertThat(JSON.readTree(responseList.body()).path("snippets"))
        .extracting(snippet -> snippet.path("name").asText())
        .contains("snippets/" + ids.get(5), "snippets/" + ids.get(6), "snippets/" + ids.get(7));
    ServerProperties properties = new ServerProperties(serverProperties);
    Repositories repositories =
        new Repositories(hibernateConfigurator.getSessionFactory(), properties);
    try (JCasbinAuthorizer authorizer = new JCasbinAuthorizer(hibernateConfigurator, properties)) {
      KnowledgeReadFilter filter = new KnowledgeReadFilter(authorizer, repositories, properties);
      assertThat(readableFunctionAs(filter, READER, SCHEMA + ".legacyfunc"))
          .containsExactly(functionId);
      assertThat(readAs(filter, READER, ids))
          .containsExactlyInAnyOrder(ids.get(0), ids.get(1), ids.get(2));
      assertThat(
              repositories
                  .getKnowledgeSearchRepository()
                  .matching(List.of("facts"), java.util.Map.of("record_type", "SNIPPET"), 10))
          .contains(ids.get(2));
      assertThat(
              repositories
                  .getKnowledgeSearchRepository()
                  .postings(List.of(ids.get(2)), List.of("facts")))
          .anyMatch(posting -> "asset".equals(posting.getField()));
      assertThat(readAs(filter, OTHER, ids)).containsExactlyInAnyOrder(ids.get(0), ids.get(1));
      assertThat(readAs(filter, READER, List.of(ids.get(3), ids.get(4)))).isEmpty();

      tables.deleteTable(VISIBLE);
      assertThat(readAs(filter, READER, ids)).containsExactlyInAnyOrder(ids.get(0), ids.get(1));
    }

    Properties disabled = new Properties();
    disabled.putAll(serverProperties);
    disabled.setProperty(Property.AUTHORIZATION_ENABLED.getKey(), "disable");
    ServerProperties disabledProperties = new ServerProperties(disabled);
    KnowledgeReadFilter noAuthorization =
        new KnowledgeReadFilter(new AllowingAuthorizer(), repositories, disabledProperties);
    assertThat(noAuthorization.readableSnippetIds(ids)).containsExactlyInAnyOrderElementsOf(ids);
  }

  private Set<UUID> readAs(KnowledgeReadFilter filter, String principal, List<UUID> ids) {
    ServiceRequestContext context = ServiceRequestContext.of(HttpRequest.of(HttpMethod.GET, "/"));
    context.setAttr(AuthDecorator.DECODED_JWT_ATTR, JWT.decode(createTestJwtToken(principal)));
    try (var ignored = context.push()) {
      return filter.readableSnippetIds(ids);
    }
  }

  private Set<UUID> readableFunctionAs(
      KnowledgeReadFilter filter, String principal, String function) {
    ServiceRequestContext context = ServiceRequestContext.of(HttpRequest.of(HttpMethod.GET, "/"));
    context.setAttr(AuthDecorator.DECODED_JWT_ATTR, JWT.decode(createTestJwtToken(principal)));
    try (var ignored = context.push();
        var session = hibernateConfigurator.getSessionFactory().openSession()) {
      var assets = new AssetResolver().resolveFunctions(session, List.of(function)).values();
      return filter.readableAssets(session, assets);
    }
  }

  private static ObjectNode item(String externalId, String... assets) {
    ObjectNode item = JSON.createObjectNode().put("external_id", externalId);
    ObjectNode snippet = item.putObject("snippet").put("display_name", externalId);
    var links = snippet.putArray("asset_links");
    for (String asset : assets) {
      boolean url = asset.startsWith("https://");
      links
          .addObject()
          .put("category", url ? "SOURCE" : "RELATED_ASSETS")
          .put("asset_type", url ? "ASSET_TYPE_EXTERNAL_URL" : "ASSET_TYPE_UC_TABLE")
          .put("asset_id", asset);
    }
    return item;
  }
}
