package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.api.KnowledgeSourcesApi;
import io.unitycatalog.client.api.SnippetsApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateFunction;
import io.unitycatalog.client.model.CreateFunctionRequest;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.FunctionParameterInfos;
import io.unitycatalog.client.model.KnowledgeSource;
import io.unitycatalog.client.model.MergeKnowledgeSourceItemsResponse;
import io.unitycatalog.client.model.MergeResult;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.KnowledgeTermDAO;
import io.unitycatalog.server.persist.dao.SyncKeyDAO;
import io.unitycatalog.server.persist.dao.SyncRunDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.function.SdkFunctionOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;

/**
 * Fixtures for tests that merge items into a knowledge source and read the snippets it serves: a
 * catalog with two tables and a function, one source, and run 1 started. Runs are started by
 * writing their rows directly, since starting runs is not part of this API yet.
 */
public abstract class SnippetTestBase extends BaseServerTest {
  protected static final ObjectMapper MAPPER = new ObjectMapper();
  protected static final String ORDERS = "kp.s.orders";
  protected static final String REFUNDS = "kp.s.refunds";
  protected static final String NET_AMOUNT = "kp.s.net_amount";
  protected static final String WIKI = "https://wiki.example.com/finance/metrics#net-revenue";

  protected KnowledgeSourcesApi sourcesApi;
  protected SnippetsApi snippetsApi;
  protected SdkTableOperations tableOperations;
  protected SdkFunctionOperations functionOperations;
  protected UUID sourceId;
  protected String ordersId;
  protected String refundsId;
  protected String netAmountId;

  @BeforeEach
  @Override
  @SneakyThrows
  public void setUp() {
    super.setUp();
    ApiClient client = TestUtils.createApiClient(serverConfig);
    sourcesApi = new KnowledgeSourcesApi(client);
    snippetsApi = new SnippetsApi(client);
    tableOperations = new SdkTableOperations(client);
    functionOperations = new SdkFunctionOperations(client);
    new SdkCatalogOperations(client).createCatalog(new CreateCatalog().name("kp"));
    new SdkSchemaOperations(client).createSchema(new CreateSchema().catalogName("kp").name("s"));
    ordersId = createTable("kp", "s", "orders");
    refundsId = createTable("kp", "s", "refunds");
    netAmountId = createFunction("kp", "s", "net_amount");
    KnowledgeSource source =
        sourcesApi.createKnowledgeSource(new KnowledgeSource().displayName("Finance wiki"), null);
    sourceId = UUID.fromString(source.getName().substring("sources/".length()));
    startRun(1);
  }

  /** A snippet linked to the orders table and an external source. */
  protected static ObjectNode item(String externalId, String displayName) {
    ObjectNode item = MAPPER.createObjectNode().put("external_id", externalId);
    ObjectNode snippet =
        item.putObject("snippet")
            .put("display_name", displayName)
            .put("body", "Finance reports net revenue after refunds.");
    snippet.putArray("synonyms").add("net sales");
    ArrayNode links = snippet.putArray("asset_links");
    links.add(link("RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", ORDERS));
    links.add(link("SOURCE", "ASSET_TYPE_EXTERNAL_URL", WIKI));
    return item;
  }

  protected static void joinOrdersAndRefunds(ObjectNode item, String orders, String refunds) {
    ((ObjectNode) linksOf(item).get(0)).put("asset_id", orders);
    linksOf(item).add(link("RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", refunds));
  }

  /** Creates a page with a table link for the Turtle base-IRI tests. */
  @SneakyThrows
  protected String createExportPage(String displayName) {
    String api = "/api/2.1/unity-catalog";
    HttpResponse<String> domain =
        TestUtils.sendRawJsonPost(
            serverConfig,
            api + "/domains?domain_id=export-base",
            "{\"tag_key\":\"export-base\"}",
            "application/json");
    assertThat(domain.statusCode()).as(domain.body()).isEqualTo(200);
    ObjectNode body =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/export-base")
            .put("display_name", displayName)
            .put("state", "PUBLISHED");
    HttpResponse<String> created =
        TestUtils.sendRawJsonPost(
            serverConfig, api + "/knowledge/pages", body.toString(), "application/json");
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    String name = MAPPER.readTree(created.body()).path("name").asText();
    String metastore =
        MAPPER
            .readTree(TestUtils.sendRawGet(serverConfig, api + "/metastore_summary").body())
            .path("metastore_id")
            .asText();
    ObjectNode link =
        MAPPER
            .createObjectNode()
            .put("asset_type", "ASSET_TYPE_UC_TABLE")
            .put("asset_scope_id", metastore)
            .put("asset_id", ORDERS);
    HttpResponse<String> added =
        TestUtils.sendRawJsonPost(
            serverConfig,
            api + "/knowledge/" + name + "/asset-link-categories/RELATED_ASSETS/asset-links",
            link.toString(),
            "application/json");
    assertThat(added.statusCode()).as(added.body()).isEqualTo(200);
    return name;
  }

  protected static ObjectNode link(String category, String assetType, String assetId) {
    return MAPPER
        .createObjectNode()
        .put("category", category)
        .put("asset_type", assetType)
        .put("asset_id", assetId);
  }

  protected static ObjectNode snippetOf(ObjectNode item) {
    return (ObjectNode) item.get("snippet");
  }

  protected static ArrayNode linksOf(ObjectNode item) {
    return (ArrayNode) snippetOf(item).get("asset_links");
  }

  protected static ObjectNode request(String runId, ObjectNode... items) {
    ObjectNode request = MAPPER.createObjectNode().put("run_id", runId);
    ArrayNode array = request.putArray("items");
    for (ObjectNode item : items) {
      array.add(item);
    }
    return request;
  }

  @SneakyThrows
  protected HttpResponse<String> postMerge(UUID source, ObjectNode body) {
    return TestUtils.sendRawJsonPost(
        serverConfig,
        "/api/2.1/unity-catalog/knowledge/sources/" + source + "/merge",
        MAPPER.writeValueAsString(body),
        "application/json");
  }

  /** Merges the items into the run, and returns the results of a merge that must succeed. */
  @SneakyThrows
  protected List<MergeResult> merge(long runId, ObjectNode... items) {
    return merge(sourceId, runId, items);
  }

  /**
   * Merges the items into the source's run, and returns the results of a merge that must succeed.
   */
  @SneakyThrows
  protected List<MergeResult> merge(UUID source, long runId, ObjectNode... items) {
    HttpResponse<String> response = postMerge(source, request(String.valueOf(runId), items));
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return MAPPER.readValue(response.body(), MergeKnowledgeSourceItemsResponse.class).getResults();
  }

  protected void assertNotServed(String name) {
    assertApiException(
        () -> snippetsApi.getSnippet(idOf(name)),
        ErrorCode.NOT_FOUND,
        "Snippet not found: " + name);
  }

  protected static String idOf(String name) {
    return name.substring(name.indexOf('/') + 1);
  }

  @SneakyThrows
  protected String createTable(String catalog, String schema, String name) {
    ColumnInfo amount =
        new ColumnInfo()
            .name("amount")
            .typeText("DOUBLE")
            .typeJson("{\"name\":\"amount\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}")
            .typeName(ColumnTypeName.DOUBLE)
            .position(0)
            .nullable(true);
    return tableOperations
        .createTable(
            new CreateTable()
                .name(name)
                .catalogName(catalog)
                .schemaName(schema)
                .columns(List.of(amount))
                .tableType(TableType.EXTERNAL)
                .dataSourceFormat(DataSourceFormat.DELTA)
                .storageLocation(Files.createTempDirectory(testDirectoryRoot, name).toString()))
        .getTableId();
  }

  @SneakyThrows
  protected String createFunction(String catalog, String schema, String name) {
    CreateFunction function =
        new CreateFunction()
            .name(name)
            .catalogName(catalog)
            .schemaName(schema)
            .parameterStyle(CreateFunction.ParameterStyleEnum.S)
            .isDeterministic(true)
            .dataType(ColumnTypeName.DOUBLE)
            .fullDataType("DOUBLE")
            .isNullCall(false)
            .routineBody(CreateFunction.RoutineBodyEnum.SQL)
            .routineDefinition("amount - refund")
            .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
            .specificName(name)
            .sqlDataAccess(CreateFunction.SqlDataAccessEnum.CONTAINS_SQL)
            .inputParams(new FunctionParameterInfos().parameters(List.of()));
    return functionOperations
        .createFunction(new CreateFunctionRequest().functionInfo(function))
        .getFunctionId();
  }

  protected Session openSession() {
    return hibernateConfigurator.getSessionFactory().openSession();
  }

  protected void startRun(long runId) {
    startRun(sourceId, runId);
  }

  protected void startRun(UUID source, long runId) {
    try (Session session = openSession()) {
      var tx = session.beginTransaction();
      session.persist(
          SyncRunDAO.builder()
              .id(UUID.randomUUID())
              .sourceId(source)
              .runId(runId)
              .state("RUNNING")
              .createdCount(0L)
              .replacedCount(0L)
              .unchangedCount(0L)
              .failedCount(0L)
              .droppedCount(0L)
              .createTime(new Date())
              .build());
      tx.commit();
    }
  }

  protected void finishRunAndStart(long nextRunId) {
    setRunState(nextRunId - 1, "FINISHED");
    startRun(nextRunId);
  }

  protected void setRunState(long runId, String state) {
    try (Session session = openSession()) {
      var tx = session.beginTransaction();
      runRow(session, runId).setState(state);
      tx.commit();
    }
  }

  protected SyncRunDAO runRow(long runId) {
    try (Session session = openSession()) {
      return runRow(session, runId);
    }
  }

  protected SyncRunDAO runRow(Session session, long runId) {
    return session
        .createSelectionQuery(
            "from SyncRunDAO where sourceId = :sourceId and runId = :runId", SyncRunDAO.class)
        .setParameter("sourceId", sourceId)
        .setParameter("runId", runId)
        .getSingleResult();
  }

  protected SyncKeyDAO key(String externalId) {
    try (Session session = openSession()) {
      return session
          .createSelectionQuery(
              "from SyncKeyDAO where sourceId = :sourceId and externalId = :externalId",
              SyncKeyDAO.class)
          .setParameter("sourceId", sourceId)
          .setParameter("externalId", externalId)
          .getSingleResult();
    }
  }

  protected Map<String, Set<String>> termsByField(UUID recordId) {
    try (Session session = openSession()) {
      return session
          .createSelectionQuery(
              "from KnowledgeTermDAO where recordId = :id", KnowledgeTermDAO.class)
          .setParameter("id", recordId)
          .getResultList()
          .stream()
          .collect(
              Collectors.groupingBy(
                  KnowledgeTermDAO::getField,
                  Collectors.mapping(KnowledgeTermDAO::getTerm, Collectors.toSet())));
    }
  }

  protected long count(String entity) {
    try (Session session = openSession()) {
      return session.createQuery("select count(*) from " + entity, Long.class).getSingleResult();
    }
  }
}
