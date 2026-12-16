package io.unitycatalog.server.service;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_FULL_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.TABLE_NAME;
import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.api.TagsApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateFunction;
import io.unitycatalog.client.model.CreateFunctionRequest;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.CreateTag;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.FunctionParameterInfos;
import io.unitycatalog.client.model.ListTagsResponse;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.TagAssignment;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.sdk.function.SdkFunctionOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.SneakyThrows;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Integration tests for the tag endpoints, driven through the generated {@link TagsApi} client
 * against a real server.
 */
public class TagServiceTest extends BaseServerTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  protected ApiClient apiClient;
  protected TagsApi tagsApi;
  protected CatalogsApi catalogsApi;
  protected SchemasApi schemasApi;
  protected TablesApi tablesApi;

  protected static final String KEY = "finance";
  protected static final String VALUE = "tax";

  @BeforeEach
  @SneakyThrows
  @Override
  public void setUp() {
    super.setUp();
    apiClient = TestUtils.createApiClient(serverConfig);
    tagsApi = new TagsApi(apiClient);
    catalogsApi = new CatalogsApi(apiClient);
    schemasApi = new SchemasApi(apiClient);
    tablesApi = new TablesApi(apiClient);
    catalogsApi.createCatalog(new CreateCatalog().name(CATALOG_NAME));
    schemasApi.createSchema(new CreateSchema().name(SCHEMA_NAME).catalogName(CATALOG_NAME));
  }

  protected TableInfo createTable(String tableName) throws Exception {
    return createTable(SCHEMA_NAME, tableName);
  }

  protected TableInfo createTable(String schemaName, String tableName) throws Exception {
    CreateTable createTable =
        new CreateTable()
            .name(tableName)
            .catalogName(CATALOG_NAME)
            .schemaName(schemaName)
            .columns(testColumns())
            .storageLocation(tableStorageRoot + "/" + tableName)
            .tableType(TableType.EXTERNAL)
            .dataSourceFormat(DataSourceFormat.DELTA);
    return tablesApi.createTable(createTable);
  }

  protected static List<ColumnInfo> testColumns() {
    return List.of(
        new ColumnInfo()
            .name("id")
            .typeText("INT")
            .typeJson("{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}")
            .typeName(ColumnTypeName.INT)
            .position(0)
            .nullable(true));
  }

  protected List<TagAssignment> tableTags(String tableName) throws Exception {
    ListTagsResponse response =
        tagsApi.getTableTags(CATALOG_NAME + "." + SCHEMA_NAME + "." + tableName);
    return response.getTags() == null ? List.of() : response.getTags();
  }

  protected List<TagAssignment> schemaTags() throws Exception {
    ListTagsResponse response = tagsApi.getSchemaTags(SCHEMA_FULL_NAME);
    return response.getTags() == null ? List.of() : response.getTags();
  }

  protected void putTableTag(String tableName, String tagKey, String tagValue) throws Exception {
    CreateTag createTag = new CreateTag();
    if (tagValue != null) {
      createTag.tagValue(tagValue);
    }
    tagsApi.setTableTag(CATALOG_NAME + "." + SCHEMA_NAME + "." + tableName, tagKey, createTag);
  }

  protected long tagRowCount() {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      return session.createNativeQuery("select count(*) from uc_tags", Long.class).uniqueResult();
    }
  }

  // ---------------------------------------------------------------------------
  // Tests
  // ---------------------------------------------------------------------------

  @Test
  public void delete_tag_assignments_return_empty_json() throws Exception {
    createTable(TABLE_NAME);
    createFunction("tag_function");
    tagsApi.setCatalogTag(CATALOG_NAME, KEY, new CreateTag().tagValue(VALUE));
    tagsApi.setSchemaTag(SCHEMA_FULL_NAME, KEY, new CreateTag().tagValue(VALUE));
    tagsApi.setTableTag(TestUtils.TABLE_FULL_NAME, KEY, new CreateTag().tagValue(VALUE));
    tagsApi.setFunctionTag(
        CATALOG_NAME + "." + SCHEMA_NAME + ".tag_function", KEY, new CreateTag().tagValue(VALUE));

    for (String path :
        List.of(
            "/catalogs/" + CATALOG_NAME + "/tags/" + KEY,
            "/schemas/" + SCHEMA_FULL_NAME + "/tags/" + KEY,
            "/tables/" + TestUtils.TABLE_FULL_NAME + "/tags/" + KEY,
            "/functions/" + CATALOG_NAME + "." + SCHEMA_NAME + ".tag_function/tags/" + KEY)) {
      HttpResponse<String> response =
          TestUtils.sendRaw(
              serverConfig, "DELETE", "/api/2.1/unity-catalog" + path, Optional.empty());
      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(response.headers().firstValue("Content-Type").orElse(""))
          .startsWith("application/json");
      assertThat(MAPPER.readTree(response.body())).isEqualTo(MAPPER.createObjectNode());
    }
  }

  private void createFunction(String name) throws Exception {
    CreateFunction function =
        new CreateFunction()
            .name(name)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .parameterStyle(CreateFunction.ParameterStyleEnum.S)
            .isDeterministic(true)
            .dataType(ColumnTypeName.DOUBLE)
            .fullDataType("DOUBLE")
            .isNullCall(false)
            .routineBody(CreateFunction.RoutineBodyEnum.SQL)
            .routineDefinition("1.0")
            .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
            .specificName(name)
            .sqlDataAccess(CreateFunction.SqlDataAccessEnum.CONTAINS_SQL)
            .inputParams(new FunctionParameterInfos().parameters(List.of()));
    new SdkFunctionOperations(apiClient)
        .createFunction(new CreateFunctionRequest().functionInfo(function));
  }

  @Test
  public void put_get_delete_round_trip() throws Exception {
    createTable(TABLE_NAME);
    TagAssignment put =
        tagsApi.setTableTag(TestUtils.TABLE_FULL_NAME, KEY, new CreateTag().tagValue(VALUE));
    assertThat(put.getTagKey()).isEqualTo(KEY);
    assertThat(put.getTagValue()).isEqualTo(VALUE);

    assertThat(tableTags(TABLE_NAME))
        .singleElement()
        .satisfies(
            tag -> {
              assertThat(tag.getTagKey()).isEqualTo(KEY);
              assertThat(tag.getTagValue()).isEqualTo(VALUE);
            });

    tagsApi.deleteTableTag(TestUtils.TABLE_FULL_NAME, KEY);
    assertThat(tableTags(TABLE_NAME)).isEmpty();
  }

  @Test
  public void put_is_idempotent() throws Exception {
    createTable(TABLE_NAME);
    tagsApi.setTableTag(TestUtils.TABLE_FULL_NAME, KEY, new CreateTag().tagValue("first"));
    tagsApi.setTableTag(TestUtils.TABLE_FULL_NAME, KEY, new CreateTag().tagValue(VALUE));
    assertThat(tableTags(TABLE_NAME))
        .singleElement()
        .satisfies(
            tag -> {
              assertThat(tag.getTagKey()).isEqualTo(KEY);
              assertThat(tag.getTagValue()).isEqualTo(VALUE);
            });
    assertThat(tagRowCount()).isEqualTo(1);
  }

  @Test
  public void marker_tag_without_value() throws Exception {
    createTable(TABLE_NAME);
    TagAssignment put = tagsApi.setTableTag(TestUtils.TABLE_FULL_NAME, KEY, new CreateTag());
    assertThat(put.getTagKey()).isEqualTo(KEY);
    assertThat(put.getTagValue()).isNull();
    assertThat(tableTags(TABLE_NAME))
        .singleElement()
        .satisfies(tag -> assertThat(tag.getTagValue()).isNull());
  }

  @Test
  public void reserved_prefix_rejected_with_400() throws Exception {
    createTable(TABLE_NAME);
    for (String reserved : List.of("system.team", "uc.team")) {
      assertApiException(
          () ->
              tagsApi.setTableTag(
                  TestUtils.TABLE_FULL_NAME, reserved, new CreateTag().tagValue(VALUE)),
          ErrorCode.INVALID_ARGUMENT,
          reserved);
      assertApiException(
          () -> tagsApi.deleteTableTag(TestUtils.TABLE_FULL_NAME, reserved),
          ErrorCode.INVALID_ARGUMENT,
          reserved);
    }
    assertThat(tagRowCount()).isEqualTo(0);
  }

  @Test
  public void concurrent_put_same_tag_is_idempotent() throws Exception {
    createTable(TABLE_NAME);
    int threads = 8;
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    CountDownLatch start = new CountDownLatch(1);
    AtomicInteger successes = new AtomicInteger();
    List<Future<?>> futures = new java.util.ArrayList<>();
    for (int i = 0; i < threads; i++) {
      futures.add(
          executor.submit(
              () -> {
                start.await();
                tagsApi.setTableTag(
                    TestUtils.TABLE_FULL_NAME, KEY, new CreateTag().tagValue(VALUE));
                successes.incrementAndGet();
                return null;
              }));
    }
    start.countDown();
    for (Future<?> future : futures) {
      future.get(60, TimeUnit.SECONDS);
    }
    executor.shutdown();
    assertThat(successes.get()).isEqualTo(threads);
    assertThat(tableTags(TABLE_NAME))
        .singleElement()
        .satisfies(
            tag -> {
              assertThat(tag.getTagKey()).isEqualTo(KEY);
              assertThat(tag.getTagValue()).isEqualTo(VALUE);
            });
    assertThat(tagRowCount()).isEqualTo(1);
  }

  @Test
  public void deleting_table_removes_its_tags() throws Exception {
    createTable(TABLE_NAME);
    putTableTag(TABLE_NAME, KEY, VALUE);
    assertThat(tagRowCount()).isEqualTo(1);
    tablesApi.deleteTable(TestUtils.TABLE_FULL_NAME);
    assertThat(tagRowCount()).isEqualTo(0);
  }

  @Test
  public void deleting_schema_force_removes_child_tags() throws Exception {
    createTable(TABLE_NAME);
    putTableTag(TABLE_NAME, KEY, VALUE);
    tagsApi.setSchemaTag(SCHEMA_FULL_NAME, "team", new CreateTag().tagValue("eng"));
    assertThat(tagRowCount()).isEqualTo(2);
    schemasApi.deleteSchema(SCHEMA_FULL_NAME, true);
    assertThat(tagRowCount()).isEqualTo(0);
  }

  @Test
  public void percent_encoded_slash_key_round_trip() throws Exception {
    createTable(TABLE_NAME);
    String slashKey = "finance/tax";
    // The client sends the key percent-encoded, finance%2Ftax, and the server binds it back to
    // finance/tax.
    TagAssignment put =
        tagsApi.setTableTag(TestUtils.TABLE_FULL_NAME, slashKey, new CreateTag().tagValue(VALUE));
    assertThat(put.getTagKey()).isEqualTo(slashKey);
    assertThat(tableTags(TABLE_NAME))
        .singleElement()
        .satisfies(tag -> assertThat(tag.getTagKey()).isEqualTo(slashKey));
    tagsApi.deleteTableTag(TestUtils.TABLE_FULL_NAME, slashKey);
    assertThat(tableTags(TABLE_NAME)).isEmpty();
  }

  @Test
  public void fifty_tag_limit() throws Exception {
    createTable(TABLE_NAME);
    for (int i = 1; i <= 50; i++) {
      putTableTag(TABLE_NAME, String.format("key%03d", i), "v" + i);
    }
    assertThat(tagRowCount()).isEqualTo(50);
    assertApiException(
        () -> putTableTag(TABLE_NAME, "key051", "v51"), ErrorCode.INVALID_ARGUMENT, "50 tags");
  }

  @Test
  public void free_form_tag_not_inherited() throws Exception {
    createTable(TABLE_NAME);
    tagsApi.setSchemaTag(SCHEMA_FULL_NAME, KEY, new CreateTag().tagValue(VALUE));
    assertThat(tableTags(TABLE_NAME)).isEmpty();
    assertThat(schemaTags()).hasSize(1);
  }

  @Test
  public void direct_read_omits_inherited() throws Exception {
    createTable(TABLE_NAME);
    tagsApi.setSchemaTag(SCHEMA_FULL_NAME, KEY, new CreateTag().tagValue(VALUE));
    putTableTag(TABLE_NAME, "team", "eng");
    assertThat(tableTags(TABLE_NAME))
        .singleElement()
        .satisfies(tag -> assertThat(tag.getTagKey()).isEqualTo("team"));
  }

  @Test
  public void reverse_lookup_page_token_must_be_valid_and_bound_to_filter() throws Exception {
    for (int i = 1; i <= 3; i++) {
      createTable(TABLE_NAME + i);
      putTableTag(TABLE_NAME + i, KEY, VALUE);
    }
    var first = tagsApi.listTags(KEY, null, null, null, null, 1, null);
    assertThat(first.getAssignments()).singleElement();
    String token = first.getNextPageToken();
    assertThat(token).isNotEmpty();
    // Positive control: the same filter resumes after the first assignment.
    var second = tagsApi.listTags(KEY, null, null, null, null, 1, token);
    assertThat(second.getAssignments()).singleElement();
    assertThat(second.getAssignments().get(0).getFullName())
        .isNotEqualTo(first.getAssignments().get(0).getFullName());
    // The token is refused for another tag_key or a malformed value.
    assertApiException(
        () -> tagsApi.listTags("other-key", null, null, null, null, 1, token),
        ErrorCode.INVALID_ARGUMENT,
        "Invalid page token");
    assertApiException(
        () -> tagsApi.listTags(KEY, null, null, null, null, 1, "not-a-token"),
        ErrorCode.INVALID_ARGUMENT,
        "Invalid page token");
  }

  @Test
  public void control_character_tag_key_is_a_json_invalid_argument() throws Exception {
    java.net.http.HttpClient http = java.net.http.HttpClient.newHttpClient();
    String url =
        serverConfig.getServerUrl()
            + "/api/2.1/unity-catalog/catalogs/"
            + CATALOG_NAME
            + "/tags/bad%01key";
    for (String method : List.of("PUT", "DELETE")) {
      var body = method.equals("PUT") ? "{}" : null;
      var request =
          java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
              .header("Content-Type", "application/json")
              .method(
                  method,
                  body == null
                      ? java.net.http.HttpRequest.BodyPublishers.noBody()
                      : java.net.http.HttpRequest.BodyPublishers.ofString(body))
              .build();
      var response = http.send(request, java.net.http.HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).as(method).isEqualTo(400);
      assertThat(response.headers().firstValue("Content-Type").orElse(""))
          .as(method)
          .startsWith("application/json");
      var json = new com.fasterxml.jackson.databind.ObjectMapper().readTree(response.body());
      assertThat(json.path("error_code").asText()).as(method).isEqualTo("INVALID_ARGUMENT");
      assertThat(json.path("message").asText()).as(method).isNotEmpty();
    }
    // Positive control: the same catalog takes a valid key.
    tagsApi.setCatalogTag(CATALOG_NAME, KEY, new CreateTag());
  }

  @Test
  public void reverse_lookup_prefers_own_copy_and_value_filter() throws Exception {
    tagsApi.setSchemaTag(SCHEMA_FULL_NAME, KEY, new CreateTag().tagValue("tax"));
    createTable(TABLE_NAME + "1");
    createTable(TABLE_NAME + "2");
    tagsApi.setTableTag(
        SCHEMA_FULL_NAME + "." + TABLE_NAME + "1", KEY, new CreateTag().tagValue("fee"));

    var assignments = tagsApi.listTags(KEY, null, null, null, null, null, null).getAssignments();
    assertThat(assignments)
        .extracting(io.unitycatalog.client.model.SecurableTagAssignment::getFullName)
        .containsExactly(SCHEMA_FULL_NAME, SCHEMA_FULL_NAME + "." + TABLE_NAME + "1")
        .doesNotContain(SCHEMA_FULL_NAME + "." + TABLE_NAME + "2");
    assertThat(assignments.get(1).getTagValue()).isEqualTo("fee");
    assertThat(tagsApi.listTags(KEY, "tax", null, null, null, null, null).getAssignments())
        .extracting(io.unitycatalog.client.model.SecurableTagAssignment::getFullName)
        .containsExactly(SCHEMA_FULL_NAME);
    assertThat(tagsApi.listTags(KEY, "fee", null, null, null, null, null).getAssignments())
        .extracting(io.unitycatalog.client.model.SecurableTagAssignment::getFullName)
        .containsExactly(SCHEMA_FULL_NAME + "." + TABLE_NAME + "1");
  }

  @Test
  public void reverse_lookup_schema_scope_excludes_sibling_schemas() throws Exception {
    tagsApi.setCatalogTag(CATALOG_NAME, KEY, new CreateTag().tagValue(VALUE));
    schemasApi.createSchema(
        new CreateSchema()
            .name(io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME2)
            .catalogName(CATALOG_NAME));
    createTable(TABLE_NAME);
    createTable(TABLE_NAME + "3"); // No direct tag: it must not inherit the catalog tag.
    createTable(io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME2, TABLE_NAME + "2");
    tagsApi.setSchemaTag(SCHEMA_FULL_NAME, KEY, new CreateTag().tagValue(VALUE));
    putTableTag(TABLE_NAME, KEY, VALUE);
    String sibling = CATALOG_NAME + "." + io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME2;
    tagsApi.setSchemaTag(sibling, KEY, new CreateTag().tagValue(VALUE));
    tagsApi.setTableTag(sibling + "." + TABLE_NAME + "2", KEY, new CreateTag().tagValue(VALUE));

    var scoped =
        tagsApi.listTags(KEY, null, null, null, SCHEMA_FULL_NAME, null, null).getAssignments();
    assertThat(scoped)
        .extracting(io.unitycatalog.client.model.SecurableTagAssignment::getFullName)
        .containsExactly(SCHEMA_FULL_NAME, SCHEMA_FULL_NAME + "." + TABLE_NAME)
        .doesNotContain(
            sibling, sibling + "." + TABLE_NAME + "2", SCHEMA_FULL_NAME + "." + TABLE_NAME + "3");
    assertThat(tagsApi.listTags(KEY, null, null, null, null, null, null).getAssignments())
        .extracting(io.unitycatalog.client.model.SecurableTagAssignment::getFullName)
        .containsExactlyInAnyOrder(
            CATALOG_NAME,
            SCHEMA_FULL_NAME,
            SCHEMA_FULL_NAME + "." + TABLE_NAME,
            sibling,
            sibling + "." + TABLE_NAME + "2")
        .doesNotContain(SCHEMA_FULL_NAME + "." + TABLE_NAME + "3");
  }

  @Test
  public void every_read_path_reports_direct_assignments_as_manual() throws Exception {
    createTable(TABLE_NAME);
    createTable(TABLE_NAME + "2");
    createFunction("tag_function");
    List<String> securables =
        List.of(
            "/catalogs/" + CATALOG_NAME,
            "/schemas/" + SCHEMA_FULL_NAME,
            "/tables/" + TestUtils.TABLE_FULL_NAME,
            "/functions/" + SCHEMA_FULL_NAME + ".tag_function");
    for (String securable : securables) {
      JsonNode put =
          rawJson("PUT", securable + "/tags/" + KEY, "{\"tag_value\":\"" + VALUE + "\"}");
      assertThat(put.path("source").asText()).as(securable).isEqualTo("manual");
      JsonNode listed = rawJson("GET", securable + "/tags", null).path("tags");
      assertThat(listed).as(securable).hasSize(1);
      assertThat(listed.get(0).path("source").asText()).as(securable).isEqualTo("manual");
    }
    JsonNode assignments = rawJson("GET", "/tags?tag_key=" + KEY, null).path("assignments");
    assertThat(assignments).hasSize(4);
    assignments.forEach(
        assignment ->
            assertThat(assignment.path("source").asText())
                .as(assignment.toString())
                .isEqualTo("manual"));
    // The source doesn't bring inheritance back: an untagged table in a tagged schema has no tags.
    String untagged = "/tables/" + SCHEMA_FULL_NAME + "." + TABLE_NAME + "2";
    assertThat(rawJson("GET", untagged + "/tags", null).path("tags")).isEmpty();
  }

  private JsonNode rawJson(String method, String path, String body) throws Exception {
    HttpResponse<String> response =
        TestUtils.sendRaw(
            serverConfig, method, "/api/2.1/unity-catalog" + path, Optional.ofNullable(body));
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return MAPPER.readTree(response.body());
  }
}
