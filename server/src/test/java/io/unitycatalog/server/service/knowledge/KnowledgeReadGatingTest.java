package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.api.KnowledgeSourcesApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.KnowledgeSource;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.control.model.UserResource;
import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.persist.dao.SyncRunDAO;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.StreamSupport;
import lombok.SneakyThrows;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Read gating with authorization on. The admin syncs demo-shaped snippets, then an analyst who can
 * read orders and customers but not refunds reads them. A record the analyst can't read is
 * NOT_FOUND by get and absent from lists, search, paging and tag lookups; each hidden assertion has
 * a control that the analyst, or the admin, still sees the record it should.
 *
 * <p>The analyst's grants are USE CATALOG on acme, USE SCHEMA on acme.sales, and SELECT on orders
 * and customers. The refunds table and the net_amount function are unreadable to it.
 */
public class KnowledgeReadGatingTest extends SdkAccessControlBaseCRUDTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String API = "/api/2.1/unity-catalog";
  private static final String ANALYST = "analyst@acme.example";
  private static final String ORDERS = "acme.sales.orders";
  private static final String CUSTOMERS = "acme.sales.customers";
  private static final String REFUNDS = "acme.sales.refunds";
  private static final String WIKI = "https://wiki.acme.example/finance/metrics#net-revenue";
  private static final String AOV = "Average order value";
  private static final String MONTHLY = "Net revenue by month";
  private static final String JOIN = "Orders joined to refunds";

  private ServerConfig analystConfig;
  private UUID sourceId;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    // The test grants OWNER through its own authorizer, so the server must reload policies on deny.
    serverProperties.setProperty(Property.POLICY_REFRESH_ENABLED.getKey(), "true");
    // Export gating: small export pages, so the export tests page past hidden records.
    serverProperties.setProperty(Property.KNOWLEDGE_EXPORT_PAGE_SIZE.getKey(), "3");
  }

  @BeforeEach
  @Override
  @SneakyThrows
  public void setUp() {
    super.setUp();
    ApiClient admin = TestUtils.createApiClient(adminConfig);
    new SdkCatalogOperations(admin).createCatalog(new CreateCatalog().name("acme"));
    new SdkSchemaOperations(admin)
        .createSchema(new CreateSchema().catalogName("acme").name("sales"));
    new SdkSchemaOperations(admin).createSchema(new CreateSchema().catalogName("acme").name("ops"));
    TablesApi tables = new TablesApi(admin);
    for (String table : List.of("orders", "customers", "refunds")) {
      createExternalTable(
          tables,
          "acme",
          "sales",
          table,
          Files.createTempDirectory(testDirectoryRoot, table).toString());
    }

    createTestUser(ANALYST, "Analyst");
    grantPermissions(ANALYST, SecurableType.CATALOG, "acme", Privileges.USE_CATALOG);
    grantPermissions(ANALYST, SecurableType.SCHEMA, "acme.sales", Privileges.USE_SCHEMA);
    grantPermissions(ANALYST, SecurableType.TABLE, ORDERS, Privileges.SELECT);
    grantPermissions(ANALYST, SecurableType.TABLE, CUSTOMERS, Privileges.SELECT);
    analystConfig = createTestUserServerConfig(ANALYST);

    KnowledgeSource source =
        new KnowledgeSourcesApi(admin)
            .createKnowledgeSource(new KnowledgeSource().displayName("Finance wiki"), null);
    sourceId = UUID.fromString(source.getName().substring("sources/".length()));
    startRun(sourceId, 1);

    putJson(adminConfig, "/tables/" + ORDERS + "/tags/finance", "{}", 200);
    putJson(adminConfig, "/tables/" + ORDERS + "/tags/marketing", "{}", 200);
    putJson(adminConfig, "/tables/" + REFUNDS + "/tags/finance", "{}", 200);
    // The catalog and both schemas carry finance too. The analyst has no USE SCHEMA on acme.ops.
    putJson(adminConfig, "/catalogs/acme/tags/finance", "{}", 200);
    putJson(adminConfig, "/schemas/acme.sales/tags/finance", "{}", 200);
    putJson(adminConfig, "/schemas/acme.ops/tags/finance", "{}", 200);
    // finance is a draft domain: the analyst must not see it anywhere.
    postJson(
        adminConfig, "/domains?domain_id=finance", "{\"tag_key\":\"finance\",\"draft\":true}", 200);
    postJson(adminConfig, "/domains?domain_id=marketing", "{\"tag_key\":\"marketing\"}", 200);

    ObjectNode aov = item("aov", AOV, "Finance reports net revenue after refunds.");
    ObjectNode monthly = item("monthly", MONTHLY, "Monthly net revenue from orders.");
    ObjectNode join = item("join", JOIN, "Refunds reduce net revenue.");
    joinOrdersAndRefunds(join, ORDERS, REFUNDS);
    merge(sourceId, aov, monthly, join);
  }

  @Test
  void non_admin_cannot_get_any_snippet() {
    for (String title : List.of(AOV, JOIN)) {
      String name = snippetNamed(title);
      assertThat(get(analystConfig, "/knowledge/" + name).statusCode()).isEqualTo(403);
      assertThat(get(adminConfig, "/knowledge/" + name).statusCode()).isEqualTo(200);
    }
  }

  @Test
  void non_admin_cannot_list_snippets_with_any_table_filter() {
    for (String table : List.of(ORDERS, REFUNDS)) {
      String path = "/knowledge/snippets?filter=" + enc("table = \"" + table + "\"");
      assertThat(get(analystConfig, path).statusCode()).isEqualTo(403);
    }
    assertThat(
            headlines(
                json(get(
                        adminConfig,
                        "/knowledge/snippets?filter=" + enc("table = \"" + REFUNDS + "\"")))
                    .path("snippets")))
        .containsExactly(JOIN);
    assertThat(
            headlines(
                json(get(
                        adminConfig,
                        "/knowledge/snippets?filter=" + enc("table = \"" + ORDERS + "\"")))
                    .path("snippets")))
        .containsExactlyInAnyOrder(AOV, MONTHLY, JOIN);
  }

  @Test
  void draft_domain_hidden_from_non_admin() {
    assertThat(get(analystConfig, "/domains/finance").statusCode()).isEqualTo(404);
    assertThat(domainNames(json(get(analystConfig, "/domains"))))
        .doesNotContain("domains/finance")
        .contains("domains/marketing");
    String financePage = createPage("domains/finance", "Finance page", "PUBLISHED", null);
    assertThat(get(analystConfig, pagePath(financePage)).statusCode()).isEqualTo(404);
    assertThat(get(adminConfig, pagePath(financePage)).statusCode()).isEqualTo(200);
    assertThat(get(adminConfig, "/domains/finance").statusCode()).isEqualTo(200);
    assertThat(domainNames(json(get(adminConfig, "/domains")))).contains("domains/finance");
    assertThat(domainsOf(snippetWithHeadline(adminConfig, AOV)))
        .containsExactly("domains/finance", "domains/marketing");
    assertThat(get(analystConfig, "/knowledge/snippets").statusCode()).isEqualTo(403);
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
    assertThat(search(analystConfig, null, null, null, null).statusCode()).isIn(404, 405);
    assertThat(get(analystConfig, "/domains/marketing").statusCode()).isEqualTo(200);
  }

  @Test
  void tag_lookups_omit_unreadable_assets() {
    putJson(adminConfig, "/tables/" + CUSTOMERS + "/tags/finance", "{}", 200);
    String path = "/tags?tag_key=finance";
    List<String> analyst = fullNamesOf(json(get(analystConfig, path)));
    // Readable: the catalog, the schema it can use, and their directly tagged tables.
    assertThat(analyst).contains("acme", "acme.sales", ORDERS, CUSTOMERS);
    // Hidden: refunds, and the schema it has no USE SCHEMA on.
    assertThat(analyst).doesNotContain(REFUNDS, "acme.ops");
    // Control: the admin sees every one of them.
    assertThat(fullNamesOf(json(get(adminConfig, path))))
        .contains("acme", "acme.sales", "acme.ops", ORDERS, CUSTOMERS, REFUNDS);

    // The per-table GET has the same status as the table itself, pinned to the denial.
    int tableStatus = get(analystConfig, "/tables/" + REFUNDS).statusCode();
    assertThat(tableStatus).isEqualTo(403);
    assertThat(get(analystConfig, "/tables/" + REFUNDS + "/tags").statusCode())
        .isEqualTo(tableStatus);
    assertThat(get(analystConfig, "/tables/" + ORDERS + "/tags").statusCode()).isEqualTo(200);
  }

  @Test
  void non_admin_source_and_domain_writes_are_403() {
    assertThat(postJsonStatus(analystConfig, "/knowledge/sources", "{\"display_name\":\"Nope\"}"))
        .isEqualTo(403);
    assertThat(
            postJsonStatus(analystConfig, "/domains?domain_id=nope", "{\"tag_key\":\"finance\"}"))
        .isEqualTo(403);
    ObjectNode request = mergeRequest(item("denied", "Denied", "Not merged."));
    assertThat(
            postJsonStatus(
                analystConfig, "/knowledge/sources/" + sourceId + "/merge", request.toString()))
        .isEqualTo(403);
  }

  @Test
  @SneakyThrows
  void request_id_replay_from_other_caller_is_409() {
    String requestId = UUID.randomUUID().toString();
    String path = "/knowledge/sources?request_id=" + requestId;
    String body = "{\"display_name\":\"Replay\"}";
    JsonNode created = json(postJsonOk(adminConfig, path, body));
    String name = created.path("name").asText();

    UserResource principal2 = createTestUser(PRINCIPAL_2, "Principal 2");
    makeMetastoreAdmin(UUID.fromString(principal2.getId()));
    assertThat(postJsonStatus(createTestUserServerConfig(PRINCIPAL_2), path, body)).isEqualTo(409);
    // Control: the requester who created the source gets it back.
    assertThat(json(postJsonOk(adminConfig, path, body)).path("name").asText()).isEqualTo(name);
  }

  @Test
  void admin_sees_everything() {
    assertThat(get(adminConfig, "/knowledge/" + snippetNamed(JOIN)).statusCode()).isEqualTo(200);
    assertThat(
            headlines(
                json(get(
                        adminConfig,
                        "/knowledge/snippets?filter=" + enc("table = \"" + REFUNDS + "\"")))
                    .path("snippets")))
        .containsExactly(JOIN);
    assertThat(get(adminConfig, "/knowledge/sources/" + sourceId).statusCode()).isEqualTo(200);
    assertThat(get(adminConfig, "/domains/finance").statusCode()).isEqualTo(200);
    assertThat(get(adminConfig, "/tables/" + REFUNDS + "/tags").statusCode()).isEqualTo(200);
    assertThat(search(adminConfig, "refunds", null, null, null).statusCode()).isIn(404, 405);
    assertThat(get(adminConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(200);
  }

  // ------------------------------------------------------------------------------------------
  // Fixtures and helpers
  // ------------------------------------------------------------------------------------------

  /** The snippet's name, found by headline through the admin's list. */
  private String snippetNamed(String headline) {
    JsonNode page = json(get(adminConfig, "/knowledge/snippets?page_size=100"));
    for (JsonNode snippet : page.path("snippets")) {
      if (headline.equals(snippet.path("display_name").asText())) {
        return snippet.path("name").asText();
      }
    }
    return fail("no snippet with headline " + headline);
  }

  private JsonNode snippetWithHeadline(ServerConfig config, String headline) {
    JsonNode page = json(get(config, "/knowledge/snippets?page_size=100"));
    for (JsonNode snippet : page.path("snippets")) {
      if (headline.equals(snippet.path("display_name").asText())) {
        return snippet;
      }
    }
    return fail("no snippet with headline " + headline);
  }

  /**
   * Makes the user a metastore admin the way the server bootstraps its own admin: a metastore OWNER
   * grant. The public grants API can't express OWNER, so the grant is written through an
   * authorizer.
   */
  @SneakyThrows
  private void makeMetastoreAdmin(UUID principal) {
    UUID metastore;
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      metastore =
          session.createSelectionQuery("select id from MetastoreDAO", UUID.class).getSingleResult();
    }
    JCasbinAuthorizer authorizer =
        new JCasbinAuthorizer(hibernateConfigurator, new ServerProperties(serverProperties));
    try {
      authorizer.grantAuthorization(principal, metastore, Privileges.OWNER);
    } finally {
      authorizer.close();
    }
  }

  /** The pages of a search at the given size, as name and token pairs, until no token is left. */
  private void merge(UUID source, ObjectNode... items) {
    HttpResponse<String> response =
        postJson(
            adminConfig,
            "/knowledge/sources/" + source + "/merge",
            mergeRequest(items).toString(),
            200);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
  }

  private static ObjectNode mergeRequest(ObjectNode... items) {
    ObjectNode request = MAPPER.createObjectNode().put("run_id", "1");
    ArrayNode array = request.putArray("items");
    for (ObjectNode item : items) {
      array.add(item);
    }
    return request;
  }

  private HttpResponse<String> search(
      ServerConfig config, String query, String filter, Integer pageSize, String pageToken) {
    ObjectNode body = MAPPER.createObjectNode();
    if (query != null) {
      body.put("query", query);
    }
    if (filter != null) {
      body.put("filter", filter);
    }
    if (pageSize != null) {
      body.put("page_size", pageSize);
    }
    if (pageToken != null) {
      body.put("page_token", pageToken);
    }
    return postJson(config, "/knowledge/search", body.toString(), null);
  }

  @SneakyThrows
  private HttpResponse<String> get(ServerConfig config, String path) {
    return TestUtils.sendRawGet(config, API + path);
  }

  @SneakyThrows
  private HttpResponse<String> postJson(
      ServerConfig config, String path, String json, Integer expected) {
    HttpResponse<String> response =
        TestUtils.sendRawJsonPost(config, API + path, json, "application/json");
    if (expected != null) {
      assertThat(response.statusCode()).as(response.body()).isEqualTo(expected);
    }
    return response;
  }

  private HttpResponse<String> postJson(
      ServerConfig config, String path, String json, int expected) {
    return postJson(config, path, json, Integer.valueOf(expected));
  }

  @SneakyThrows
  private HttpResponse<String> putJson(
      ServerConfig config, String path, String json, int expected) {
    HttpResponse<String> response = TestUtils.sendRaw(config, "PUT", API + path, Optional.of(json));
    assertThat(response.statusCode()).as(response.body()).isEqualTo(expected);
    return response;
  }

  private HttpResponse<String> postJsonOk(ServerConfig config, String path, String json) {
    return postJson(config, path, json, Integer.valueOf(200));
  }

  @SneakyThrows
  private int postJsonStatus(ServerConfig config, String path, String json) {
    return TestUtils.sendRawJsonPost(config, API + path, json, "application/json").statusCode();
  }

  @SneakyThrows
  private static JsonNode json(HttpResponse<String> response) {
    assertThat(response.statusCode()).as(response.body()).isLessThan(300);
    return MAPPER.readTree(response.body());
  }

  private static String enc(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
  }

  private static List<String> headlines(JsonNode snippets) {
    List<String> headlines = new ArrayList<>();
    snippets.forEach(snippet -> headlines.add(snippet.path("display_name").asText()));
    return headlines;
  }

  /** Every asset_id that the snippets of the result page link. */
  private static List<String> domainsOf(JsonNode snippet) {
    List<String> domains = new ArrayList<>();
    snippet.path("domains").forEach(domain -> domains.add(domain.asText()));
    return domains;
  }

  private static List<String> domainNames(JsonNode body) {
    List<String> names = new ArrayList<>();
    body.path("domains").forEach(domain -> names.add(domain.path("name").asText()));
    return names;
  }

  private static List<String> fullNamesOf(JsonNode body) {
    List<String> names = new ArrayList<>();
    body.path("assignments").forEach(row -> names.add(row.path("full_name").asText()));
    return names;
  }

  // Snippets link their related tables and the external source.
  private static ObjectNode item(String externalId, String displayName, String body) {
    ObjectNode item = MAPPER.createObjectNode().put("external_id", externalId);
    ObjectNode snippet =
        item.putObject("snippet").put("display_name", displayName).put("body", body);
    snippet.putArray("synonyms").add("net sales");
    ArrayNode links = snippet.putArray("asset_links");
    links.add(link("RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", ORDERS));
    links.add(link("SOURCE", "ASSET_TYPE_EXTERNAL_URL", WIKI));
    return item;
  }

  private static void joinOrdersAndRefunds(ObjectNode item, String orders, String refunds) {
    ((ObjectNode) linksOf(item).get(0)).put("asset_id", orders);
    linksOf(item).add(link("RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", refunds));
  }

  private static ObjectNode link(String category, String assetType, String assetId) {
    return MAPPER
        .createObjectNode()
        .put("category", category)
        .put("asset_type", assetType)
        .put("asset_id", assetId);
  }

  private static ObjectNode snippetOf(ObjectNode item) {
    return (ObjectNode) item.get("snippet");
  }

  private static ArrayNode linksOf(ObjectNode item) {
    return (ArrayNode) snippetOf(item).get("asset_links");
  }

  private void startRun(UUID source, long runId) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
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

  // Page and page-link read rules
  //
  // The page fixtures are made by the admin through the REST API: in the published marketing
  // domain a published page, a draft page the admin owns, a published "tables" page linking
  // orders (the table-link test adds refunds), and a published page linking the draft and the
  // tables page; in the draft finance domain a published page.

  private static final String PAGE_OWNER = "page-owner@acme.example";
  private static final String RELATED = "RELATED_ASSETS";

  /** The ids of the page fixtures. */
  private record Pages(
      String published, String draft, String tables, String linking, String hidden) {}

  @Test
  @SneakyThrows
  void deleted_linked_asset_does_not_limit_a_readable_page() {
    ApiClient api = TestUtils.createApiClient(adminConfig);
    new SdkCatalogOperations(api).createCatalog(new CreateCatalog().name("atlas"));
    new SdkSchemaOperations(api)
        .createSchema(new CreateSchema().catalogName("atlas").name("facts"));
    TablesApi tables = new TablesApi(api);
    createExternalTable(
        tables,
        "atlas",
        "facts",
        "kept_orders",
        Files.createTempDirectory(testDirectoryRoot, "kept-orders").toString());
    createExternalTable(
        tables,
        "atlas",
        "facts",
        "dropped_orders",
        Files.createTempDirectory(testDirectoryRoot, "dropped-orders").toString());
    String kept = "atlas.facts.kept_orders";
    String dropped = "atlas.facts.dropped_orders";
    grantPermissions(ANALYST, SecurableType.CATALOG, "atlas", Privileges.USE_CATALOG);
    grantPermissions(ANALYST, SecurableType.SCHEMA, "atlas.facts", Privileges.USE_SCHEMA);
    grantPermissions(ANALYST, SecurableType.TABLE, kept, Privileges.SELECT);
    String page = createPage("domains/marketing", "Kept orders concept", "PUBLISHED", null);
    createLink(page, "ASSET_TYPE_UC_TABLE", kept);
    createLink(page, "ASSET_TYPE_UC_TABLE", dropped);
    assertThat(get(analystConfig, pagePath(page)).statusCode()).isEqualTo(200);
    assertThat(linkTargets(json(get(analystConfig, linksPath(page)))))
        .contains(kept)
        .doesNotContain(dropped);
    new SdkTableOperations(api).deleteTable(dropped);
    assertThat(get(analystConfig, pagePath(page)).statusCode()).isEqualTo(200);
    assertThat(linkTargets(json(get(analystConfig, linksPath(page)))))
        .contains(kept)
        .doesNotContain(dropped);
    assertThat(get(adminConfig, pagePath(page)).statusCode()).isEqualTo(200);
  }

  /** The page names an analyst's search returns. */
  @Test
  @SneakyThrows
  void readable_analyst_sees_typed_references_and_mapping_across_all_page_reads() {
    ApiClient api = TestUtils.createApiClient(adminConfig);
    new SdkCatalogOperations(api).createCatalog(new CreateCatalog().name("atlas"));
    new SdkSchemaOperations(api)
        .createSchema(new CreateSchema().catalogName("atlas").name("facts"));
    createExternalTable(
        new TablesApi(api),
        "atlas",
        "facts",
        "readable_orders",
        Files.createTempDirectory(testDirectoryRoot, "readable-orders").toString());
    String table = "atlas.facts.readable_orders";
    grantPermissions(ANALYST, SecurableType.CATALOG, "atlas", Privileges.USE_CATALOG);
    grantPermissions(ANALYST, SecurableType.SCHEMA, "atlas.facts", Privileges.USE_SCHEMA);
    grantPermissions(ANALYST, SecurableType.TABLE, table, Privileges.SELECT);

    ObjectNode classBody =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Quartz visible concept")
            .put("description", "A readable class")
            .put("page_type", "CLASS")
            .put("state", "PUBLISHED");
    String className =
        json(postJsonOk(adminConfig, "/knowledge/pages", classBody.toString()))
            .path("name")
            .asText();
    String scope = json(get(adminConfig, "/metastore_summary")).path("metastore_id").asText();
    ObjectNode mappingLink =
        MAPPER
            .createObjectNode()
            .put("asset_type", "ASSET_TYPE_UC_TABLE")
            .put("asset_scope_id", scope)
            .put("asset_id", table);
    postJsonOk(
        adminConfig,
        "/knowledge/" + className + "/asset-link-categories/DATA_MAPPING/asset-links",
        mappingLink.toString());

    ObjectNode propertyBody =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Quartz visible property")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", className)
            .put("column", "id")
            .put("state", "PUBLISHED");
    propertyBody
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", table);
    String propertyName =
        json(postJsonOk(adminConfig, "/knowledge/pages", propertyBody.toString()))
            .path("name")
            .asText();
    ObjectNode relationshipBody =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Quartz visible relationship")
            .put("page_type", "RELATIONSHIP")
            .put("origin", className)
            .put("destination", className)
            .put("state", "PUBLISHED");
    String relationshipName =
        json(postJsonOk(adminConfig, "/knowledge/pages", relationshipBody.toString()))
            .path("name")
            .asText();

    for (JsonNode page : pagesAcrossReads(analystConfig, propertyName, "Quartz visible property")) {
      assertThat(page.path("applies_to").asText()).isEqualTo(className);
      assertThat(page.path("data_mapping").path("asset_id").asText()).isEqualTo(table);
      assertThat(page.path("column").asText()).isEqualTo("id");
    }
    for (JsonNode page :
        pagesAcrossReads(analystConfig, relationshipName, "Quartz visible relationship")) {
      assertThat(page.path("origin").asText()).isEqualTo(className);
      assertThat(page.path("destination").asText()).isEqualTo(className);
    }
  }

  @Test
  @SneakyThrows
  void child_of_link_to_unreadable_class_is_hidden() {
    ObjectNode targetBody =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Quartz hidden class")
            .put("description", "A hidden class")
            .put("page_type", "CLASS")
            .put("state", "DRAFT");
    String targetName =
        json(postJsonOk(adminConfig, "/knowledge/pages", targetBody.toString()))
            .path("name")
            .asText();
    ObjectNode sourceBody =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Quartz visible class")
            .put("description", "A visible class")
            .put("page_type", "CLASS")
            .put("state", "PUBLISHED");
    String sourceName =
        json(postJsonOk(adminConfig, "/knowledge/pages", sourceBody.toString()))
            .path("name")
            .asText();
    String scope = json(get(adminConfig, "/metastore_summary")).path("metastore_id").asText();
    ObjectNode link =
        MAPPER
            .createObjectNode()
            .put("asset_type", "ASSET_TYPE_ACCOUNT_PAGE")
            .put("asset_scope_id", scope)
            .put("asset_id", targetName);
    String path = "/knowledge/" + sourceName + "/asset-link-categories/CHILD_OF/asset-links";
    postJsonOk(adminConfig, path, link.toString());
    assertThat(json(get(adminConfig, path)).path("asset_links")).hasSize(1);
    assertThat(json(get(analystConfig, path)).path("asset_links")).isEmpty();
  }

  @Test
  @SneakyThrows
  void typed_mapping_to_unreadable_table_is_absent_from_all_page_reads() {
    ApiClient api = TestUtils.createApiClient(adminConfig);
    new SdkCatalogOperations(api).createCatalog(new CreateCatalog().name("atlas"));
    new SdkSchemaOperations(api)
        .createSchema(new CreateSchema().catalogName("atlas").name("facts"));
    createExternalTable(
        new TablesApi(api),
        "atlas",
        "facts",
        "private_orders",
        Files.createTempDirectory(testDirectoryRoot, "private-orders").toString());
    String table = "atlas.facts.private_orders";
    ObjectNode cls =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Mapped concept")
            .put("description", "A concept")
            .put("page_type", "CLASS")
            .put("state", "PUBLISHED");
    String className =
        json(postJsonOk(adminConfig, "/knowledge/pages", cls.toString())).path("name").asText();
    String scope = json(get(adminConfig, "/metastore_summary")).path("metastore_id").asText();
    String links = "/knowledge/" + className + "/asset-link-categories/DATA_MAPPING/asset-links";
    ObjectNode link =
        MAPPER
            .createObjectNode()
            .put("asset_type", "ASSET_TYPE_UC_TABLE")
            .put("asset_scope_id", scope)
            .put("asset_id", table);
    postJsonOk(adminConfig, links, link.toString());
    ObjectNode property =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Quartz mapped property")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", className)
            .put("column", "id")
            .put("state", "PUBLISHED");
    property
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", table);
    String name =
        json(postJsonOk(adminConfig, "/knowledge/pages", property.toString()))
            .path("name")
            .asText();
    assertReadableMappingAcrossReads(
        name, "Quartz mapped property", "ASSET_TYPE_UC_TABLE", table, "id");
    assertHiddenMappingAcrossReads(name, "Quartz mapped property");
    assertThat(json(get(analystConfig, links)).path("asset_links")).isEmpty();
    assertThat(linkTargets(json(get(adminConfig, links)))).contains(table);
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
    assertThat(turtleExport(adminConfig))
        .contains(name, className, table, "uc:mapsTo", "uc:mapsToColumn");
  }

  private void assertReadableMappingAcrossReads(
      String name, String query, String assetType, String assetId, String column) {
    var pages = pagesAcrossReads(adminConfig, name, query);
    var paths = List.of("get", "list");
    for (int i = 0; i < paths.size(); i++) {
      JsonNode page = pages.get(i);
      assertThat(page.path("data_mapping").path("asset_type").asText())
          .as(paths.get(i) + " mapping type")
          .isEqualTo(assetType);
      assertThat(page.path("data_mapping").path("asset_id").asText())
          .as(paths.get(i) + " mapping target")
          .isEqualTo(assetId);
      if (column == null) {
        assertThat(page.has("column")).as(paths.get(i) + " column").isFalse();
      } else {
        assertThat(page.path("column").asText()).as(paths.get(i) + " column").isEqualTo(column);
      }
    }
  }

  private void assertReadableReferencesAcrossReads(
      String name, String query, Map<String, String> references) {
    var pages = pagesAcrossReads(adminConfig, name, query);
    var paths = List.of("get", "list");
    for (int i = 0; i < paths.size(); i++) {
      JsonNode page = pages.get(i);
      String path = paths.get(i);
      references.forEach(
          (field, expected) ->
              assertThat(page.path(field).asText()).as(path + " " + field).isEqualTo(expected));
    }
  }

  /** Returns a page through the get and list routes, in that order. */
  private List<JsonNode> pagesAcrossReads(ServerConfig config, String name, String query) {
    JsonNode fetched = json(get(config, "/knowledge/" + name));
    JsonNode listed =
        StreamSupport.stream(
                json(get(config, "/knowledge/pages")).path("pages").spliterator(), false)
            .filter(page -> name.equals(page.path("name").asText()))
            .findFirst()
            .orElseThrow();
    return List.of(fetched, listed);
  }

  private void assertHiddenMappingAcrossReads(String name, String query) {
    for (JsonNode page : pagesAcrossReads(analystConfig, name, query)) {
      assertHiddenMapping(page);
    }
  }

  private static void assertHiddenMapping(JsonNode page) {
    assertThat(page.has("data_mapping")).isFalse();
    assertThat(page.has("column")).isFalse();
  }

  @Test
  @SneakyThrows
  void typed_reference_to_hidden_page_is_absent_from_reads() {
    ObjectNode cls =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Hidden concept")
            .put("description", "A hidden concept")
            .put("page_type", "CLASS")
            .put("state", "DRAFT");
    String className =
        json(postJsonOk(adminConfig, "/knowledge/pages", cls.toString())).path("name").asText();
    ObjectNode property =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Quartz typed property")
            .put("description", "Visible property description")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", className)
            .put("state", "PUBLISHED");
    String propertyName =
        json(postJsonOk(adminConfig, "/knowledge/pages", property.toString()))
            .path("name")
            .asText();
    JsonNode admin = json(get(adminConfig, "/knowledge/" + propertyName));
    assertThat(admin.path("applies_to").asText()).isEqualTo(className);
    assertReadableReferencesAcrossReads(
        propertyName, "Quartz typed property", Map.of("applies_to", className));
    for (JsonNode read : pagesAcrossReads(analystConfig, propertyName, "Quartz typed property")) {
      assertThat(read.path("page_type").asText()).isEqualTo("PROPERTY");
      assertThat(read.path("datatype").asText()).isEqualTo("STRING");
      assertThat(read.has("applies_to")).isFalse();
    }
    ObjectNode relation =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Quartz typed relation")
            .put("description", "Visible relationship description")
            .put("page_type", "RELATIONSHIP")
            .put("origin", className)
            .put("destination", className)
            .put("state", "PUBLISHED");
    String relationName =
        json(postJsonOk(adminConfig, "/knowledge/pages", relation.toString()))
            .path("name")
            .asText();
    JsonNode adminRelation = json(get(adminConfig, "/knowledge/" + relationName));
    assertThat(adminRelation.path("origin").asText()).isEqualTo(className);
    assertThat(adminRelation.path("destination").asText()).isEqualTo(className);
    assertReadableReferencesAcrossReads(
        relationName,
        "Quartz typed relation",
        Map.of("origin", className, "destination", className));
    for (JsonNode read : pagesAcrossReads(analystConfig, relationName, "Quartz typed relation")) {
      assertThat(read.has("origin")).isFalse();
      assertThat(read.has("destination")).isFalse();
    }
    String filter = "applies_to = \"" + className + "\"";
    assertThat(json(get(analystConfig, "/knowledge/pages?filter=" + enc(filter))).path("pages"))
        .isEmpty();
    ObjectNode visibleClass =
        cls.deepCopy()
            .put("display_name", "Visible concept")
            .put("description", "A visible concept")
            .put("state", "PUBLISHED");
    String visibleName =
        json(postJsonOk(adminConfig, "/knowledge/pages", visibleClass.toString()))
            .path("name")
            .asText();
    ObjectNode hiddenOrigin =
        relation
            .deepCopy()
            .put("display_name", "Hidden origin relation")
            .put("origin", className)
            .put("destination", visibleName);
    String hiddenOriginName =
        json(postJsonOk(adminConfig, "/knowledge/pages", hiddenOrigin.toString()))
            .path("name")
            .asText();
    ObjectNode hiddenDestination =
        relation
            .deepCopy()
            .put("display_name", "Hidden destination relation")
            .put("origin", visibleName)
            .put("destination", className);
    String hiddenDestinationName =
        json(postJsonOk(adminConfig, "/knowledge/pages", hiddenDestination.toString()))
            .path("name")
            .asText();
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
    assertThat(turtleExport(adminConfig))
        .contains(
            className,
            propertyName,
            relationName,
            hiddenOriginName,
            hiddenDestinationName,
            "rdfs:domain",
            "rdfs:range");
  }

  @Test
  @SneakyThrows
  void draft_page_hidden_from_non_owner() {
    Pages pages = createPages();
    HttpResponse<String> draft = get(analystConfig, pagePath(pages.draft()));
    HttpResponse<String> missing = get(analystConfig, pagePath(UUID.randomUUID().toString()));
    assertThat(draft.statusCode()).isEqualTo(404);
    // A hidden draft reads exactly like a missing page, apart from its id.
    assertThat(MAPPER.readTree(draft.body()).path("message").asText())
        .isEqualTo("Page not found: pages/" + pages.draft());
    assertThat(MAPPER.readTree(draft.body()).path("error_code").asText())
        .isEqualTo(MAPPER.readTree(missing.body()).path("error_code").asText());
    assertThat(get(analystConfig, linksPath(pages.draft())).statusCode()).isEqualTo(404);
    assertThat(listedPages(analystConfig))
        .doesNotContain("pages/" + pages.draft())
        .contains("pages/" + pages.published());
    // Controls: the analyst reads the published page; the admin, who owns the draft, reads it.
    assertThat(get(analystConfig, pagePath(pages.published())).statusCode()).isEqualTo(200);
    assertThat(get(adminConfig, pagePath(pages.draft())).statusCode()).isEqualTo(200);
    assertThat(listedPages(adminConfig)).contains("pages/" + pages.draft());

    // A non-admin owner reads their own draft; the analyst still can't.
    createTestUser(PAGE_OWNER, "Page owner");
    patchJson(
        adminConfig,
        pagePath(pages.draft()) + "?update_mask=owner_ids",
        "{\"owner_ids\":[\"" + PAGE_OWNER + "\"]}");
    ServerConfig owner = createTestUserServerConfig(PAGE_OWNER);
    JsonNode owned = json(get(owner, pagePath(pages.draft())));
    assertThat(owned.path("owner_ids").get(0).asText()).isEqualTo(PAGE_OWNER);
    assertThat(listedPages(owner)).contains("pages/" + pages.draft());
    assertThat(get(owner, linksPath(pages.draft())).statusCode()).isEqualTo(200);
    assertThat(get(analystConfig, pagePath(pages.draft())).statusCode()).isEqualTo(404);
    assertThat(listedPages(analystConfig)).doesNotContain("pages/" + pages.draft());

    // In a draft domain even the owner's draft is hidden: for them the domain doesn't exist.
    String financeDraft = createPage("domains/finance", "Quartz finance draft", "DRAFT", null);
    patchJson(
        adminConfig,
        pagePath(financeDraft) + "?update_mask=owner_ids",
        "{\"owner_ids\":[\"" + PAGE_OWNER + "\"]}");
    assertThat(get(owner, pagePath(financeDraft)).statusCode()).isEqualTo(404);
    assertThat(listedPages(owner)).doesNotContain("pages/" + financeDraft);
    assertThat(get(adminConfig, pagePath(financeDraft)).statusCode()).isEqualTo(200);
  }

  @Test
  @SneakyThrows
  void page_link_to_unreadable_table_hidden() {
    Pages pages = createPages();
    String refundsLink = createLink(pages.tables(), "ASSET_TYPE_UC_TABLE", REFUNDS);
    createLink(pages.published(), "ASSET_TYPE_UC_TABLE", REFUNDS);
    List<String> analystLinks = linkTargets(json(get(analystConfig, linksPath(pages.tables()))));
    assertThat(analystLinks).contains(ORDERS).doesNotContain(REFUNDS);
    HttpResponse<String> hiddenLink =
        get(analystConfig, linksPath(pages.tables()) + "/" + refundsLink);
    HttpResponse<String> missingLink =
        get(analystConfig, linksPath(pages.tables()) + "/" + UUID.randomUUID());
    assertThat(hiddenLink.statusCode()).isEqualTo(404);
    for (String field : List.of("error_code", "message")) {
      assertThat(MAPPER.readTree(hiddenLink.body()).path(field))
          .isEqualTo(MAPPER.readTree(missingLink.body()).path(field));
    }
    String ordersLink = linkIdOf(json(get(adminConfig, linksPath(pages.tables()))), ORDERS);
    assertThat(get(analystConfig, linksPath(pages.tables()) + "/" + ordersLink).statusCode())
        .isEqualTo(200);
    assertThat(get(analystConfig, pagePath(pages.tables())).statusCode()).isEqualTo(200);
    assertThat(linkTargets(json(get(adminConfig, linksPath(pages.tables())))))
        .contains(ORDERS, REFUNDS);
    assertThat(get(adminConfig, linksPath(pages.tables()) + "/" + refundsLink).statusCode())
        .isEqualTo(200);
    assertThat(search(analystConfig, "refunds", null, null, null).statusCode()).isIn(404, 405);
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
  }

  /** The score of the page's result in a search response. */
  @Test
  @SneakyThrows
  void link_to_unreadable_page_hidden() {
    Pages pages = createPages();
    String path = linksPath(pages.linking());
    List<String> analystLinks = linkTargets(json(get(analystConfig, path)));
    assertThat(analystLinks).doesNotContain(pages.draft()).contains(pages.tables());
    String draftLink = linkIdOf(json(get(adminConfig, path)), pages.draft());
    assertThat(get(analystConfig, path + "/" + draftLink).statusCode()).isEqualTo(404);
    assertThat(linkTargets(json(get(adminConfig, path)))).contains(pages.draft(), pages.tables());
    assertThat(get(adminConfig, path + "/" + draftLink).statusCode()).isEqualTo(200);
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
    assertThat(turtleExport(adminConfig))
        .contains("pages/" + pages.draft(), "pages/" + pages.tables());
  }

  @Test
  @SneakyThrows
  void published_page_in_draft_domain_hidden() {
    Pages pages = createPages();
    String hidden = "pages/" + pages.hidden();
    String visible = "pages/" + pages.published();
    assertThat(get(analystConfig, pagePath(pages.hidden())).statusCode()).isEqualTo(404);
    assertThat(listedPages(analystConfig)).doesNotContain(hidden).contains(visible);
    assertThat(get(adminConfig, pagePath(pages.hidden())).statusCode()).isEqualTo(200);
    assertThat(listedPages(adminConfig)).contains(hidden, visible);
    assertThat(search(analystConfig, "quartz", null, null, null).statusCode()).isIn(404, 405);
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
    assertThat(turtleExport(adminConfig)).contains(hidden, visible);
  }

  @Test
  void page_type_filter_preserves_page_reads_and_admin_export() {
    for (String tag : List.of("q28-visible", "q28-hidden")) {
      ObjectNode domain = MAPPER.createObjectNode().put("tag_key", tag);
      if (tag.equals("q28-hidden")) domain.put("draft", true);
      postJsonOk(adminConfig, "/domains?domain_id=" + tag, domain.toString());
    }
    ObjectNode page =
        MAPPER
            .createObjectNode()
            .put("page_type", "CLASS")
            .put("state", "PUBLISHED")
            .put("description", "A visible concept")
            .put("domain", "domains/q28-visible")
            .put("display_name", "Quartz visible class");
    String visible =
        json(postJsonOk(adminConfig, "/knowledge/pages", page.toString())).path("name").asText();
    page.put("domain", "domains/q28-hidden").put("display_name", "Quartz hidden class");
    String hidden =
        json(postJsonOk(adminConfig, "/knowledge/pages", page.toString())).path("name").asText();
    String filter = "page_type = \"CLASS\"";
    JsonNode analyst = json(get(analystConfig, "/knowledge/pages?filter=" + enc(filter)));
    JsonNode admin = json(get(adminConfig, "/knowledge/pages?filter=" + enc(filter)));
    assertThat(names(analyst, "pages")).contains(visible).doesNotContain(hidden);
    assertThat(names(admin, "pages")).contains(visible, hidden);
    assertThat(search(analystConfig, "Quartz", filter, 50, null).statusCode()).isIn(404, 405);
    assertThat(
            get(analystConfig, "/knowledge/export?format=TURTLE&filter=" + enc(filter))
                .statusCode())
        .isEqualTo(403);
    assertThat(turtleExport(adminConfig, filter))
        .contains(visible, hidden)
        .doesNotContain("a skos:ConceptScheme, uc:Domain");
  }

  @Test
  @SneakyThrows
  void page_type_and_link_reads_respect_partly_readable_pages() {
    ApiClient api = TestUtils.createApiClient(adminConfig);
    new SdkCatalogOperations(api).createCatalog(new CreateCatalog().name("q28scope"));
    new SdkSchemaOperations(api)
        .createSchema(new CreateSchema().catalogName("q28scope").name("facts"));
    TablesApi tables = new TablesApi(api);
    for (String table : List.of("visible_orders", "hidden_orders")) {
      createExternalTable(
          tables,
          "q28scope",
          "facts",
          table,
          Files.createTempDirectory(testDirectoryRoot, table).toString());
    }
    String visibleTable = "q28scope.facts.visible_orders";
    String hiddenTable = "q28scope.facts.hidden_orders";
    grantPermissions(ANALYST, SecurableType.CATALOG, "q28scope", Privileges.USE_CATALOG);
    grantPermissions(ANALYST, SecurableType.SCHEMA, "q28scope.facts", Privileges.USE_SCHEMA);
    grantPermissions(ANALYST, SecurableType.TABLE, visibleTable, Privileges.SELECT);
    postJsonOk(adminConfig, "/domains?domain_id=q28-scope", "{\"tag_key\":\"q28-scope\"}");
    ObjectNode page =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/q28-scope")
            .put("display_name", "Quartz scoped class")
            .put("description", "A scoped class")
            .put("page_type", "CLASS")
            .put("state", "PUBLISHED");
    String name =
        json(postJsonOk(adminConfig, "/knowledge/pages", page.toString())).path("name").asText();
    String scope = json(get(adminConfig, "/metastore_summary")).path("metastore_id").asText();
    String linkPath = "/knowledge/" + name + "/asset-link-categories/DATA_MAPPING/asset-links";
    for (String target : List.of(visibleTable, hiddenTable)) {
      ObjectNode link =
          MAPPER
              .createObjectNode()
              .put("asset_type", "ASSET_TYPE_UC_TABLE")
              .put("asset_scope_id", scope)
              .put("asset_id", target);
      postJsonOk(adminConfig, linkPath, link.toString());
    }
    assertThat(linkTargets(json(get(analystConfig, linkPath))))
        .contains(visibleTable)
        .doesNotContain(hiddenTable);
    assertThat(linkTargets(json(get(adminConfig, linkPath)))).contains(visibleTable, hiddenTable);
    String filter = "page_type = \"CLASS\"";
    assertThat(names(json(get(analystConfig, "/knowledge/pages?filter=" + enc(filter))), "pages"))
        .contains(name);
    assertThat(search(analystConfig, "Quartz", filter, 50, null).statusCode()).isIn(404, 405);
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
  }

  /** Creates the page fixtures as the admin. */
  private Pages createPages() {
    String published = createPage("domains/marketing", "Quartz published", "PUBLISHED", null);
    String draft = createPage("domains/marketing", "Quartz draft", "DRAFT", null);
    String tables =
        createPage(
            "domains/marketing",
            "Quartz tables",
            "PUBLISHED",
            "Orders less refunds, from acme.sales.refunds.");
    createLink(tables, "ASSET_TYPE_UC_TABLE", ORDERS);
    String linking = createPage("domains/marketing", "Quartz links", "PUBLISHED", null);
    createLink(linking, "ASSET_TYPE_ACCOUNT_PAGE", draft);
    createLink(linking, "ASSET_TYPE_ACCOUNT_PAGE", tables);
    String hidden = createPage("domains/finance", "Quartz finance", "PUBLISHED", null);
    return new Pages(published, draft, tables, linking, hidden);
  }

  private String createPage(String domain, String displayName, String state, String body) {
    ObjectNode page =
        MAPPER
            .createObjectNode()
            .put("domain", domain)
            .put("display_name", displayName)
            .put("state", state);
    if (body != null) {
      page.put("body", body);
    }
    JsonNode created = json(postJsonOk(adminConfig, "/knowledge/pages", page.toString()));
    return created.path("name").asText().substring("pages/".length());
  }

  /** Adds a related-asset link to the page as the admin, and returns the link's id. */
  private String createLink(String pageId, String assetType, String target) {
    String scope = json(get(adminConfig, "/metastore_summary")).path("metastore_id").asText();
    ObjectNode link =
        MAPPER
            .createObjectNode()
            .put("asset_type", assetType)
            .put("asset_scope_id", scope)
            .put("asset_id", target);
    String name =
        json(postJsonOk(adminConfig, linksPath(pageId), link.toString())).path("name").asText();
    return name.substring(name.lastIndexOf('/') + 1);
  }

  private static String pagePath(String pageId) {
    return "/knowledge/pages/" + pageId;
  }

  private static String linksPath(String pageId) {
    return pagePath(pageId) + "/asset-link-categories/" + RELATED + "/asset-links";
  }

  @SneakyThrows
  private void patchJson(ServerConfig config, String path, String json) {
    HttpResponse<String> response =
        TestUtils.sendRaw(config, "PATCH", API + path, Optional.of(json));
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
  }

  /** The names of the pages the caller lists. */
  private List<String> listedPages(ServerConfig config) {
    List<String> names = new ArrayList<>();
    json(get(config, "/knowledge/pages?page_size=100"))
        .path("pages")
        .forEach(page -> names.add(page.path("name").asText()));
    return names;
  }

  /** The names of the pages in a search response. */
  private static List<String> linkTargets(JsonNode body) {
    List<String> targets = new ArrayList<>();
    body.path("asset_links").forEach(link -> targets.add(link.path("asset_id").asText()));
    return targets;
  }

  /** The id of the link whose target is {@code target}, from a link list. */
  private static String linkIdOf(JsonNode body, String target) {
    for (JsonNode link : body.path("asset_links")) {
      if (target.equals(link.path("asset_id").asText())) {
        String name = link.path("name").asText();
        return name.substring(name.lastIndexOf('/') + 1);
      }
    }
    return fail("no link to " + target);
  }

  /** The record and link lines of the caller's whole export, following its page tokens. */

  /** The caller's export, one list of record and link lines per export page. */

  /** One export response's lines, the end line included. */

  // Export gating

  @Test
  @SneakyThrows
  void turtle_omits_dropped_typed_page_links() {
    String classSource = typedLinkPage("Class source", "CLASS", "PUBLISHED", null);
    String classVisible = typedLinkPage("Class visible", "CLASS", "PUBLISHED", null);
    String classHidden = typedLinkPage("Class hidden", "CLASS", "DRAFT", null);
    String classDropped = typedLinkPage("Class dropped", "CLASS", "PUBLISHED", null);
    String relSource = typedLinkPage("Relation source", "RELATIONSHIP", "PUBLISHED", classVisible);
    String relVisible =
        typedLinkPage("Relation visible", "RELATIONSHIP", "PUBLISHED", classVisible);
    String relHidden = typedLinkPage("Relation hidden", "RELATIONSHIP", "DRAFT", classVisible);
    String relDropped =
        typedLinkPage("Relation dropped", "RELATIONSHIP", "PUBLISHED", classVisible);
    for (String target : List.of(classVisible, classHidden, classDropped)) {
      typedPageLink(classSource, "CHILD_OF", target);
    }
    for (String target : List.of(relVisible, relHidden, relDropped)) {
      typedPageLink(relSource, "CHILD_RELATIONSHIP_OF", target);
    }
    for (String target : List.of(classDropped, relDropped)) {
      HttpResponse<String> deleted =
          TestUtils.sendRaw(adminConfig, "DELETE", API + "/knowledge/" + target, Optional.empty());
      assertThat(deleted.statusCode()).as(deleted.body()).isEqualTo(200);
    }
    String classLinks = "/knowledge/" + classSource + "/asset-link-categories/CHILD_OF/asset-links";
    String relLinks =
        "/knowledge/" + relSource + "/asset-link-categories/CHILD_RELATIONSHIP_OF/asset-links";
    assertThat(linkTargets(json(get(analystConfig, classLinks))))
        .contains(classVisible.substring("pages/".length()))
        .doesNotContain(
            classHidden.substring("pages/".length()), classDropped.substring("pages/".length()));
    assertThat(linkTargets(json(get(analystConfig, relLinks))))
        .contains(relVisible.substring("pages/".length()))
        .doesNotContain(
            relHidden.substring("pages/".length()), relDropped.substring("pages/".length()));
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
    String base =
        "urn:unitycatalog:"
            + json(get(adminConfig, "/metastore_summary")).path("metastore_id").asText()
            + ":";
    String admin = turtleExport(adminConfig);
    assertTypedLink(admin, base, classSource, "rdfs:subClassOf", classVisible, "ChildOf");
    assertTypedLink(admin, base, classSource, "rdfs:subClassOf", classHidden, "ChildOf");
    assertTypedLink(
        admin, base, relSource, "rdfs:subPropertyOf", relVisible, "ChildRelationshipOf");
    assertTypedLink(admin, base, relSource, "rdfs:subPropertyOf", relHidden, "ChildRelationshipOf");
    assertThat(admin).doesNotContain(classDropped, relDropped, "Class dropped", "Relation dropped");
  }

  private String typedLinkPage(String label, String type, String state, String className) {
    ObjectNode page =
        MAPPER
            .createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", label)
            .put("description", "A typed test page")
            .put("page_type", type)
            .put("state", state);
    if (className != null) page.put("origin", className).put("destination", className);
    return json(postJsonOk(adminConfig, "/knowledge/pages", page.toString())).path("name").asText();
  }

  private void typedPageLink(String source, String category, String target) {
    String scope = json(get(adminConfig, "/metastore_summary")).path("metastore_id").asText();
    ObjectNode link =
        MAPPER
            .createObjectNode()
            .put("asset_type", "ASSET_TYPE_ACCOUNT_PAGE")
            .put("asset_scope_id", scope)
            .put("asset_id", target.substring("pages/".length()));
    postJsonOk(
        adminConfig,
        "/knowledge/" + source + "/asset-link-categories/" + category + "/asset-links",
        link.toString());
  }

  private static void assertTypedLink(
      String turtle, String base, String source, String predicate, String target, String category) {
    String subject = "<" + base + source + ">";
    String object = "<" + base + target + ">";
    assertThat(turtle)
        .contains(subject + " " + predicate + " " + object + " .")
        .contains(subject + " uc:assetLink [ uc:asset " + object + " ; uc:category uc:" + category);
  }

  @Test
  void turtle_export_is_admin_only_and_excludes_sync_records() {
    Pages pages = createPages();
    createLink(pages.tables(), "ASSET_TYPE_UC_TABLE", REFUNDS);
    String refundsId = json(get(adminConfig, "/tables/" + REFUNDS)).path("table_id").asText();
    assertThat(refundsId).isNotEmpty();
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
    String admin = turtleExport(adminConfig);
    assertThat(admin)
        .contains(
            ORDERS,
            "tables/" + refundsId,
            "pages/" + pages.draft(),
            "pages/" + pages.hidden(),
            "domains/finance")
        .doesNotContain(AOV, JOIN, "a uc:Snippet", "a uc:KnowledgeSource", "sources/" + sourceId);
    assertThat(turtleExport(adminConfig, "domain = \"domains/finance\""))
        .contains("domains/finance", "pages/" + pages.hidden())
        .doesNotContain("pages/" + pages.published());
  }

  private String turtleExport(ServerConfig config) {
    return turtleExport(config, null);
  }

  private String turtleExport(ServerConfig config, String filter) {
    StringBuilder body = new StringBuilder();
    String token = null;
    int pages = 0;
    do {
      String query =
          "?format=TURTLE"
              + (filter == null ? "" : "&filter=" + enc(filter))
              + (token == null ? "" : "&page_token=" + enc(token));
      HttpResponse<String> response = get(config, "/knowledge/export" + query);
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      body.append(response.body());
      var match =
          java.util.regex.Pattern.compile("uc:nextPageToken \\\"([^\\\"]+)\\\"")
              .matcher(response.body());
      token = match.find() ? match.group(1) : null;
      pages++;
    } while (token != null && pages < 100);
    assertThat(token).isNull();
    return body.toString();
  }

  @Test
  @SneakyThrows
  void non_admin_page_reads_stay_filtered_and_admin_export_omits_snippets() {
    Pages pages = createPages();
    createLink(pages.tables(), "ASSET_TYPE_UC_TABLE", REFUNDS);
    assertThat(listedPages(analystConfig))
        .contains("pages/" + pages.published(), "pages/" + pages.tables())
        .doesNotContain("pages/" + pages.draft());
    assertThat(linkTargets(json(get(analystConfig, linksPath(pages.tables())))))
        .contains(ORDERS)
        .doesNotContain(REFUNDS);
    assertThat(listedPages(adminConfig)).contains("pages/" + pages.draft());
    assertThat(linkTargets(json(get(adminConfig, linksPath(pages.tables())))))
        .contains(ORDERS, REFUNDS);
    assertThat(get(analystConfig, "/knowledge/snippets").statusCode()).isEqualTo(403);
    assertThat(get(analystConfig, "/knowledge/sources").statusCode()).isEqualTo(403);
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
    assertThat(turtleExport(adminConfig))
        .doesNotContain("a uc:Snippet", "a uc:KnowledgeSource", AOV, JOIN);
  }

  @Test
  @SneakyThrows
  void export_is_admin_only_and_admin_sees_draft_domain() {
    Pages pages = createPages();
    String hidden = "pages/" + pages.hidden();
    assertThat(get(analystConfig, "/knowledge/export?format=TURTLE").statusCode()).isEqualTo(403);
    assertThat(
            get(
                    analystConfig,
                    "/knowledge/export?format=TURTLE&filter=" + enc("domain = \"domains/finance\""))
                .statusCode())
        .isEqualTo(403);
    assertThat(turtleExport(adminConfig)).contains("domains/finance", hidden);
    assertThat(turtleExport(adminConfig, "domain = \"domains/finance\""))
        .contains("domains/finance", hidden)
        .doesNotContain("domains/marketing");
  }

  /** R22B-04: every line of the analyst's export equals the analyst's get of the same record. */

  /**
   * R22B-02: with policy refresh on and the default 1s minimum probe interval, all of a request's
   * policy checks, the admin check included, share one policy reload. Scanning past 30 hidden
   * snippets in pages of 3 takes at least 10 denying batches in one request; each used to wait out
   * the interval. A request waits at most once, about 1s, so requests average about 1s. With a
   * second wait, from the admin check or a read check, the average is about 2s.
   */

  /** Creates a source as the admin and hands it to {@code owner}, as an owner change would. */

  /** As above, in {@code domain} when it is not null. */

  /** The names of the records with the given line key, or of every record line for null. */
  private static List<String> names(JsonNode body, String field) {
    List<String> names = new ArrayList<>();
    body.path(field).forEach(record -> names.add(record.path("name").asText()));
    return names;
  }
}
