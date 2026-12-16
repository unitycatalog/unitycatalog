package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.api.TagsApi;
import io.unitycatalog.client.model.CreateTag;
import io.unitycatalog.server.auth.AllowingAuthorizer;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository.AssetKey;
import io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository.Kind;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the Turtle export over pages, domains and page asset links. The finance domain is bound to
 * a free-form tag assigned to schema {@code kp.s}; marketing has no asset assigned.
 */
public class KnowledgeExportTest extends SnippetTestBase {
  private static final String API = "/api/2.1/unity-catalog";
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String FINANCE = "domains/finance";
  private static final String MARKETING = "domains/marketing";
  private final HttpClient http = HttpClient.newHttpClient();

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.KNOWLEDGE_EXPORT_PAGE_SIZE.getKey(), "100");
  }

  @BeforeEach
  @Override
  @SneakyThrows
  public void setUp() {
    super.setUp();
    freeFormDomain("finance");
    freeFormDomain("marketing");
    ApiClient client = TestUtils.createApiClient(serverConfig);
    new TagsApi(client).setSchemaTag("kp.s", "finance", new CreateTag());
  }

  @Test
  @SneakyThrows
  public void turtle_has_prefixes_and_end_statement() {
    merge(1, item("slice-0", "Private snippet content"));
    createPage("Visible page", "PUBLISHED", "Body");
    HttpResponse<String> response = exportResponse("format=TURTLE");
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(response.headers().firstValue("Content-Type"))
        .hasValueSatisfying(type -> assertThat(type).startsWith("text/turtle"));
    assertThat(response.body())
        .contains(
            "@prefix skos:",
            "@prefix dcterms:",
            "@prefix dcat:",
            "@prefix xsd:",
            "@prefix uc:",
            "Visible page")
        .doesNotContain("a uc:Snippet", "a uc:KnowledgeSource", "Private snippet content")
        .endsWith("[] a uc:ExportPage .\n");
  }

  @Test
  @SneakyThrows
  public void turtle_emitted_vocabulary_is_defined() {
    String page = pageId(createPage("Vocabulary page", "PUBLISHED", "Body"));
    createLink(page, "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", ORDERS);
    createLink(page, "SOURCE", "ASSET_TYPE_EXTERNAL_URL", WIKI);
    String turtle = exportResponse("format=TURTLE").body();
    Path root = Path.of("").toAbsolutePath();
    while (root != null && !Files.isRegularFile(root.resolve("api/knowledge-vocabulary.ttl"))) {
      root = root.getParent();
    }
    assertThat(root).isNotNull();
    String vocabulary = Files.readString(root.resolve("api/knowledge-vocabulary.ttl"));
    var emitted = java.util.regex.Pattern.compile("\\buc:([A-Za-z][A-Za-z0-9]*)").matcher(turtle);
    Set<String> terms = new HashSet<>();
    while (emitted.find()) terms.add(emitted.group(1));
    var defined =
        java.util.regex.Pattern.compile("(?m)^uc:([A-Za-z][A-Za-z0-9]*)\\s+a\\s+")
            .matcher(vocabulary);
    Set<String> definitions = new HashSet<>();
    while (defined.find()) definitions.add(defined.group(1));
    assertThat(terms).isNotEmpty().isSubsetOf(definitions);
  }

  @Test
  @SneakyThrows
  public void turtle_uses_stable_iris_and_escapes_literals() {
    String page =
        createPage("Escaping", "PUBLISHED", "A \"quote\", a backslash \\\\,\nand a newline");
    createLink(pageId(page), "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", ORDERS);
    String metastore =
        JSON.readTree(send("GET", "/metastore_summary", null).body()).path("metastore_id").asText();
    String body = exportResponse("format=TURTLE").body();
    String base = "urn:unitycatalog:" + metastore + ":";
    assertThat(body).contains("<" + base + page + ">", "<" + base + "tables/" + ordersId + ">");
    assertThat(body).contains("rdfs:label \"kp.s.orders\"", "uc:fullName \"kp.s.orders\"");
    assertThat(body).contains("A \\\"quote\\\", a backslash");
  }

  @Test
  @SneakyThrows
  public void turtle_escapes_control_characters() {
    createPage("Controls", "PUBLISHED", "start" + (char) 1 + "\t\rfinish");
    HttpResponse<String> response = exportResponse("format=TURTLE");
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(response.body()).contains("start\\u0001\\t\\rfinish");
  }

  @Test
  public void turtle_page_uses_consistent_asset_identity_during_rename() {
    String pageId = pageId(createPage("Rename snapshot", "PUBLISHED", "Body"));
    createLink(pageId, "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", ORDERS);
    var factory = hibernateConfigurator.getSessionFactory();
    var repositories =
        new Repositories(
            factory, new ServerProperties(serverProperties), mock(CloudCredentialVendor.class));
    UUID originalId = UUID.fromString(ordersId);
    AtomicBoolean renamed = new AtomicBoolean();
    var context =
        com.linecorp.armeria.server.ServiceRequestContext.of(
            com.linecorp.armeria.common.HttpRequest.of(
                com.linecorp.armeria.common.HttpMethod.GET, "/"));
    context.setAttr(io.unitycatalog.server.utils.IdentityUtils.METASTORE_ADMIN_ATTR, true);
    io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository.ExportPage page;
    try (var ignored = context.push()) {
      page =
          repositories
              .getKnowledgeExportRepository()
              .page(
                  Map.of("page_type", "DEFAULT"),
                  100,
                  Optional.empty(),
                  (session, kind, ids) -> {
                    if (kind == Kind.PAGE && renamed.compareAndSet(false, true)) {
                      try (var writer = openSession()) {
                        var transaction = writer.beginTransaction();
                        writer.find(TableInfoDAO.class, originalId).setName("orders_renamed");
                        transaction.commit();
                      }
                    }
                    return Set.copyOf(ids);
                  },
                  new KnowledgeReadFilter(
                      new AllowingAuthorizer(),
                      repositories,
                      new ServerProperties(serverProperties)),
                  true);
    }
    assertThat(renamed).isTrue();
    assertThat(
            page.lines().stream()
                .map(line -> line.value())
                .filter(io.unitycatalog.server.model.PageAssetLink.class::isInstance)
                .map(io.unitycatalog.server.model.PageAssetLink.class::cast)
                .map(io.unitycatalog.server.model.PageAssetLink::getAssetId))
        .contains(ORDERS);
    AssetKey original = new AssetKey("ASSET_TYPE_UC_TABLE", ORDERS);
    assertThat(page.assets()).containsKey(original);
    assertThat(page.assets().get(original).id()).isEqualTo(originalId);
  }

  @Test
  @SneakyThrows
  public void turtle_origins_and_states_are_named_individuals() {
    createPage("Draft page", "DRAFT", "Draft");
    createPage("Published page", "PUBLISHED", "Published");
    HttpResponse<String> response = exportResponse("format=TURTLE");
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(response.body()).contains("uc:state uc:DraftState", "uc:state uc:Published");
  }

  @Test
  @SneakyThrows
  public void turtle_preserves_external_iri_unicode() {
    String page = pageId(createPage("Unicode source", "PUBLISHED", "Body"));
    String url = "https://wiki.example.com/café";
    createLink(page, "SOURCE", "ASSET_TYPE_EXTERNAL_URL", url);
    HttpResponse<String> response = exportResponse("format=TURTLE");
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(response.body()).contains("dcterms:source <" + url + ">");
  }

  @Test
  @SneakyThrows
  public void turtle_domain_filter_keeps_only_matching_records() {
    String finance = createPage("Finance page", "PUBLISHED", "Finance", FINANCE);
    String marketing = createPage("Marketing page", "PUBLISHED", "Other", MARKETING);
    HttpResponse<String> response =
        exportResponse("format=TURTLE&filter=" + enc(domainFilter(FINANCE)));
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    assertThat(response.body()).contains(finance).doesNotContain(marketing, "Marketing page");
    HttpResponse<String> missing =
        exportResponse("format=TURTLE&filter=" + enc(domainFilter("domains/missing")));
    assertThat(missing.statusCode()).as(missing.body()).isEqualTo(200);
    assertThat(missing.body())
        .doesNotContain("a uc:Page", "uc:Domain")
        .endsWith("[] a uc:ExportPage .\n");
  }

  @Test
  @SneakyThrows
  public void turtle_page_links_preserve_scope_and_category() {
    String page = pageId(createPage("Net revenue", "PUBLISHED", "Body"));
    String link = createLink(page, "RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", ORDERS);
    try (var writer = openSession()) {
      var tx = writer.beginTransaction();
      var row =
          writer.find(
              io.unitycatalog.server.persist.dao.PageAssetLinkDAO.class,
              UUID.fromString(link.substring(link.lastIndexOf('/') + 1)));
      row.setCreateTime(java.util.Date.from(java.time.Instant.parse("2001-01-01T00:00:00Z")));
      tx.commit();
    }
    String targetPage = pageId(createPage("Related page", "PUBLISHED", "Related body"));
    createLink(page, "RELATED_ASSETS", "ASSET_TYPE_ACCOUNT_PAGE", targetPage);
    createLink(page, "SOURCE", "ASSET_TYPE_EXTERNAL_URL", WIKI);
    String metastore =
        JSON.readTree(send("GET", "/metastore_summary", null).body()).path("metastore_id").asText();
    String body = exportResponse("format=TURTLE").body();
    assertThat(body)
        .contains("rdfs:seeAlso", "uc:assetLink", "uc:category uc:RelatedAssets")
        .contains("uc:assetType uc:UcTable", "uc:assetType uc:AccountPage")
        .contains("uc:assetType uc:ExternalUrl", "uc:category uc:SourceLink")
        .contains("uc:assetScopeId \"" + metastore + "\"")
        .doesNotContain(link.substring(link.lastIndexOf('/') + 1));
    String linkTime = get(link).path("create_time").asText();
    assertThat(linkTime).startsWith("2001-01-01T00:00:00");
    assertThat(body).doesNotContain(linkTime);
    var blank =
        java.util.regex.Pattern.compile(
                "uc:assetLink \\[([^\\]]*uc:assetType uc:UcTable[^\\]]*)\\]")
            .matcher(body);
    assertThat(blank.find()).isTrue();
    assertThat(blank.group(1)).doesNotContain("dcterms:created", linkTime);
  }

  @Test
  @SneakyThrows
  public void unsupported_formats_are_400() {
    for (String format : List.of("XML", "jsonl")) {
      HttpResponse<String> response = exportResponse("format=" + format);
      assertThat(response.statusCode()).as(format).isEqualTo(400);
      assertThat(JSON.readTree(response.body()).path("error_code").asText())
          .isEqualTo("INVALID_ARGUMENT");
    }
    assertThat(exportResponse("format=JSONL").statusCode()).isEqualTo(400);
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  private static String domainFilter(String domain) {
    return "domain = \"" + domain + "\"";
  }

  private static String enc(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8);
  }

  @SneakyThrows
  private HttpResponse<String> exportResponse(String query) {
    return send("GET", "/knowledge/export" + (query == null ? "" : "?" + query), null);
  }

  /** Lines of an NDJSON body, each parsed; the body must end with a newline. */

  /** The names of the domain, source, snippet and page lines, in order. */

  /** The index of the line that holds the named object under the given key. */

  /** The get response of a record, by its name, through the same path a client would use. */
  @SneakyThrows
  private JsonNode get(String name) {
    String path = name.startsWith("domains/") ? "/" + name : "/knowledge/" + name;
    HttpResponse<String> response = send("GET", path, null);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return JSON.readTree(response.body());
  }

  @SneakyThrows
  private HttpResponse<String> send(String method, String path, String body) {
    HttpRequest request =
        HttpRequest.newBuilder(URI.create(serverConfig.getServerUrl() + API + path))
            .header("Content-Type", "application/json")
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body))
            .build();
    return http.send(request, HttpResponse.BodyHandlers.ofString());
  }

  @SneakyThrows
  private void freeFormDomain(String key) {
    HttpResponse<String> domain =
        send("POST", "/domains?domain_id=" + key, "{\"tag_key\":\"" + key + "\"}");
    assertThat(domain.statusCode()).as(domain.body()).isEqualTo(200);
  }

  /** A source in the domain, or with none when domain is null. Returns its name. */

  /** A METRIC_DEFINITION item that links one table as RELATED_ASSETS. */

  /** Creates a page in the finance domain, or in the given domain. Returns its name. */
  @SneakyThrows
  private String createPage(String name, String state, String body) {
    return createPage(name, state, body, FINANCE);
  }

  @SneakyThrows
  private String createPage(String name, String state, String body, String domain) {
    ObjectNode page =
        MAPPER
            .createObjectNode()
            .put("domain", domain)
            .put("display_name", name)
            .put("body", body)
            .put("state", state);
    HttpResponse<String> response = send("POST", "/knowledge/pages", page.toString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return JSON.readTree(response.body()).get("name").asText();
  }

  private static String pageId(String pageName) {
    return pageName.substring("pages/".length());
  }

  /** Creates a link on the page and returns the link's name. */
  @SneakyThrows
  private String createLink(String pageId, String category, String assetType, String assetId) {
    String scope =
        JSON.readTree(send("GET", "/metastore_summary", null).body()).get("metastore_id").asText();
    ObjectNode link =
        MAPPER
            .createObjectNode()
            .put("asset_type", assetType)
            .put("asset_scope_id", scope)
            .put("asset_id", assetId);
    HttpResponse<String> response =
        send(
            "POST",
            "/knowledge/pages/" + pageId + "/asset-link-categories/" + category + "/asset-links",
            link.toString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return JSON.readTree(response.body()).get("name").asText();
  }
}
