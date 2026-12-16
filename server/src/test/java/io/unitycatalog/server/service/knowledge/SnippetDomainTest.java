package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.api.KnowledgeSourcesApi;
import io.unitycatalog.client.api.TagsApi;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTag;
import io.unitycatalog.client.model.KnowledgeSource;
import io.unitycatalog.client.model.ListSnippetsResponse;
import io.unitycatalog.client.model.MergeOutcome;
import io.unitycatalog.client.model.MergeResult;
import io.unitycatalog.client.model.Snippet;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Domain behavior of snippets, using free-form domain keys and direct tag assignments. */
public class SnippetDomainTest extends SnippetTestBase {
  private static final String API = "/api/2.1/unity-catalog";
  private static final String SALES_ORDERS = "kp.sales.orders";
  private static final String CUSTOMERS = "kp.sales.customers";
  private static final String SHIPMENTS = "kp.ops.shipments";
  private static final String TABLE = "ASSET_TYPE_UC_TABLE";
  private final HttpClient http = HttpClient.newHttpClient();
  private KnowledgeSourcesApi sources;

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    ApiClient client = TestUtils.createApiClient(serverConfig);
    sources = new KnowledgeSourcesApi(client);
  }

  @Test
  @SneakyThrows
  public void server_assigned_digit_domain_id_is_usable_by_name() {
    String id = null;
    String tagKey = null;
    for (int i = 0; i < 30; i++) {
      String key = "uuid-domain-" + i;
      HttpResponse<String> response = request("POST", "/domains", "{\"tag_key\":\"" + key + "\"}");
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      String candidate = MAPPER.readTree(response.body()).path("domain_id").asText();
      if (candidate.matches("[0-9].*") && candidate.matches(".*[a-f].*")) {
        id = candidate;
        tagKey = key;
        break;
      }
      assertThat(request("DELETE", "/domains/" + candidate, null).statusCode()).isEqualTo(200);
    }
    assertThat(id).as("server-assigned UUID starting with a digit").isNotNull();
    assertThat(id).matches("[0-9][0-9a-f]{7}(-[0-9a-f]{4}){3}-[0-9a-f]{12}");
    String domain = "domains/" + id;
    String filter = domainFilter(domain);

    assertThat(request("GET", "/domains/" + id, null).statusCode()).isEqualTo(200);
    assertThat(
            request("PATCH", "/domains/" + id + "?update_mask=subtitle", "{\"subtitle\":\"test\"}")
                .statusCode())
        .isEqualTo(200);
    HttpResponse<String> clientId =
        request("POST", "/domains?domain_id=" + id, "{\"tag_key\":\"" + tagKey + "\"}");
    assertThat(clientId.statusCode()).as(clientId.body()).isEqualTo(400);
    assertThat(MAPPER.readTree(clientId.body()).path("error_code").asText())
        .isEqualTo("INVALID_ARGUMENT");

    ObjectNode pageBody =
        MAPPER.createObjectNode().put("domain", domain).put("display_name", "UUID page");
    HttpResponse<String> page = request("POST", "/knowledge/pages", pageBody.toString());
    assertThat(page.statusCode()).as(page.body()).isEqualTo(200);
    String pageName = MAPPER.readTree(page.body()).path("name").asText();
    new TagsApi(TestUtils.createApiClient(serverConfig))
        .setTableTag(ORDERS, tagKey, new CreateTag());
    String snippet = create(linking("uuid-orders", ORDERS));

    String pageFilter = URLEncoder.encode(filter, StandardCharsets.UTF_8);
    HttpResponse<String> listedPages =
        request("GET", "/knowledge/pages?filter=" + pageFilter, null);
    assertThat(listedPages.statusCode()).as(listedPages.body()).isEqualTo(200);
    assertThat(MAPPER.readTree(listedPages.body()).path("pages").get(0).path("name").asText())
        .isEqualTo(pageName);
    assertThat(listedNames(filter)).containsExactly(snippet);

    for (String badId : List.of(id.toUpperCase(Locale.ROOT), id.replace("-", ""))) {
      String badDomain = "domains/" + badId;
      String badFilter = domainFilter(badDomain);
      HttpResponse<String> badPages =
          request(
              "GET",
              "/knowledge/pages?filter=" + URLEncoder.encode(badFilter, StandardCharsets.UTF_8),
              null);
      assertThat(badPages.statusCode()).isEqualTo(200);
      assertThat(MAPPER.readTree(badPages.body()).path("pages").isEmpty()).isTrue();
      assertThat(listedNames(badFilter)).isEmpty();
      HttpResponse<String> badPage =
          request("POST", "/knowledge/pages", pageBody.put("domain", badDomain).toString());
      assertThat(badPage.statusCode()).as(badPage.body()).isEqualTo(400);
      assertThat(MAPPER.readTree(badPage.body()).path("error_code").asText())
          .isEqualTo("INVALID_ARGUMENT");
    }
    assertThat(request("DELETE", "/domains/" + id + "?force=true", null).statusCode())
        .isEqualTo(200);
  }

  @Test
  @SneakyThrows
  public void inherited_tag_puts_snippet_in_domain() {
    domainFixtures();
    String name = create(linking("orders", SALES_ORDERS));

    assertDomains(name, List.of("domains/finance"));
  }

  @Test
  @SneakyThrows
  public void snippet_in_two_domains() {
    domainFixtures();
    String name = create(linking("customers", CUSTOMERS));

    assertDomains(name, List.of("domains/finance", "domains/marketing"));
  }

  @Test
  @SneakyThrows
  public void snippet_in_no_domain_is_listed() {
    domainFixtures();
    String name = create(linking("shipments", SHIPMENTS));

    // Listing: get and an unfiltered list both serve the snippet, with no domains.
    assertDomains(name, List.of());
    assertThat(listedNames(null)).containsExactly(name);
  }

  @Test
  @SneakyThrows
  public void linked_table_domains_do_not_depend_on_source() {
    domainFixtures();
    KnowledgeSource other = source("Other source");
    UUID otherId = UUID.fromString(idOf(other));
    startRun(otherId, 1);
    String first = create(linking("orders-first", SALES_ORDERS));
    String second = createIn(otherId, linking("orders-second", SALES_ORDERS));

    assertDomains(first, List.of("domains/finance"));
    assertDomains(second, List.of("domains/finance"));
  }

  @Test
  @SneakyThrows
  public void list_snippets_filter_domain() {
    domainFixtures();
    String orders = create(linking("orders", SALES_ORDERS));
    String customers = create(linking("customers", CUSTOMERS));
    create(linking("shipments", SHIPMENTS));
    setCreateTime(orders, 1_700_000_000_000L);
    setCreateTime(customers, 1_700_000_001_000L);

    assertThat(listedNames(domainFilter("domains/finance"))).containsExactly(customers, orders);
    assertThat(listedNames(domainFilter("domains/marketing"))).containsExactly(customers);
    ListSnippetsResponse unknown =
        snippetsApi.listSnippets(null, null, domainFilter("domains/sales"));
    assertThat(unknown.getSnippets()).isEmpty();
    assertThat(unknown.getNextPageToken()).isNull();
    for (String value :
        new String[] {
          "domains/", "domains/Finance", "finance", "domains/a/b", "garbage", "domains/Bad_ID"
        }) {
      ListSnippetsResponse page = snippetsApi.listSnippets(null, null, domainFilter(value));
      assertThat(page.getSnippets()).as(value).isEmpty();
      assertThat(page.getNextPageToken()).as(value).isNull();
    }
  }

  @Test
  @SneakyThrows
  public void snippet_across_assets_lists_each_domain_once() {
    domainFixtures();
    // Orders is in finance through its schema; customers is in finance and marketing.
    String name = create(snippetLinking("both", TABLE, SALES_ORDERS, CUSTOMERS));

    assertDomains(name, List.of("domains/finance", "domains/marketing"));
  }

  @Test
  @SneakyThrows
  public void domain_filter_pages_with_token() {
    domainFixtures();
    String orders = create(linking("orders", SALES_ORDERS));
    String customers = create(linking("customers", CUSTOMERS));
    create(linking("shipments", SHIPMENTS));
    setCreateTime(orders, 1_700_000_000_000L);
    setCreateTime(customers, 1_700_000_001_000L);

    // Page size 1 walks the two finance snippets, one per page, each token resuming the last.
    List<String> walked = new ArrayList<>();
    int pages = 0;
    String token = null;
    do {
      ListSnippetsResponse page =
          snippetsApi.listSnippets(1, token, domainFilter("domains/finance"));
      assertThat(page.getSnippets()).hasSize(1);
      walked.add(page.getSnippets().get(0).getName());
      token = page.getNextPageToken();
      pages++;
    } while (token != null);

    assertThat(walked).containsExactly(customers, orders);
    assertThat(pages).isEqualTo(2);
  }

  @Test
  @SneakyThrows
  public void malformed_source_filters_match_nothing_in_list() {
    create(item("orders", "Snippet orders"));
    for (String value :
        new String[] {sourceId.toString(), "garbage", "sources/not-a-uuid", "sources/1-1-1-1-1"}) {
      String filter = "source = \"" + value + "\"";
      ListSnippetsResponse list = snippetsApi.listSnippets(null, null, filter);
      assertThat(list.getSnippets()).as(value).isEmpty();
      assertThat(list.getNextPageToken()).as(value).isNull();
    }
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  /**
   * The demo's fixtures, with free-form domain keys. Schema sales is in finance, so its orders
   * inherit it; customers is also in marketing directly. Shipments sits in schema ops, which no
   * domain covers.
   */
  @SneakyThrows
  private void domainFixtures() {
    freeFormDomain("finance");
    freeFormDomain("marketing");
    ApiClient client = TestUtils.createApiClient(serverConfig);
    SdkSchemaOperations schemas = new SdkSchemaOperations(client);
    schemas.createSchema(new CreateSchema().catalogName("kp").name("sales"));
    schemas.createSchema(new CreateSchema().catalogName("kp").name("ops"));
    createTable("kp", "sales", "orders");
    createTable("kp", "sales", "customers");
    createTable("kp", "ops", "shipments");
    TagsApi tags = new TagsApi(client);
    tags.setSchemaTag("kp.sales", "finance", new CreateTag());
    tags.setTableTag(CUSTOMERS, "marketing", new CreateTag());
  }

  /** Creates a domain with a free-form key, without creating a tag assignment. */
  @SneakyThrows
  private void freeFormDomain(String key) {
    HttpResponse<String> domain =
        request("POST", "/domains?domain_id=" + key, "{\"tag_key\":\"" + key + "\"}");
    assertThat(domain.statusCode()).as(domain.body()).isEqualTo(200);
  }

  @SneakyThrows
  private KnowledgeSource source(String displayName) {
    KnowledgeSource body = new KnowledgeSource().displayName(displayName);
    return sources.createKnowledgeSource(body, null);
  }

  /** The bare source id from a source's name, sources/{id}. */
  private static String idOf(KnowledgeSource source) {
    return source.getName().substring("sources/".length());
  }

  /** A snippet that links one Unity Catalog table as RELATED_ASSETS. */
  private static ObjectNode linking(String externalId, String table) {
    return snippetLinking(externalId, TABLE, table);
  }

  /** A snippet that links each named asset of one type as RELATED_ASSETS. */
  private static ObjectNode snippetLinking(String externalId, String assetType, String... assets) {
    ObjectNode item = MAPPER.createObjectNode().put("external_id", externalId);
    ObjectNode snippet = item.putObject("snippet").put("display_name", "Snippet " + externalId);
    var links = snippet.putArray("asset_links");
    for (String asset : assets) {
      links.add(link("RELATED_ASSETS", assetType, asset));
    }
    return item;
  }

  /** Creates a snippet through a merge into the base source's run 1, and returns its name. */
  @SneakyThrows
  private String create(ObjectNode item) {
    return createIn(sourceId, item);
  }

  @SneakyThrows
  private String createIn(UUID source, ObjectNode item) {
    MergeResult result = merge(source, 1, item).get(0);
    assertThat(result.getOutcome()).isEqualTo(MergeOutcome.CREATED);
    return result.getName();
  }

  /** Checks the domains of a served snippet, through get and through an unfiltered list. */
  @SneakyThrows
  private void assertDomains(String name, List<String> domains) {
    assertThat(snippetsApi.getSnippet(idOf(name)).getDomains()).isEqualTo(domains);
    assertThat(snippetsApi.listSnippets(null, null, null).getSnippets())
        .filteredOn(snippet -> snippet.getName().equals(name))
        .extracting(Snippet::getDomains)
        .containsExactly(domains);
  }

  /** The names of the snippets returned by the list. */
  @SneakyThrows
  private List<String> listedNames(String filter) {
    return snippetsApi.listSnippets(null, null, filter).getSnippets().stream()
        .map(Snippet::getName)
        .toList();
  }

  private void setCreateTime(String name, long millis) {
    try (var session = openSession()) {
      var transaction = session.beginTransaction();
      session
          .find(io.unitycatalog.server.persist.dao.SnippetDAO.class, UUID.fromString(idOf(name)))
          .setCreateTime(new java.util.Date(millis));
      transaction.commit();
    }
  }

  private static String domainFilter(String domain) {
    return "domain = \"" + domain + "\"";
  }

  @SneakyThrows
  private HttpResponse<String> request(String method, String path, String body) {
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
}
