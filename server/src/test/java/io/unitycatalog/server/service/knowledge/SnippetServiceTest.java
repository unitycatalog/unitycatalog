package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.KnowledgeSource;
import io.unitycatalog.client.model.ListSnippetsResponse;
import io.unitycatalog.client.model.MergeOutcome;
import io.unitycatalog.client.model.MergeResult;
import io.unitycatalog.client.model.Snippet;
import io.unitycatalog.client.model.SnippetAssetLink;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.SnippetDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import lombok.SneakyThrows;
import org.hibernate.Session;
import org.junit.jupiter.api.Test;

/**
 * Tests listing and getting the snippets a knowledge source serves: the full names they carry, the
 * order and paging of a list, its filters, and the snippets hidden when an asset is dropped.
 */
public class SnippetServiceTest extends SnippetTestBase {
  private static final String TABLE = "ASSET_TYPE_UC_TABLE";
  private static final Pattern RFC3339 =
      Pattern.compile("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{3}Z");

  @Test
  @SneakyThrows
  public void get_has_full_names_and_rfc3339_time() {
    String name = create(item("net-revenue", "Net revenue"));

    Snippet snippet = snippetsApi.getSnippet(idOf(name));

    assertThat(snippet.getAssetLinks())
        .extracting(SnippetAssetLink::getAssetId)
        .containsExactly(ORDERS, WIKI);
    assertThat(snippet.getDomains()).isEmpty();
    assertThat(snippet.getSource()).isEqualTo("sources/" + sourceId);
    assertThat(snippet.getCreateTime()).matches(RFC3339);
  }

  @Test
  @SneakyThrows
  public void list_newest_first_and_pages() {
    List<String> names =
        IntStream.range(0, 5)
            .mapToObj(n -> create(itemLinking("s" + n, "Snippet " + n, TABLE, ORDERS)))
            .toList();
    // Two pairs share a create time, so the id order decides between them.
    Date first = new Date(1_800_000_000_000L);
    Date second = new Date(first.getTime() + 1000);
    Date third = new Date(second.getTime() + 1000);
    setCreateTime(names.get(0), first);
    setCreateTime(names.get(1), second);
    setCreateTime(names.get(2), second);
    setCreateTime(names.get(3), third);
    setCreateTime(names.get(4), third);
    List<String> expected = newestFirstInDatabase(names);

    assertThat(list(null, null, null).getSnippets()).hasSize(5);
    // Sizes 1 and 3 put a page boundary inside a tie; size 2 breaks only between pairs.
    for (int size : List.of(1, 2, 3)) {
      List<String> walked = new ArrayList<>();
      int pages = 0;
      String token = null;
      do {
        ListSnippetsResponse page = list(size, token, null);
        assertThat(page.getSnippets()).hasSizeLessThanOrEqualTo(size);
        page.getSnippets().forEach(snippet -> walked.add(snippet.getName()));
        token = page.getNextPageToken();
        pages++;
      } while (token != null);

      assertThat(walked).as("page_size %s", size).containsExactlyElementsOf(expected);
      assertThat(pages).as("page_size %s", size).isEqualTo((5 + size - 1) / size);
    }
  }

  @Test
  @SneakyThrows
  public void filter_by_table_and_source() {
    ApiClient client = TestUtils.createApiClient(serverConfig);
    new SdkCatalogOperations(client).createCatalog(new CreateCatalog().name("other"));
    new SdkSchemaOperations(client).createSchema(new CreateSchema().catalogName("other").name("x"));
    createTable("other", "x", "orders");
    String orders = create(itemLinking("orders", "Orders", TABLE, ORDERS));
    String refunds = create(itemLinking("refunds", "Refunds", TABLE, REFUNDS));
    String other = create(itemLinking("other", "Other", TABLE, "other.x.orders"));

    assertThat(listedNames(equal("table", ORDERS))).containsExactly(orders);
    assertThat(listedNames(equal("table", "KP.S.ORDERS"))).containsExactly(orders);
    assertThat(listedNames(equal("table", "other.x.orders"))).containsExactly(other);
    assertThat(
            listedNames(equal("source", "sources/" + sourceId) + " AND " + equal("table", REFUNDS)))
        .containsExactly(refunds);
  }

  @Test
  @SneakyThrows
  public void filter_by_source() {
    String orders = create(itemLinking("orders", "Orders", TABLE, ORDERS));
    UUID learned = learnedSource();
    ObjectNode quality = itemLinking("quality", "Orders may repeat", TABLE, ORDERS);
    String qualityName = merge(learned, 1, quality).get(0).getName();

    assertThat(listedNames(equal("source", "sources/" + sourceId))).containsExactly(orders);
    assertThat(listedNames(equal("source", "sources/" + learned))).containsExactly(qualityName);
  }

  @Test
  @SneakyThrows
  public void unknown_table_filter_is_empty() {
    create(itemLinking("orders", "Orders", TABLE, ORDERS));

    List<String> filters =
        List.of(
            equal("table", "kp.s.missing"),
            equal("table", "nope"),
            equal("table", ""),
            equal("source", "sources/" + UUID.randomUUID()),
            equal("source", "nope"),
            equal("source", "sources/not-a-uuid"),
            equal("source", UUID.randomUUID().toString()),
            equal("source", "garbage"),
            equal("source", "sources/1-1-1-1-1"));
    for (String filter : filters) {
      ListSnippetsResponse page = list(null, null, filter);
      assertThat(page.getSnippets()).as(filter).isEmpty();
      assertThat(page.getNextPageToken()).as(filter).isNull();
    }
  }

  @Test
  public void bad_filter_is_invalid_argument() {
    List<String> filters =
        List.of(
            equal("domains", "domains/finance"),
            equal("bogus", "x"),
            equal("function", "kp.s.missing"),
            equal("function", ORDERS),
            equal("kind", "NOT_A_KIND"),
            equal("origin", "NOPE"),
            equal("catalog", "missing"),
            equal("schema", "kp.missing"),
            equal("table", ORDERS) + " AND " + equal("table", REFUNDS),
            equal("kind", "A") + " OR " + equal("kind", "B"),
            equal("source", "garbage") + " and " + equal("kind", "A"),
            "kind METRIC");
    for (String filter : filters) {
      assertApiException(
          () -> list(null, null, filter), ErrorCode.INVALID_ARGUMENT, "Invalid filter");
    }
    assertApiException(
        () -> list(101, null, null), ErrorCode.INVALID_ARGUMENT, "Invalid page size");
    assertApiException(() -> list(-1, null, null), ErrorCode.INVALID_ARGUMENT, "Invalid page size");
  }

  @Test
  @SneakyThrows
  public void page_token_from_other_filter_is_400() {
    String tableFilter = equal("table", ORDERS);
    List<String> names = new ArrayList<>();
    for (int n = 0; n < 3; n++) {
      names.add(create(itemLinking("m" + n, "Metric " + n, TABLE, ORDERS)));
    }
    List<String> expected = newestFirstInDatabase(names);
    ListSnippetsResponse first = list(1, null, tableFilter);
    assertThat(first.getSnippets()).extracting(Snippet::getName).containsExactly(expected.get(0));
    String token = first.getNextPageToken();
    assertThat(token).isNotNull();

    assertApiException(
        () -> list(1, token, equal("table", REFUNDS)),
        ErrorCode.INVALID_ARGUMENT,
        "Invalid page token");
    assertApiException(
        () -> list(1, token, null), ErrorCode.INVALID_ARGUMENT, "Invalid page token");
    assertApiException(
        () -> list(1, token, equal("source", "garbage")),
        ErrorCode.INVALID_ARGUMENT,
        "Invalid page token");
    assertApiException(
        () -> list(1, token, equal("domain", "garbage")),
        ErrorCode.INVALID_ARGUMENT,
        "Invalid page token");
    assertApiException(
        () -> list(1, "not-a-token", tableFilter),
        ErrorCode.INVALID_ARGUMENT,
        "Invalid page token");
    assertThat(list(1, token, tableFilter).getSnippets())
        .extracting(Snippet::getName)
        .containsExactly(expected.get(1));
  }

  @Test
  @SneakyThrows
  public void replaced_snippet_not_listed() {
    String created = merge(1, item("net-revenue", "Net revenue")).get(0).getName();

    MergeResult replaced = merge(1, item("net-revenue", "Net revenue, in USD")).get(0);

    assertThat(replaced.getOutcome()).isEqualTo(MergeOutcome.REPLACED);
    assertThat(listedNames(null)).containsExactly(replaced.getName());
    assertThat(listedNames(null)).doesNotContain(created);
  }

  @Test
  @SneakyThrows
  public void dropped_table_hides_snippet() {
    String orders = create(itemLinking("orders", "Orders", TABLE, ORDERS));
    String refunds = create(itemLinking("refunds", "Refunds", TABLE, REFUNDS));

    tableOperations.deleteTable(REFUNDS);

    assertNotServed(refunds);
    assertThat(listedNames(null)).containsExactly(orders);
    assertThat(listedNames(equal("table", REFUNDS))).isEmpty();
  }

  @Test
  @SneakyThrows
  public void hidden_snippets_never_repeat_or_skip() {
    List<String> visible = new ArrayList<>();
    for (int n = 0; n < 6; n++) {
      if (n % 2 == 0) {
        create(itemLinking("hidden" + n, "Hidden " + n, TABLE, REFUNDS));
      } else {
        visible.add(create(itemLinking("visible" + n, "Visible " + n, TABLE, ORDERS)));
      }
    }
    tableOperations.deleteTable(REFUNDS);
    List<String> expected = newestFirstInDatabase(visible);

    List<String> walked = new ArrayList<>();
    String token = null;
    do {
      ListSnippetsResponse page = list(1, token, null);
      assertThat(page.getSnippets()).hasSizeLessThanOrEqualTo(1);
      page.getSnippets().forEach(snippet -> walked.add(snippet.getName()));
      token = page.getNextPageToken();
    } while (token != null);

    assertThat(walked).containsExactlyElementsOf(expected);
    assertThat(walked).hasSize(3);
  }

  @Test
  @SneakyThrows
  public void render_keeps_input_order_and_drops_hidden() {
    String first = create(itemLinking("a", "A", TABLE, ORDERS));
    String second = create(itemLinking("b", "B", TABLE, REFUNDS));
    String third = create(itemLinking("c", "C", TABLE, ORDERS));
    tableOperations.deleteTable(REFUNDS);

    List<io.unitycatalog.server.model.Snippet> rendered;
    try (Session session = openSession()) {
      var tx = session.beginTransaction();
      List<SnippetDAO> rows =
          List.of(third, second, first).stream()
              .map(name -> session.find(SnippetDAO.class, UUID.fromString(idOf(name))))
              .toList();
      Repositories repositories =
          new Repositories(
              hibernateConfigurator.getSessionFactory(), new ServerProperties(new Properties()));
      rendered = repositories.getSnippetRepository().render(session, rows);
      tx.commit();
    }

    assertThat(rendered)
        .extracting(io.unitycatalog.server.model.Snippet::getName)
        .containsExactly(third, first);
  }

  /** Creates a snippet through a merge into run 1, and returns its name. */
  @SneakyThrows
  private String create(ObjectNode item) {
    MergeResult result = merge(1, item).get(0);
    assertThat(result.getOutcome()).isEqualTo(MergeOutcome.CREATED);
    return result.getName();
  }

  /** A METRIC_DEFINITION item that links one Unity Catalog asset as RELATED_ASSETS. */
  private static ObjectNode itemLinking(
      String externalId, String headline, String assetType, String assetId) {
    ObjectNode item = MAPPER.createObjectNode().put("external_id", externalId);
    ObjectNode snippet = item.putObject("snippet").put("display_name", headline);
    snippet.putArray("asset_links").add(link("RELATED_ASSETS", assetType, assetId));
    return item;
  }

  /** A source with origin LEARNED, whose run 1 is started. */
  @SneakyThrows
  private UUID learnedSource() {
    KnowledgeSource source =
        sourcesApi.createKnowledgeSource(new KnowledgeSource().displayName("Learned"), null);
    UUID id = UUID.fromString(source.getName().substring("sources/".length()));
    startRun(id, 1);
    return id;
  }

  private void setCreateTime(String name, Date time) {
    try (Session session = openSession()) {
      var tx = session.beginTransaction();
      session.find(SnippetDAO.class, UUID.fromString(idOf(name))).setCreateTime(time);
      tx.commit();
    }
  }

  /** The given snippets in the order the database lists all snippets: newest first. */
  private List<String> newestFirstInDatabase(List<String> names) {
    try (Session session = openSession()) {
      List<UUID> ids =
          session
              .createSelectionQuery(
                  "select s.id from SnippetDAO s order by s.createTime desc, s.id desc", UUID.class)
              .getResultList();
      Set<String> wanted = Set.copyOf(names);
      return ids.stream().map(id -> "snippets/" + id).filter(wanted::contains).toList();
    }
  }

  @SneakyThrows
  private ListSnippetsResponse list(Integer pageSize, String token, String filter) {
    return snippetsApi.listSnippets(pageSize, token, filter);
  }

  @SneakyThrows
  private List<String> listedNames(String filter) {
    return list(null, null, filter).getSnippets().stream().map(Snippet::getName).toList();
  }

  /** A filter clause with a quoted value, as the filter grammar writes it. */
  private static String equal(String field, String value) {
    return field + " = \"" + value + "\"";
  }
}
