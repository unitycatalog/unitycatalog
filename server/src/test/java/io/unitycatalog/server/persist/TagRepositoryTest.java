package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.CreateFunction;
import io.unitycatalog.server.model.CreateFunctionRequest;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.Dependency;
import io.unitycatalog.server.model.DependencyList;
import io.unitycatalog.server.model.FunctionParameterInfos;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableDependency;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Focused tests of the effective-tag contract the knowledge layer builds on: {@link
 * TagRepository#effectiveTagKeys} and {@link TagRepository#assetsWithEffectiveTag} must agree on
 * directly assigned keys and keys inherited from a schema or catalog.
 */
class TagRepositoryTest {
  @TempDatabase private TestDatabase testDatabase;

  private Repositories repositories;
  private TagRepository tagRepository;

  private static final String GOVERNED_OWN = "gov_own";
  private static final String GOVERNED_SCHEMA = "gov_schema";
  private static final String GOVERNED_CATALOG = "gov_catalog";
  private static final String FREE_FORM = "free_form";

  private CatalogInfo catalog;
  private TableInfo table;

  @BeforeEach
  void setUp() {
    repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    tagRepository = repositories.getTagRepository();
    // Repository writes resolve the caller from the request context; a context without a JWT
    // gives a null caller, which these repositories accept.
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      catalog =
          repositories
              .getCatalogRepository()
              .addCatalog(new CreateCatalog().name(TestUtils.CATALOG_NAME));
      repositories
          .getSchemaRepository()
          .createSchema(
              new CreateSchema().name(TestUtils.SCHEMA_NAME).catalogName(catalog.getName()));
      table =
          repositories
              .getTableRepository()
              .createTable(
                  new CreateTable()
                      .name(TestUtils.TABLE_NAME)
                      .catalogName(catalog.getName())
                      .schemaName(TestUtils.SCHEMA_NAME)
                      .columns(testColumns())
                      .storageLocation("file:///tmp/" + TestUtils.TABLE_NAME)
                      .tableType(TableType.EXTERNAL)
                      .dataSourceFormat(DataSourceFormat.DELTA));

      setTableTag(TestUtils.TABLE_NAME, FREE_FORM, "any");
      setSchemaTag(GOVERNED_SCHEMA, "schema");
      setCatalogTag(GOVERNED_CATALOG, "catalog");
      setTableTag(TestUtils.TABLE_NAME, GOVERNED_OWN, "own");
    }
  }

  private static List<ColumnInfo> testColumns() {
    return List.of(
        new ColumnInfo()
            .name("id")
            .typeText("INT")
            .typeJson("{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}")
            .typeName(ColumnTypeName.INT)
            .position(0)
            .nullable(true));
  }

  private void setCatalogTag(String tagKey, String value) {
    tagRepository.setTag(SecurableType.CATALOG, catalog.getName(), tagKey, value);
  }

  private void setSchemaTag(String tagKey, String value) {
    tagRepository.setTag(
        SecurableType.SCHEMA, catalog.getName() + "." + TestUtils.SCHEMA_NAME, tagKey, value);
  }

  private void setTableTag(String tableName, String tagKey, String value) {
    tagRepository.setTag(
        SecurableType.TABLE,
        catalog.getName() + "." + TestUtils.SCHEMA_NAME + "." + tableName,
        tagKey,
        value);
  }

  @Test
  void effectiveKeysAndAssetLookupAgreeOnGovernedKeysOnly() {
    UUID tableId = UUID.fromString(table.getTableId());
    List<UUID> ids = new ArrayList<>();
    ids.add(tableId);
    // Past the 500-id IN-list chunk size, so both chunks are exercised.
    for (int i = 0; i < 500; i++) {
      ids.add(UUID.randomUUID());
    }

    try (Session session = testDatabase.sessionFactory().openSession()) {
      Map<UUID, Set<String>> effective = tagRepository.effectiveTagKeys(session, ids);
      // The table's keys: its own, its schema's, and its catalog's.
      assertThat(effective.get(tableId))
          .containsExactlyInAnyOrder(GOVERNED_OWN, GOVERNED_SCHEMA, GOVERNED_CATALOG, FREE_FORM);
      // The absent ids come back with no keys at all.
      for (int i = 1; i < ids.size(); i++) {
        assertThat(effective.get(ids.get(i))).isEmpty();
      }

      // The lookup agrees with the effective keys, including free-form keys.
      assertThat(
              tagRepository.assetsWithEffectiveTag(
                  session, List.of(GOVERNED_OWN, GOVERNED_SCHEMA, GOVERNED_CATALOG)))
          .containsExactly(tableId);
      assertThat(tagRepository.assetsWithEffectiveTag(session, List.of(FREE_FORM)))
          .containsExactly(tableId);
      assertThat(
              tagRepository.assetsWithEffectiveTag(
                  session, List.of(GOVERNED_OWN, GOVERNED_SCHEMA, GOVERNED_CATALOG, FREE_FORM)))
          .containsExactly(tableId);
    }
  }

  @Test
  void effectiveKeysOfFunctionsMatchTables() {
    UUID functionId = createTestFunction();
    try (Session session = testDatabase.sessionFactory().openSession()) {
      assertThat(tagRepository.effectiveTagKeys(session, List.of(functionId)).get(functionId))
          .containsExactlyInAnyOrder(GOVERNED_SCHEMA, GOVERNED_CATALOG);
      assertThat(
              tagRepository.assetsWithEffectiveTag(
                  session, List.of(GOVERNED_SCHEMA, GOVERNED_CATALOG)))
          .containsExactlyInAnyOrder(UUID.fromString(table.getTableId()), functionId);
    }
  }

  /**
   * The HQL predicate of {@link TagRepository#assetCarriesTag} and {@link
   * TagRepository#assetsWithEffectiveTag} select the same tables and functions for each key: the
   * asset's own tag, its schema's, or its catalog's, including free-form keys.
   */
  @Test
  void assetCarriesTagAgreesWithAssetsWithEffectiveTag() {
    UUID tableId = UUID.fromString(table.getTableId());
    UUID functionId = createTestFunction();
    Map<String, Set<UUID>> expected =
        Map.of(
            GOVERNED_OWN, Set.of(tableId),
            GOVERNED_SCHEMA, Set.of(tableId, functionId),
            GOVERNED_CATALOG, Set.of(tableId, functionId),
            FREE_FORM, Set.of(tableId));
    try (Session session = testDatabase.sessionFactory().openSession()) {
      expected.forEach(
          (key, assets) -> {
            assertThat(tagRepository.assetsWithEffectiveTag(session, List.of(key)))
                .as(key)
                .isEqualTo(assets);
            assertThat(carryingTag(session, key)).as(key).isEqualTo(assets);
          });
    }
  }

  /** The tables and functions that the predicate selects for {@code key}, as a set of ids. */
  private static Set<UUID> carryingTag(Session session, String key) {
    Set<UUID> ids = new HashSet<>();
    for (String entity : List.of("TableInfoDAO", "FunctionInfoDAO")) {
      ids.addAll(
          session
              .createSelectionQuery(
                  "select x.id from "
                      + entity
                      + " x where "
                      + TagRepository.assetCarriesTag("x.id"),
                  UUID.class)
              .setParameter(TagRepository.TAG_KEY_PARAM, key)
              .getResultList());
    }
    return ids;
  }

  /** Creates the test function in the test schema, and returns its id. */
  private UUID createTestFunction() {
    var functionRepository = repositories.getFunctionRepository();
    String functionFullName =
        catalog.getName() + "." + TestUtils.SCHEMA_NAME + "." + TestUtils.FUNCTION_NAME;
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      functionRepository.createFunction(
          new CreateFunctionRequest()
              .functionInfo(
                  new CreateFunction()
                      .name(TestUtils.FUNCTION_NAME)
                      .catalogName(catalog.getName())
                      .schemaName(TestUtils.SCHEMA_NAME)
                      .parameterStyle(CreateFunction.ParameterStyleEnum.S)
                      .isDeterministic(true)
                      .externalLanguage("python")
                      .dataType(ColumnTypeName.INT)
                      .fullDataType("Integer")
                      .isNullCall(false)
                      .routineBody(CreateFunction.RoutineBodyEnum.EXTERNAL)
                      .routineDefinition("def test():\n  return 1")
                      .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
                      .specificName("test")
                      .sqlDataAccess(CreateFunction.SqlDataAccessEnum.NO_SQL)
                      .inputParams(new FunctionParameterInfos())));
    }
    return UUID.fromString(functionRepository.getFunction(functionFullName).getFunctionId());
  }

  @Test
  void chunkedIdListsStayComplete() {
    // 500 ids in one chunk plus 1 more in a second chunk; the chunked query must not lose either.
    List<UUID> ids = new ArrayList<>();
    for (int i = 0; i < 501; i++) {
      ids.add(UUID.randomUUID());
    }
    UUID tableId = UUID.fromString(table.getTableId());
    ids.set(250, tableId);
    try (Session session = testDatabase.sessionFactory().openSession()) {
      Map<UUID, java.util.Set<String>> effective = tagRepository.effectiveTagKeys(session, ids);
      assertThat(effective).hasSize(501);
      assertThat(effective.get(tableId)).isNotEmpty();
      assertThat(
              effective.values().stream()
                  .filter(keys -> !keys.isEmpty())
                  .collect(Collectors.toList()))
          .hasSize(1);
    }
  }

  @Test
  void domainMembershipIncludesCatalogSchemaTableAndFunction() {
    DomainRepository domains = repositories.getDomainRepository();
    domains.create(
        "catalog", new io.unitycatalog.server.model.CreateDomain().tagKey(GOVERNED_CATALOG));
    domains.create(
        "schema", new io.unitycatalog.server.model.CreateDomain().tagKey(GOVERNED_SCHEMA));
    domains.create("table", new io.unitycatalog.server.model.CreateDomain().tagKey(GOVERNED_OWN));
    domains.create("free", new io.unitycatalog.server.model.CreateDomain().tagKey(FREE_FORM));
    UUID catalogId = UUID.fromString(catalog.getId());
    UUID schemaId =
        UUID.fromString(
            repositories.getSchemaRepository().getSchema(TestUtils.SCHEMA_FULL_NAME).getSchemaId());
    UUID tableId = UUID.fromString(table.getTableId());
    UUID functionId = createTestFunction();
    String functionName = TestUtils.SCHEMA_FULL_NAME + "." + TestUtils.FUNCTION_NAME;
    tagRepository.setTag(SecurableType.FUNCTION, functionName, GOVERNED_OWN, null);
    try (Session session = testDatabase.sessionFactory().openSession()) {
      Map<UUID, List<String>> actual =
          domains.domainsOf(session, List.of(catalogId, schemaId, tableId, functionId));
      assertThat(actual.get(catalogId)).containsExactly("domains/catalog");
      assertThat(actual.get(schemaId)).containsExactly("domains/catalog", "domains/schema");
      assertThat(actual.get(tableId))
          .containsExactly("domains/catalog", "domains/free", "domains/schema", "domains/table");
      assertThat(actual.get(functionId))
          .containsExactly("domains/catalog", "domains/schema", "domains/table");
      assertThat(domains.domainsOf(session, List.of(catalogId)).get(catalogId))
          .containsExactly("domains/catalog");
      assertThat(domains.domainsOf(session, List.of(schemaId)).get(schemaId))
          .containsExactly("domains/catalog", "domains/schema");
      assertThat(assetsOfTypeCarryingTag(session, "CatalogInfoDAO", GOVERNED_CATALOG))
          .containsExactly(catalogId);
      assertThat(assetsOfTypeCarryingTag(session, "SchemaInfoDAO", GOVERNED_CATALOG))
          .containsExactly(schemaId);
      assertThat(assetsOfTypeCarryingTag(session, "SchemaInfoDAO", GOVERNED_SCHEMA))
          .containsExactly(schemaId);
      assertThat(assetsOfTypeCarryingTag(session, "SchemaInfoDAO", GOVERNED_OWN)).isEmpty();
    }
  }

  @Test
  void viewsAndMetricViewsUseTableMembership() {
    DomainRepository domains = repositories.getDomainRepository();
    domains.create(
        "catalog", new io.unitycatalog.server.model.CreateDomain().tagKey(GOVERNED_CATALOG));
    domains.create(
        "schema", new io.unitycatalog.server.model.CreateDomain().tagKey(GOVERNED_SCHEMA));
    domains.create("direct", new io.unitycatalog.server.model.CreateDomain().tagKey(GOVERNED_OWN));
    List<UUID> ids = new ArrayList<>();
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      for (TableType type : List.of(TableType.VIEW, TableType.METRIC_VIEW)) {
        String name = type == TableType.VIEW ? "view" : "metric_view";
        CreateTable create =
            new CreateTable()
                .name(name)
                .catalogName(catalog.getName())
                .schemaName(TestUtils.SCHEMA_NAME)
                .columns(testColumns())
                .tableType(type)
                .viewDefinition("select * from " + TestUtils.TABLE_FULL_NAME);
        if (type == TableType.METRIC_VIEW) {
          create.viewDependencies(
              new DependencyList()
                  .dependencies(
                      List.of(
                          new Dependency()
                              .table(
                                  new TableDependency()
                                      .tableFullName(TestUtils.TABLE_FULL_NAME)))));
        }
        TableInfo view = repositories.getTableRepository().createTable(create);
        ids.add(UUID.fromString(view.getTableId()));
        tagRepository.setTag(
            SecurableType.TABLE, TestUtils.SCHEMA_FULL_NAME + "." + name, GOVERNED_OWN, null);
      }
    }
    try (Session session = testDatabase.sessionFactory().openSession()) {
      Map<UUID, List<String>> actual = domains.domainsOf(session, ids);
      for (UUID id : ids) {
        assertThat(actual.get(id))
            .containsExactly("domains/catalog", "domains/direct", "domains/schema");
      }
    }
  }

  private static List<UUID> assetsOfTypeCarryingTag(Session session, String entity, String key) {
    return session
        .createSelectionQuery(
            "select x.id from " + entity + " x where " + TagRepository.assetCarriesTag("x.id"),
            UUID.class)
        .setParameter(TagRepository.TAG_KEY_PARAM, key)
        .getResultList();
  }

  @Test
  void domainsOfUsesEffectiveTagsAcrossChunks() {
    DomainRepository domains = repositories.getDomainRepository();
    domains.create("zeta", new io.unitycatalog.server.model.CreateDomain().tagKey(GOVERNED_SCHEMA));
    domains.create("alpha", new io.unitycatalog.server.model.CreateDomain().tagKey(GOVERNED_OWN));
    List<UUID> ids = new ArrayList<>();
    for (int i = 0; i < 500; i++) ids.add(UUID.randomUUID());
    UUID tableId = UUID.fromString(table.getTableId());
    ids.add(tableId);
    try (Session session = testDatabase.sessionFactory().openSession()) {
      Map<UUID, List<String>> byAsset = domains.domainsOf(session, ids);
      assertThat(byAsset.get(tableId)).containsExactly("domains/alpha", "domains/zeta");
      assertThat(byAsset.get(ids.get(0))).isEmpty();
      assertThat(domains.domainsOf(session, List.of())).isEmpty();
      assertThat(domains.tagKey(session, "alpha")).contains(GOVERNED_OWN);
      assertThat(domains.tagKey(session, "missing")).isEmpty();
    }
  }
}
