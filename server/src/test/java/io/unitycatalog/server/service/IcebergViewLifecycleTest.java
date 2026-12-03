package io.unitycatalog.server.service;

import static io.unitycatalog.server.utils.IcebergViewTestUtils.nativeRequest;
import static io.unitycatalog.server.utils.IcebergViewTestUtils.request;
import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static io.unitycatalog.server.utils.TestUtils.assertIcebergApiException;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.service.iceberg.IcebergSchemaConverter;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.IcebergRestClient;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class IcebergViewLifecycleTest extends BaseServerTest {
  private static final String CAT = "view_catalog";
  private static final String NS = "view_schema";
  private IcebergRestClient client;
  private TablesApi nativeApi;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.ICEBERG_VIEW_ENABLED.getKey(), "true");
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    try {
      var api = TestUtils.createApiClient(serverConfig);
      new CatalogsApi(api).createCatalog(new CreateCatalog().name(CAT));
      new SchemasApi(api).createSchema(new CreateSchema().catalogName(CAT).name(NS));
      nativeApi = new TablesApi(api);
      client = new IcebergRestClient(serverConfig);
    } catch (ApiException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void invalidHistoryPropertiesDoNotPublishAView() throws Exception {
    for (String value : List.of("0", "-1", "invalid", "2147483648")) {
      var invalid =
          org.apache.iceberg.rest.requests.ImmutableCreateViewRequest.builder()
              .from(request("invalid_history", "spark", "select 1 as id"))
              .putProperties("version.history.num-entries", value)
              .build();
      assertIcebergApiException(() -> client.createView(CAT, NS, invalid), 400);
      assertThat(client.viewExists(CAT, NS, "invalid_history")).isFalse();
      assertApiException(
          () -> nativeApi.getTable(CAT + "." + NS + ".invalid_history", true, false, false),
          ErrorCode.TABLE_NOT_FOUND,
          "invalid_history");
    }
  }

  @Test
  public void oversizedPropertyKeyIsInvalidArgument() throws Exception {
    var invalid =
        org.apache.iceberg.rest.requests.ImmutableCreateViewRequest.builder()
            .from(request("longkey", "spark", "select 1 as id"))
            .putProperties("a".repeat(256), "value")
            .build();
    assertIcebergApiException(() -> client.createView(CAT, NS, invalid), 400);
    assertThat(client.viewExists(CAT, NS, "longkey")).isFalse();
    assertApiException(
        () -> nativeApi.getTable(CAT + "." + NS + ".longkey", true, false, false),
        ErrorCode.TABLE_NOT_FOUND,
        "longkey");
  }

  @Test
  public void oversizedSchemaIsInvalidArgument() throws Exception {
    var fields =
        java.util.stream.IntStream.rangeClosed(0, Short.MAX_VALUE + 1)
            .mapToObj(i -> Types.NestedField.optional(i + 1, "c" + i, Types.LongType.get()))
            .toList();
    var invalid =
        org.apache.iceberg.rest.requests.ImmutableCreateViewRequest.builder()
            .from(request("wide", "spark", "select 1 as id"))
            .schema(new org.apache.iceberg.Schema(fields))
            .build();
    assertIcebergApiException(() -> client.createView(CAT, NS, invalid), 400);
    assertThat(client.viewExists(CAT, NS, "wide")).isFalse();
    assertApiException(
        () -> nativeApi.getTable(CAT + "." + NS + ".wide", true, false, false),
        ErrorCode.TABLE_NOT_FOUND,
        "wide");
  }

  @Test
  public void realClientCreatesLoadsDropsAndRecreatesTheSameName() throws Exception {
    assertThat(client.config(CAT).endpoints())
        .contains(Endpoint.V1_CREATE_VIEW, Endpoint.V1_VIEW_EXISTS, Endpoint.V1_DELETE_VIEW)
        .doesNotContain(Endpoint.V1_UPDATE_VIEW, Endpoint.V1_LIST_VIEWS);
    assertIcebergApiException(
        () -> client.createView(CAT, NS, request("invalid", "trino", "select 1 as id")), 400);
    assertThat(client.viewExists(CAT, NS, "invalid")).isFalse();
    try (RESTCatalog catalog = new RESTCatalog()) {
      catalog.initialize(
          "uc",
          Map.of(
              CatalogProperties.URI,
              serverConfig.getServerUrl() + "/api/2.1/unity-catalog/iceberg",
              CatalogProperties.WAREHOUSE_LOCATION,
              CAT,
              OAuth2Properties.TOKEN,
              serverConfig.getAuthToken()));
      TableIdentifier id = TableIdentifier.of(NS, "v");
      var created =
          catalog
              .buildView(id)
              .withSchema(
                  new org.apache.iceberg.Schema(
                      Types.NestedField.optional(1, "id", Types.LongType.get()),
                      Types.NestedField.optional(2, "second", Types.LongType.get())))
              .withDefaultNamespace(Namespace.of(NS))
              .withDefaultCatalog(CAT)
              .withProperty("comment", "View created through Iceberg REST")
              .withQuery("spark", "select cast(1 as bigint) as id, cast(2 as bigint) as second")
              .create();
      var nativeView = nativeApi.getTable(CAT + "." + NS + ".v", true, false, false);
      assertThat(nativeView.getTableType()).isEqualTo(TableType.VIEW);
      assertThat(nativeView.getTableId()).isEqualTo(created.uuid().toString());
      assertThat(nativeView.getViewDefinition())
          .isEqualTo("select cast(1 as bigint) as id, cast(2 as bigint) as second");
      assertThat(nativeView.getComment()).isEqualTo("View created through Iceberg REST");
      assertThat(nativeView.getProperties())
          .containsEntry("view.catalogAndNamespace.numParts", "2");
      assertThat(nativeView.getColumns())
          .extracting(ColumnInfo::getName)
          .containsExactly("id", "second");
      var loaded = client.loadView(CAT, NS, "v");
      assertThat(loaded.metadataLocation()).startsWith("uc://views/" + created.uuid() + "/");
      assertThat(loaded.metadata().history()).hasSize(1);
      assertThat(nativeView.getProperties())
          .containsEntry("view.query.out.col.0", "id")
          .containsEntry("view.query.out.col.1", "second");
      assertThat(catalog.tableExists(id)).isFalse();
      assertThat(catalog.listTables(Namespace.of(NS))).doesNotContain(id);
      assertThatThrownBy(() -> catalog.loadTable(id))
          .isInstanceOf(org.apache.iceberg.exceptions.NoSuchTableException.class);
      assertThat(catalog.viewExists(id)).isTrue();
      assertThat(catalog.loadView(id).uuid()).isEqualTo(created.uuid());
      assertThat(catalog.loadView(id).properties())
          .containsEntry("comment", "View created through Iceberg REST");
      assertThat(catalog.loadView(id).schema().columns())
          .extracting(Types.NestedField::name)
          .containsExactly("id", "second");
      assertThat(catalog.dropView(TableIdentifier.of("missing_namespace", "v"))).isFalse();
      assertThat(client.loadView(CAT, NS, "v").metadataLocation())
          .isEqualTo(loaded.metadataLocation());
      assertIcebergApiException(
          () -> client.createView(CAT, NS, request("v", "spark", "select 1 as id")), 409);
      catalog.dropView(id);
      assertThat(catalog.viewExists(id)).isFalse();
      assertIcebergApiException(
          () -> client.loadView(CAT, NS, "v"), 404, NoSuchViewException.class, "v");
      assertApiException(
          () -> nativeApi.getTable(CAT + "." + NS + ".v", true, false, false),
          ErrorCode.TABLE_NOT_FOUND,
          "v");
      var recreated = client.createView(CAT, NS, request("v", "spark", "select 1 as id"));
      assertThat(recreated.metadata().uuid()).isNotEqualTo(created.uuid().toString());
      nativeApi.deleteTable(CAT + "." + NS + ".v");
      assertThat(catalog.viewExists(id)).isFalse();
      nativeApi.createTable(nativeRequest(CAT, NS, "v", "select cast(1 as bigint) as id"));
      assertThatThrownBy(() -> catalog.dropView(id))
          .isInstanceOf(org.apache.iceberg.exceptions.BadRequestException.class)
          .hasMessageContaining("UC Tables API");
      assertThat(catalog.viewExists(id)).isTrue();
    }
  }

  @Test
  public void registrationRejectsADifferentSchemaId() {
    var tables =
        new Repositories(
                testDatabase.sessionFactory(),
                new ServerProperties(serverProperties),
                cloudCredentialVendor)
            .getTableRepository();
    var create =
        new io.unitycatalog.server.model.CreateTable()
            .catalogName(CAT)
            .schemaName(NS)
            .name("v")
            .tableType(io.unitycatalog.server.model.TableType.VIEW)
            .viewDefinition("select 1 as id")
            .columns(
                IcebergSchemaConverter.toColumnInfos(
                    request("v", "spark", "select 1 as id").schema()));
    create.tableType(io.unitycatalog.server.model.TableType.EXTERNAL);
    assertThat(
            assertThrows(
                    BaseException.class,
                    () ->
                        tables.createViewForIceberg(
                            create,
                            UUID.randomUUID(),
                            new io.unitycatalog.server.model.ViewCreationContext()
                                .defaultNamespace(List.of()),
                            Map.of()))
                .getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    create.tableType(io.unitycatalog.server.model.TableType.VIEW);
    var context = ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/"));
    try (var ignored = context.push()) {
      var error =
          assertThrows(
              BaseException.class,
              () ->
                  tables.createViewForIceberg(
                      create,
                      UUID.randomUUID(),
                      new io.unitycatalog.server.model.ViewCreationContext()
                          .defaultNamespace(List.of()),
                      Map.of()));
      assertThat(error.getErrorCode()).isEqualTo(ErrorCode.SCHEMA_NOT_FOUND);
      assertThat(error).hasMessage("Schema not found: " + CAT + "." + NS);
    }
    try (var session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              session
                  .createSelectionQuery("from TableInfoDAO where name = :name", TableInfoDAO.class)
                  .setParameter("name", "v")
                  .getResultList())
          .isEmpty();
    }
  }

  @Test
  public void loadViewReportsMissingParentsAsNoSuchView() {
    assertIcebergApiException(
        () -> client.loadView("missing_catalog", NS, "v"), 404, NoSuchViewException.class, "v");
    assertIcebergApiException(
        () -> client.loadView(CAT, "missing_schema", "v"), 404, NoSuchViewException.class, "v");
  }

  @Test
  public void viewCreateWaitsForTheSchemaLockWithoutPublishingAPartialView() throws Exception {
    var api = TestUtils.createApiClient(serverConfig);
    UUID schemaId =
        UUID.fromString(new SchemasApi(api).getSchema(CAT + "." + NS, false).getSchemaId());
    var created =
        testDatabase.runBlockedByHeldWrite(
            session -> RepositoryUtils.getForUpdate(session, SchemaInfoDAO.class, schemaId),
            () -> client.createView(CAT, NS, request("v", "spark", "select 42 as id")),
            () -> {
              assertApiException(
                  () -> nativeApi.getTable(CAT + "." + NS + ".v", true, false, false),
                  ErrorCode.TABLE_NOT_FOUND,
                  "v");
              return null;
            });
    assertThat(nativeApi.getTable(CAT + "." + NS + ".v", true, false, false).getTableId())
        .isEqualTo(created.metadata().uuid());
  }

  @ParameterizedTest
  @ValueSource(strings = {"irc-create", "native-create"})
  public void nameClaimsWaitForConcurrentWrites(String operation) throws Exception {
    var api = TestUtils.createApiClient(serverConfig);
    UUID schemaId =
        UUID.fromString(new SchemasApi(api).getSchema(CAT + "." + NS, false).getSchemaId());
    var request = request("reserved", "spark", "select 1 as id");
    var moving =
        client.createView(CAT, NS, request("moving", "spark", "select 1 as id")).metadata();
    var nativeView = nativeApi.getTable(CAT + "." + NS + ".moving", true, false, false);
    testDatabase.runBlockedByHeldWrite(
        session -> {
          // The row is already renamed, but other connections cannot see the new name until commit.
          RepositoryUtils.getForUpdate(session, SchemaInfoDAO.class, schemaId);
          TestDatabase.setColumn(
              session, TableInfoDAO.class, UUID.fromString(moving.uuid()), "name", "reserved");
        },
        () -> {
          switch (operation) {
            case "irc-create" ->
                assertIcebergApiException(
                    () -> client.createView(CAT, NS, request), 409, "reserved");
            case "native-create" ->
                assertApiException(
                    () ->
                        nativeApi.createTable(
                            new CreateTable()
                                .catalogName(CAT)
                                .schemaName(NS)
                                .tableType(TableType.VIEW)
                                .name("reserved")
                                .columns(nativeView.getColumns())
                                .viewDefinition("select 1 as id")),
                    ErrorCode.TABLE_ALREADY_EXISTS,
                    "reserved");
            default -> throw new IllegalArgumentException(operation);
          }
          return null;
        });
    assertThat(client.loadView(CAT, NS, "reserved").metadata().uuid()).isEqualTo(moving.uuid());
  }

  @Test
  public void ambiguousNamesLeaveBothViewsIntactAndAllowUnrelatedCreates() throws Exception {
    var first = client.createView(CAT, NS, request("duplicate", "spark", "select 1 as id"));
    var second = client.createView(CAT, NS, request("other", "spark", "select 2 as id"));
    // Reproduce two existing rows with the same name, both otherwise eligible for IRC drop.
    testDatabase
        .sessionFactory()
        .inTransaction(
            session ->
                TestDatabase.setColumn(
                    session,
                    TableInfoDAO.class,
                    UUID.fromString(second.metadata().uuid()),
                    "name",
                    "duplicate"));

    var created = client.createView(CAT, NS, request("distinct_view", "spark", "select 3 as id"));
    assertThat(client.loadView(CAT, NS, "distinct_view").metadata().uuid())
        .isEqualTo(created.metadata().uuid());
    assertIcebergApiException(() -> client.loadView(CAT, NS, "duplicate"), 500);
    assertIcebergApiException(() -> client.dropView(CAT, NS, "duplicate"), 500);
    try (var session = testDatabase.sessionFactory().openSession()) {
      for (var original : List.of(first, second)) {
        var row = session.get(TableInfoDAO.class, UUID.fromString(original.metadata().uuid()));
        assertThat(row.getName()).isEqualTo("duplicate");
        assertThat(row.getViewDefinition()).isNotBlank();
      }
    }
  }

  @Test
  public void metadataLocationChangesWithTheCanonicalDefinition() throws Exception {
    var created = client.createView(CAT, NS, request("v", "spark", "select 1 as id"));
    assertThat(client.loadView(CAT, NS, "v").metadataLocation())
        .isEqualTo(created.metadataLocation());
    testDatabase
        .sessionFactory()
        .inTransaction(
            session ->
                TestDatabase.setColumn(
                    session,
                    TableInfoDAO.class,
                    UUID.fromString(created.metadata().uuid()),
                    "viewDefinition",
                    "select 2 as id"));
    var updated = client.loadView(CAT, NS, "v");
    assertThat(updated.metadataLocation()).isNotEqualTo(created.metadataLocation());
    assertThat(updated.metadata().uuid()).isEqualTo(created.metadata().uuid());
    assertThat(updated.metadata().currentVersion().representations())
        .extracting(value -> ((org.apache.iceberg.view.SQLViewRepresentation) value).sql())
        .containsExactly("SELECT struct(*).`id` FROM (\nselect 2 as id\n\n) AS view_source");
    assertThat(client.loadView(CAT, NS, "v").metadataLocation())
        .isEqualTo(updated.metadataLocation());
  }

  @Test
  public void httpRenameWaitsForTheViewNameClaim() throws Exception {
    var api = TestUtils.createApiClient(serverConfig);
    UUID schemaId =
        UUID.fromString(new SchemasApi(api).getSchema(CAT + "." + NS, false).getSchemaId());
    var moving = client.createView(CAT, NS, request("moving", "spark", "select 1 as id"));
    client.createTable(
        CAT,
        NS,
        org.apache.iceberg.rest.requests.CreateTableRequest.builder()
            .withName("contender")
            .withSchema(request("unused", "spark", "select 1 as id").schema())
            .withLocation(testDirectoryRoot.resolve("contender").toUri().toString())
            .build());
    testDatabase.runBlockedByHeldWrite(
        session -> {
          RepositoryUtils.getForUpdate(session, SchemaInfoDAO.class, schemaId);
          TestDatabase.setColumn(
              session,
              TableInfoDAO.class,
              UUID.fromString(moving.metadata().uuid()),
              "name",
              "reserved");
        },
        () -> {
          assertIcebergApiException(
              () -> client.renameTable(CAT, NS, "contender", NS, "reserved"), 409);
          return null;
        });
    assertThat(client.loadView(CAT, NS, "reserved").metadata().uuid())
        .isEqualTo(moving.metadata().uuid());
    assertThat(client.tableExists(CAT, NS, "contender")).isTrue();
  }

  @Test
  public void tableCreatePreservesQuotedNestedFieldNames() throws Exception {
    var schema =
        new org.apache.iceberg.Schema(
            Types.NestedField.optional(
                1,
                "s",
                Types.StructType.of(Types.NestedField.optional(2, "a.b", Types.LongType.get()))));
    client.createTable(
        CAT,
        NS,
        org.apache.iceberg.rest.requests.CreateTableRequest.builder()
            .withName("quoted")
            .withSchema(schema)
            .withLocation(testDirectoryRoot.resolve("quoted").toUri().toString())
            .build());
    assertThat(
            nativeApi
                .getTable(CAT + "." + NS + ".quoted", true, false, false)
                .getColumns()
                .get(0)
                .getTypeText())
        .isEqualTo("struct<`a.b`:bigint>");
    assertThat(client.loadTable(CAT, NS, "quoted").tableMetadata().schema().sameSchema(schema))
        .isTrue();
  }

  @Test
  public void viewRoutesLeaveTablesAndNativeCreatedViewsUntouched() throws Exception {
    var column =
        new ColumnInfo()
            .name("id")
            .position(0)
            .nullable(true)
            .typeName(ColumnTypeName.LONG)
            .typeText("bigint")
            .typeJson("{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}");
    for (TableType type : List.of(TableType.VIEW, TableType.EXTERNAL)) {
      String name = type == TableType.VIEW ? "native_view" : "data_table";
      var create =
          new CreateTable()
              .catalogName(CAT)
              .schemaName(NS)
              .name(name)
              .tableType(type)
              .columns(List.of(column));
      if (type == TableType.VIEW) {
        create.viewDefinition("select cast(1 as bigint) as id");
      } else {
        create
            .dataSourceFormat(DataSourceFormat.PARQUET)
            .storageLocation(testDirectoryRoot.resolve("data").toUri().toString());
      }
      var before = nativeApi.createTable(create);
      if (type == TableType.VIEW) {
        assertThat(client.viewExists(CAT, NS, name)).isTrue();
        var loaded = client.loadView(CAT, NS, name);
        assertThat(loaded.metadata().uuid()).isEqualTo(before.getTableId());
        assertThat(client.loadView(CAT, NS, name).metadataLocation())
            .isEqualTo(loaded.metadataLocation());
        assertIcebergApiException(() -> client.dropView(CAT, NS, name), 400, "UC Tables API");
      } else {
        assertThat(client.viewExists(CAT, NS, name)).isFalse();
        assertIcebergApiException(() -> client.loadView(CAT, NS, name), 404);
        assertIcebergApiException(() -> client.dropView(CAT, NS, name), 404);
      }
      assertThat(nativeApi.getTable(CAT + "." + NS + "." + name, true, false, false))
          .isEqualTo(before);
    }
    assertThat(client.viewExists(CAT, NS, "missing")).isFalse();
    assertIcebergApiException(() -> client.dropView(CAT, NS, "missing"), 404);
  }

  @Test
  public void nativeViewsAreReadWithoutChangingTheirRowsAndRecreationChangesIdentity()
      throws Exception {
    String fullName = CAT + "." + NS + ".native_read";
    var created =
        nativeApi.createTable(
            nativeRequest(CAT, NS, "native_read", "select cast(1 as bigint) as id"));
    var loaded = client.loadView(CAT, NS, "native_read");
    assertThat(loaded.metadataLocation()).startsWith("uc://views/" + created.getTableId() + "/");
    assertThat(nativeApi.getTable(fullName, true, false, false)).isEqualTo(created);
    nativeApi.deleteTable(fullName);
    assertThat(client.viewExists(CAT, NS, "native_read")).isFalse();
    assertIcebergApiException(() -> client.loadView(CAT, NS, "native_read"), 404);
    var replacement =
        nativeApi.createTable(
            nativeRequest(CAT, NS, "native_read", "select cast(2 as bigint) as id"));
    var recreated = client.loadView(CAT, NS, "native_read");
    assertThat(recreated.metadata().uuid())
        .isEqualTo(replacement.getTableId())
        .isNotEqualTo(created.getTableId());
    assertThat(recreated.metadataLocation()).isNotEqualTo(loaded.metadataLocation());
  }

  @Test
  public void nativeViewsWithUnsupportedResolutionStateReturnAnActionableError() throws Exception {
    int index = 0;
    for (var properties :
        List.of(
            Map.of("view.sqlConfig.spark.sql.caseSensitive", "true"),
            Map.of("view.catalogAndNamespace.numParts", "2"))) {
      String name = "unsupported_" + index++;
      var before =
          nativeApi.createTable(
              nativeRequest(CAT, NS, name, "select cast(1 as bigint) as id")
                  .properties(properties));
      assertThat(client.viewExists(CAT, NS, name)).isTrue();
      assertIcebergApiException(() -> client.loadView(CAT, NS, name), 400);
      assertThat(nativeApi.getTable(CAT + "." + NS + "." + name, true, false, false))
          .isEqualTo(before);
    }
  }

  @Test
  public void nativeOriginCannotBeSelectedThroughUserProperties() throws Exception {
    var before =
        nativeApi.createTable(
            nativeRequest(CAT, NS, "origin", "select cast(1 as bigint) as id")
                .properties(
                    Map.of(
                        "view.iceberg",
                        "true",
                        "view.sqlConfig.spark.sql.session.timeZone",
                        "UTC")));
    assertIcebergApiException(() -> client.loadView(CAT, NS, "origin"), 400);
    assertIcebergApiException(() -> client.dropView(CAT, NS, "origin"), 400, "UC Tables API");
    assertThat(nativeApi.getTable(CAT + "." + NS + ".origin", true, false, false))
        .isEqualTo(before);
  }

  @Test
  public void nativeUserContextCannotRedirectTheUcOrIrcReader() throws Exception {
    nativeApi.createTable(
        nativeRequest(CAT, NS, "user_context", "select cast(1 as bigint) as id")
            .properties(Map.of("view.iceberg.defaultNamespace", "other_schema")));
    assertThat(
            nativeApi
                .getTable(CAT + "." + NS + ".user_context", true, false, false)
                .getProperties())
        .containsEntry("view.iceberg.defaultNamespace", "other_schema");
    assertIcebergApiException(
        () -> client.loadView(CAT, NS, "user_context"),
        400,
        "Unsupported native view resolution property");
  }

  @Test
  public void unicodeViewStorageBoundsReturnRequestErrors() throws Exception {
    String tooLong = Character.toString(0x1f600).repeat(128);
    var invalid =
        org.apache.iceberg.rest.requests.ImmutableCreateViewRequest.builder()
            .from(request("unicode_bound", "spark", "select 1 as id"))
            .properties(Map.of(tooLong, "value"))
            .build();
    assertIcebergApiException(() -> client.createView(CAT, NS, invalid), 400);
    assertApiException(
        () -> nativeApi.getTable(CAT + "." + NS + ".unicode_bound", true, false, false),
        ErrorCode.TABLE_NOT_FOUND,
        "unicode_bound");
  }

  @Test
  public void inconsistentNativeTypesAreRejectedWithoutChangingTheView() throws Exception {
    var request = nativeRequest(CAT, NS, "inconsistent", "select cast(2147483648 as bigint) as id");
    request
        .getColumns()
        .get(0)
        .typeJson("{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}");
    var before = nativeApi.createTable(request);
    assertIcebergApiException(() -> client.loadView(CAT, NS, "inconsistent"), 400, "type");
    assertThat(nativeApi.getTable(CAT + "." + NS + ".inconsistent", true, false, false))
        .isEqualTo(before);
  }

  @Test
  public void viewSnapshotSurvivesAConcurrentDrop() throws Exception {
    var created = client.createView(CAT, NS, request("snapshot", "spark", "select 1 as id"));
    UUID id = UUID.fromString(created.metadata().uuid());
    var before = nativeApi.getTable(CAT + "." + NS + ".snapshot", true, false, false);
    var tables =
        new Repositories(
                testDatabase.sessionFactory(),
                new ServerProperties(serverProperties),
                cloudCredentialVendor)
            .getTableRepository();
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    var dropped = new java.util.concurrent.atomic.AtomicReference<java.util.concurrent.Future<?>>();
    try (var properties =
        org.mockito.Mockito.mockStatic(
            io.unitycatalog.server.persist.PropertyRepository.class,
            org.mockito.Mockito.CALLS_REAL_METHODS)) {
      properties
          .when(
              () ->
                  io.unitycatalog.server.persist.PropertyRepository.findProperties(
                      org.mockito.ArgumentMatchers.any(org.hibernate.Session.class),
                      org.mockito.ArgumentMatchers.eq(id),
                      org.mockito.ArgumentMatchers.eq("table")))
          .thenAnswer(
              invocation -> {
                var writer =
                    executor.submit(
                        () -> {
                          nativeApi.deleteTable(CAT + "." + NS + ".snapshot");
                          return null;
                        });
                dropped.set(writer);
                long deadline =
                    System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
                while (!writer.isDone()
                    && !testDatabase.hasLockWaiter()
                    && System.nanoTime() < deadline) {
                  Thread.sleep(50);
                }
                assertThat(writer.isDone() || testDatabase.hasLockWaiter()).isTrue();
                return invocation.callRealMethod();
              });
      var snapshot = tables.getIcebergView(CAT, NS, "snapshot");
      assertThat(snapshot.getProperties()).isEqualTo(before.getProperties());
      assertThat(snapshot.getColumns()).hasSize(1);
      dropped.get().get(30, java.util.concurrent.TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
    assertApiException(
        () -> nativeApi.getTable(CAT + "." + NS + ".snapshot", true, false, false),
        ErrorCode.TABLE_NOT_FOUND,
        "snapshot");
  }

  @Test
  public void serverOriginIsNotCopiedAndBothDropPathsCleanItUp() throws Exception {
    var created = client.createView(CAT, NS, request("original", "spark", "select 1 as id"));
    var source = nativeApi.getTable(CAT + "." + NS + ".original", true, false, false);
    nativeApi.createTable(
        nativeRequest(CAT, NS, "copied", source.getViewDefinition())
            .columns(source.getColumns())
            .properties(source.getProperties()));
    assertIcebergApiException(() -> client.dropView(CAT, NS, "copied"), 400, "UC Tables API");
    var copy = nativeApi.getTable(CAT + "." + NS + ".copied", true, false, false);
    try (var session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              io.unitycatalog.server.persist.PropertyRepository.findProperties(
                  session, UUID.fromString(copy.getTableId()), "iceberg_view"))
          .isEmpty();
    }
    nativeApi.deleteTable(CAT + "." + NS + ".original");
    try (var session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              io.unitycatalog.server.persist.PropertyRepository.findProperties(
                  session, UUID.fromString(created.metadata().uuid()), "iceberg_view"))
          .isEmpty();
    }
    var replacement = client.createView(CAT, NS, request("original", "spark", "select 2 as id"));
    client.dropView(CAT, NS, "original");
    try (var session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              io.unitycatalog.server.persist.PropertyRepository.findProperties(
                  session, UUID.fromString(replacement.metadata().uuid()), "iceberg_view"))
          .isEmpty();
    }
  }

  @Test
  public void acceptedUnicodeBoundsPersistAndCaseConflictsAreRequestErrors() throws Exception {
    String name = Character.toString(0x1f600).repeat(127) + "a";
    var schema =
        new org.apache.iceberg.Schema(Types.NestedField.optional(1, name, Types.LongType.get()));
    var valid =
        org.apache.iceberg.rest.requests.ImmutableCreateViewRequest.builder()
            .from(request("unicode_valid", "spark", "select cast(1 as bigint) as `" + name + "`"))
            .schema(schema)
            .properties(Map.of(name, "value"))
            .build();
    client.createView(CAT, NS, valid);
    var saved = nativeApi.getTable(CAT + "." + NS + ".unicode_valid", true, false, false);
    assertThat(saved.getProperties()).containsEntry(name, "value");
    assertThat(saved.getColumns()).extracting(ColumnInfo::getName).containsExactly(name);
    var invalid =
        org.apache.iceberg.rest.requests.ImmutableCreateViewRequest.builder()
            .from(request("case_keys", "spark", "select 1 as id"))
            .properties(Map.of("Key", "1", "key", "2"))
            .build();
    assertIcebergApiException(
        () -> client.createView(CAT, NS, invalid), 400, "distinct ignoring case");
  }

  @Test
  public void metricViewsAreExcludedBeforeAnySqlProjection() throws Exception {
    var created = nativeApi.createTable(nativeRequest(CAT, NS, "metric", "select 1 as id"));
    testDatabase
        .sessionFactory()
        .inTransaction(
            session ->
                session
                    .get(TableInfoDAO.class, UUID.fromString(created.getTableId()))
                    .setType(io.unitycatalog.server.model.TableType.METRIC_VIEW.getValue()));
    assertThat(client.viewExists(CAT, NS, "metric")).isFalse();
    assertIcebergApiException(() -> client.loadView(CAT, NS, "metric"), 404);
    assertIcebergApiException(() -> client.dropView(CAT, NS, "metric"), 404);
    assertThat(nativeApi.getTable(CAT + "." + NS + ".metric", true, false, false).getTableType())
        .isEqualTo(TableType.METRIC_VIEW);
  }

  @Test
  public void nativePropertiesRoundTripThroughGetAndList() throws Exception {
    var props = Map.of("view.iceberg.defaultNamespace", "other_schema", "custom", "value");
    var created =
        nativeApi.createTable(
            nativeRequest(CAT, NS, "property_roundtrip", "select cast(1 as bigint) as id")
                .properties(props));
    var patched =
        nativeApi.updateTable(
            CAT + "." + NS + ".property_roundtrip",
            new io.unitycatalog.client.model.UpdateTable().owner(createPatchOwner()));
    assertThat(created.getProperties()).isEqualTo(props);
    assertThat(patched.getProperties()).isEqualTo(props);
    assertThat(created.getViewCreationContext().getDefaultNamespace()).containsExactly(NS);
    assertThat(patched.getViewCreationContext()).isEqualTo(created.getViewCreationContext());
    var got = nativeApi.getTable(CAT + "." + NS + ".property_roundtrip", true, false, false);
    var listed =
        nativeApi.listTables(CAT, NS, 100, null, false).getTables().stream()
            .filter(t -> t.getName().equals("property_roundtrip"))
            .findFirst()
            .orElseThrow();
    assertThat(got.getProperties()).isEqualTo(props);
    assertThat(listed.getProperties()).isEqualTo(props);
  }

  @Test
  public void relativeIrcContextIsServerOwnedAndConsistentAcrossNativeReads() throws Exception {
    var template = request("relative_context", "spark", "select 1 as id");
    var version =
        org.apache.iceberg.view.ImmutableViewVersion.builder()
            .from(template.viewVersion())
            .defaultCatalog(null)
            .defaultNamespace(Namespace.of("source_ns"))
            .build();
    client.createView(
        CAT,
        NS,
        org.apache.iceberg.rest.requests.ImmutableCreateViewRequest.builder()
            .from(template)
            .viewVersion(version)
            .properties(Map.of("comment", "a view"))
            .build());
    var got = nativeApi.getTable(CAT + "." + NS + ".relative_context", true, false, false);
    var listed =
        nativeApi.listTables(CAT, NS, 100, null, false).getTables().stream()
            .filter(t -> t.getName().equals("relative_context"))
            .findFirst()
            .orElseThrow();
    assertThat(got.getViewCreationContext().getDefaultCatalog()).isNull();
    assertThat(got.getViewCreationContext().getDefaultNamespace()).containsExactly("source_ns");
    assertThat(listed.getViewCreationContext()).isEqualTo(got.getViewCreationContext());
    var patched =
        nativeApi.updateTable(
            CAT + "." + NS + ".relative_context",
            new io.unitycatalog.client.model.UpdateTable().owner(createPatchOwner()));
    assertThat(patched.getViewCreationContext()).isEqualTo(got.getViewCreationContext());
    assertThat(patched.getProperties()).isEqualTo(got.getProperties());
    assertThat(got.getComment()).isEqualTo("a view");
    assertThat(got.getProperties()).doesNotContainKeys("view.iceberg.defaultNamespace", "comment");
    assertThat(
            client
                .loadView(CAT, NS, "relative_context")
                .metadata()
                .currentVersion()
                .defaultNamespace())
        .isEqualTo(Namespace.of("source_ns"));
  }

  @Test
  public void nativeCreateCannotSupplyServerOwnedIrcContext() throws Exception {
    var mapper = io.unitycatalog.client.JSON.getDefault().getMapper();
    com.fasterxml.jackson.databind.node.ObjectNode body =
        mapper.valueToTree(
            nativeRequest(CAT, NS, "forged_context", "select cast(1 as bigint) as id"));
    body.set(
        "view_creation_context",
        mapper.readTree(
            "{\"default_catalog\":\"other_catalog\",\"default_namespace\":[\"other_schema\"]}"));
    var response =
        TestUtils.sendRaw(
            serverConfig,
            "POST",
            "/api/2.1/unity-catalog/tables",
            java.util.Optional.of(body.toString()));
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(
            nativeApi
                .getTable(CAT + "." + NS + ".forged_context", true, false, false)
                .getViewCreationContext()
                .getDefaultNamespace())
        .containsExactly(NS);
  }

  private String createPatchOwner() {
    String email = "view-owner@localhost";
    testDatabase
        .sessionFactory()
        .inTransaction(
            session ->
                session.persist(
                    io.unitycatalog.server.persist.dao.UserDAO.builder()
                        .id(UUID.randomUUID())
                        .name(email)
                        .email(email)
                        .state("ENABLED")
                        .createdAt(new java.util.Date())
                        .build()));
    return email;
  }

  @Test
  public void missingPrivateContextDoesNotFallBackToUserProperties() throws Exception {
    var created = client.createView(CAT, NS, request("missing_context", "spark", "select 1 as id"));
    testDatabase
        .sessionFactory()
        .inTransaction(
            session ->
                io.unitycatalog.server.persist.PropertyRepository.findProperties(
                        session, UUID.fromString(created.metadata().uuid()), "iceberg_view")
                    .stream()
                    .filter(p -> p.getKey().equals("default_namespace"))
                    .forEach(session::remove));
    assertIcebergApiException(() -> client.loadView(CAT, NS, "missing_context"), 400, "context");
  }

  @Test
  public void nativeViewContextComesFromSavedSparkProperties() throws Exception {
    var tables =
        new Repositories(
                testDatabase.sessionFactory(),
                new ServerProperties(serverProperties),
                cloudCredentialVendor)
            .getTableRepository();
    var empty = Map.<String, String>of();
    var contexts =
        List.of(
            empty,
            Map.of(
                "view.catalogAndNamespace.numParts",
                "1",
                "view.catalogAndNamespace.part.0",
                "saved"),
            Map.of(
                "view.catalogAndNamespace.numParts",
                "3",
                "view.catalogAndNamespace.part.0",
                "saved",
                "view.catalogAndNamespace.part.1",
                "one",
                "view.catalogAndNamespace.part.2",
                "two"),
            Map.of("view.catalogAndNamespace.numParts", "0"),
            Map.of("view.catalogAndNamespace.numParts", "-1"),
            Map.of("view.catalogAndNamespace.numParts", "invalid"),
            Map.of(
                "view.catalogAndNamespace.numParts",
                "2",
                "view.catalogAndNamespace.part.0",
                "saved"));
    for (int i = 0; i < contexts.size(); i++) {
      String name = "native_context_" + i;
      var props = contexts.get(i);
      var created =
          nativeApi.createTable(
              nativeRequest(CAT, NS, name, "select cast(1 as bigint) as id").properties(props));
      var got = nativeApi.getTable(CAT + "." + NS + "." + name, true, false, false);
      var listed =
          nativeApi.listTables(CAT, NS, 100, null, false).getTables().stream()
              .filter(t -> t.getName().equals(name))
              .findFirst()
              .orElseThrow();
      if (i < 3) {
        assertThat(got.getViewCreationContext().getDefaultCatalog())
            .isEqualTo(i == 0 ? null : "saved");
        assertThat(got.getViewCreationContext().getDefaultNamespace())
            .isEqualTo(i == 0 ? List.of(NS) : i == 1 ? List.of() : List.of("one", "two"));
      } else {
        assertThat(got.getViewCreationContext()).isNull();
      }
      assertThat(created.getViewCreationContext()).isEqualTo(got.getViewCreationContext());
      assertThat(listed.getViewCreationContext()).isEqualTo(got.getViewCreationContext());
      assertThat(got.getProperties()).isEqualTo(props);
      var omitted =
          tables
              .listTables(
                  CAT, NS, java.util.Optional.empty(), java.util.Optional.empty(), true, true)
              .getTables()
              .stream()
              .filter(t -> t.getName().equals(name))
              .findFirst()
              .orElseThrow();
      assertThat(omitted.getViewCreationContext())
          .usingRecursiveComparison()
          .isEqualTo(got.getViewCreationContext());
      assertThat(omitted.getProperties()).isEmpty();
      assertThat(omitted.getColumns()).isEmpty();
    }
  }

  @Test
  public void schemaRenameAllocatesANewProjectedVersion() throws Exception {
    var created =
        nativeApi.createTable(nativeRequest(CAT, NS, "rename_context", "select 1L as id"));
    var before = client.loadView(CAT, NS, "rename_context").metadata();
    var schemas = new SchemasApi(TestUtils.createApiClient(serverConfig));
    schemas.updateSchema(
        CAT + "." + NS, new io.unitycatalog.client.model.UpdateSchema().newName("renamed_schema"));
    var after = client.loadView(CAT, "renamed_schema", "rename_context").metadata();
    assertThat(after.uuid()).isEqualTo(before.uuid());
    assertThat(after.currentVersionId()).isGreaterThan(before.currentVersionId());
    assertThat(after.currentVersion().defaultNamespace()).isEqualTo(Namespace.of("renamed_schema"));
    assertThat(client.loadView(CAT, "renamed_schema", "rename_context").metadata().currentVersion())
        .isEqualTo(after.currentVersion());
    schemas.updateSchema(
        CAT + ".renamed_schema", new io.unitycatalog.client.model.UpdateSchema().newName(NS));
    var returned = client.loadView(CAT, NS, "rename_context").metadata();
    assertThat(returned.currentVersionId()).isGreaterThan(after.currentVersionId());
    assertThat(nativeApi.getTable(CAT + "." + NS + ".rename_context", true, false, false))
        .isEqualTo(created);
  }

  @Test
  public void privateVersionStateRoundTripsSummaryTimestampAndEmptyNamespace() throws Exception {
    var template = request("version_state", "spark", "select 1 as id");
    var version =
        org.apache.iceberg.view.ImmutableViewVersion.builder()
            .from(template.viewVersion())
            .defaultCatalog(null)
            .defaultNamespace(Namespace.empty())
            .timestampMillis(123456L)
            .summary(Map.of("engine-name", "spark", "custom", "value"))
            .build();
    var created =
        client.createView(
            CAT,
            NS,
            org.apache.iceberg.rest.requests.ImmutableCreateViewRequest.builder()
                .from(template)
                .viewVersion(version)
                .build());
    var loaded = client.loadView(CAT, NS, "version_state");
    assertThat(loaded.metadataLocation()).isEqualTo(created.metadataLocation());
    assertThat(loaded.metadata().currentVersion().summary()).isEqualTo(version.summary());
    assertThat(loaded.metadata().currentVersion().timestampMillis()).isEqualTo(123456L);
    assertThat(loaded.metadata().currentVersion().defaultNamespace()).isEqualTo(Namespace.empty());
    assertThat(
            nativeApi
                .getTable(CAT + "." + NS + ".version_state", true, false, false)
                .getViewCreationContext()
                .getDefaultNamespace())
        .isEmpty();
  }

  @Test
  public void nativeProjectionVersionsAreSerializedAndCleanedUp() throws Exception {
    var created =
        nativeApi.createTable(nativeRequest(CAT, NS, "parallel_version", "select 1L as id"));
    assertThat(client.viewExists(CAT, NS, "parallel_version")).isTrue();
    var tables =
        new Repositories(
                testDatabase.sessionFactory(),
                new ServerProperties(serverProperties),
                cloudCredentialVendor)
            .getTableRepository();
    var denied =
        assertThrows(
            BaseException.class,
            () -> tables.loadIcebergViewMetadata(CAT, NS, "parallel_version", UUID.randomUUID()));
    assertThat(denied.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED);
    try (var session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              io.unitycatalog.server.persist.PropertyRepository.findProperties(
                  session, UUID.fromString(created.getTableId()), "iceberg_view"))
          .isEmpty();
    }
    var executor = java.util.concurrent.Executors.newFixedThreadPool(4);
    try {
      var calls = new java.util.ArrayList<java.util.concurrent.Callable<Integer>>();
      for (int i = 0; i < 8; i++) {
        calls.add(() -> client.loadView(CAT, NS, "parallel_version").metadata().currentVersionId());
      }
      for (var future : executor.invokeAll(calls)) {
        assertThat(future.get()).isEqualTo(3);
      }
    } finally {
      executor.shutdownNow();
    }
    var before = client.loadView(CAT, NS, "parallel_version").metadata();
    nativeApi.updateTable(
        CAT + "." + NS + ".parallel_version",
        new io.unitycatalog.client.model.UpdateTable().owner(createPatchOwner()));
    assertThat(client.loadView(CAT, NS, "parallel_version").metadata().currentVersion())
        .isEqualTo(before.currentVersion());
    nativeApi.deleteTable(CAT + "." + NS + ".parallel_version");
    try (var session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              io.unitycatalog.server.persist.PropertyRepository.findProperties(
                  session, UUID.fromString(created.getTableId()), "iceberg_view"))
          .isEmpty();
    }
  }

  @Test
  public void nativeVersionStateRejectsOverflowAndCannotComeFromUserProperties() throws Exception {
    var created =
        nativeApi.createTable(
            nativeRequest(CAT, NS, "version_bounds", "select 1L as id")
                .properties(
                    Map.of(
                        "native_projection_version",
                        "999",
                        "native_projection_signature",
                        "user")));
    assertThat(client.loadView(CAT, NS, "version_bounds").metadata().currentVersionId())
        .isEqualTo(3);
    UUID id = UUID.fromString(created.getTableId());
    for (String value : List.of("not-an-int", "0", Integer.toString(Integer.MAX_VALUE))) {
      testDatabase
          .sessionFactory()
          .inTransaction(
              session -> {
                var rows =
                    io.unitycatalog.server.persist.PropertyRepository.findProperties(
                        session, id, "iceberg_view");
                rows.stream()
                    .filter(p -> p.getKey().equals("native_projection_signature"))
                    .forEach(p -> p.setValue("changed"));
                rows.stream()
                    .filter(p -> p.getKey().equals("native_projection_version"))
                    .forEach(p -> p.setValue(value));
              });
      assertIcebergApiException(
          () -> client.loadView(CAT, NS, "version_bounds"),
          400,
          "Cannot advance private view version");
    }
    testDatabase
        .sessionFactory()
        .inTransaction(
            session ->
                io.unitycatalog.server.persist.PropertyRepository.findProperties(
                        session, id, "iceberg_view")
                    .stream()
                    .filter(p -> p.getKey().equals("native_projection_timestamp"))
                    .forEach(session::remove));
    assertIcebergApiException(
        () -> client.loadView(CAT, NS, "version_bounds"),
        400,
        "Private view version state is incomplete");
    assertThat(nativeApi.getTable(CAT + "." + NS + ".version_bounds", true, false, false))
        .isEqualTo(created);
  }

  @Test
  public void projectedContextIsStableWhileASchemaRenameWaits() throws Exception {
    var created =
        nativeApi.createTable(nativeRequest(CAT, NS, "rename_snapshot", "select 1L as id"));
    UUID id = UUID.fromString(created.getTableId());
    var repositories =
        new Repositories(
            testDatabase.sessionFactory(),
            new ServerProperties(serverProperties),
            cloudCredentialVendor);
    var tables = repositories.getTableRepository();
    var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
    var renamed = new java.util.concurrent.atomic.AtomicReference<java.util.concurrent.Future<?>>();
    try (var properties =
        org.mockito.Mockito.mockStatic(
            io.unitycatalog.server.persist.PropertyRepository.class,
            org.mockito.Mockito.CALLS_REAL_METHODS)) {
      properties
          .when(
              () ->
                  io.unitycatalog.server.persist.PropertyRepository.findProperties(
                      org.mockito.ArgumentMatchers.any(org.hibernate.Session.class),
                      org.mockito.ArgumentMatchers.eq(id),
                      org.mockito.ArgumentMatchers.eq("table")))
          .thenAnswer(
              invocation -> {
                if (renamed.get() == null) {
                  var writer =
                      executor.submit(
                          () -> {
                            // A deliberately blocked rename must outlive the HTTP deadline.
                            try (var ignored =
                                ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/"))
                                    .push()) {
                              repositories
                                  .getSchemaRepository()
                                  .updateSchema(
                                      CAT + "." + NS,
                                      new io.unitycatalog.server.model.UpdateSchema()
                                          .newName("renamed_snapshot"));
                            }
                            return null;
                          });
                  renamed.set(writer);
                  long deadline =
                      System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
                  boolean waiting = testDatabase.hasLockWaiter();
                  while (!writer.isDone() && !waiting && System.nanoTime() < deadline) {
                    Thread.sleep(100);
                    waiting = testDatabase.hasLockWaiter();
                  }
                  if (writer.isDone()) {
                    writer.get();
                  }
                  assertThat(waiting).isTrue();
                }
                return invocation.callRealMethod();
              });
      var before = tables.loadIcebergViewMetadata(CAT, NS, "rename_snapshot", id);
      assertThat(before.currentVersion().defaultNamespace()).isEqualTo(Namespace.of(NS));
      renamed.get().get(30, java.util.concurrent.TimeUnit.SECONDS);
      var after = client.loadView(CAT, "renamed_snapshot", "rename_snapshot").metadata();
      assertThat(after.currentVersionId()).isGreaterThan(before.currentVersionId());
      assertThat(after.currentVersion().defaultNamespace())
          .isEqualTo(Namespace.of("renamed_snapshot"));
    } finally {
      executor.shutdownNow();
    }
  }
}
