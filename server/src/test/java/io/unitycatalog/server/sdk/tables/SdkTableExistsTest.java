package io.unitycatalog.server.sdk.tables;

import static io.unitycatalog.server.utils.TestUtils.assertHttpApiException;
import static io.unitycatalog.server.utils.TestUtils.sendRawGet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.api.SchemasApi;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.CreateStagingTable;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.Dependency;
import io.unitycatalog.client.model.DependencyList;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.TableDependency;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.server.auth.TableHierarchy;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.base.table.BaseTableCRUDTestEnv;
import io.unitycatalog.server.base.table.TableOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.SneakyThrows;
import org.hibernate.SessionFactory;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Exercises the table existence contract through the generated client and HTTP server. */
public class SdkTableExistsTest extends BaseTableCRUDTestEnv {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String TABLES_PATH = "/api/2.1/unity-catalog/tables/";

  private TablesApi tablesApi;

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig config) {
    return new SdkSchemaOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected TableOperations createTableOperations(ServerConfig config) {
    tablesApi = new TablesApi(TestUtils.createApiClient(config));
    return new SdkTableOperations(TestUtils.createApiClient(config));
  }

  @Test
  void tableExistsTracksPersistedManagedAndExternalTables() throws Exception {
    for (String missingName :
        List.of(
            "missing_catalog.missing_schema.missing_table",
            TestUtils.CATALOG_NAME + ".missing_schema.missing_table",
            TestUtils.SCHEMA_FULL_NAME + ".issue$absent",
            TestUtils.TABLE_FULL_NAME)) {
      assertExists(missingName, false);
    }

    tablesApi.createStagingTable(
        new CreateStagingTable()
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .name("staging_only"));
    assertExists(TestUtils.SCHEMA_FULL_NAME + ".staging_only", false);

    for (TableType tableType : List.of(TableType.EXTERNAL, TableType.MANAGED)) {
      TableInfo created =
          createTestingTable(
              TestUtils.TABLE_NAME,
              tableType,
              tableType == TableType.EXTERNAL
                  ? Optional.of(Files.createTempDirectory(testDirectoryRoot, "external").toString())
                  : Optional.empty(),
              tableType == TableType.EXTERNAL ? DataSourceFormat.CSV : DataSourceFormat.DELTA,
              tableOperations);
      assertThat(tableOperations.getTable(TestUtils.TABLE_FULL_NAME).getTableId())
          .isEqualTo(created.getTableId());
      assertExists(TestUtils.TABLE_FULL_NAME, true);
      assertExists("missing_catalog." + TestUtils.SCHEMA_NAME + "." + TestUtils.TABLE_NAME, false);
      assertExists(TestUtils.CATALOG_NAME + ".missing_schema." + TestUtils.TABLE_NAME, false);
      tableOperations.deleteTable(TestUtils.TABLE_FULL_NAME);
      assertExists(TestUtils.TABLE_FULL_NAME, false);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = TableType.class,
      names = {"VIEW", "METRIC_VIEW"})
  void tableExistsTracksViewsWithoutAuthorization(TableType type) throws Exception {
    TableInfo source = createAndVerifyExternalTable();
    String name = TestUtils.SCHEMA_FULL_NAME + ".test_view";
    tablesApi.createTable(
        new CreateTable()
            .name("test_view")
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .tableType(type)
            .columns(source.getColumns())
            .viewDefinition("SELECT * FROM " + TestUtils.TABLE_FULL_NAME)
            .viewDependencies(
                new DependencyList()
                    .dependencies(
                        List.of(
                            new Dependency()
                                .table(
                                    new TableDependency()
                                        .tableFullName(TestUtils.TABLE_FULL_NAME))))));
    assertExists(name, true);
    tablesApi.deleteTable(name);
    assertExists(name, false);
  }

  @ParameterizedTest
  @EnumSource(
      value = SecurableType.class,
      names = {"CATALOG", "SCHEMA", "TABLE"})
  void tableExistsAcceptsStoredLegacyNames(SecurableType type) throws Exception {
    TableInfo created = createAndVerifyExternalTable();
    String[] parts = {TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME};
    TransactionManager.executeWithTransaction(
        hibernateConfigurator.getSessionFactory(),
        session -> {
          TableInfoDAO table =
              session.get(TableInfoDAO.class, UUID.fromString(created.getTableId()));
          SchemaInfoDAO schema = session.get(SchemaInfoDAO.class, table.getSchemaId());
          switch (type) {
            case CATALOG -> {
              parts[0] += " archive";
              session.get(CatalogInfoDAO.class, schema.getCatalogId()).setName(parts[0]);
            }
            case SCHEMA -> {
              parts[1] += " archive";
              schema.setName(parts[1]);
            }
            case TABLE -> {
              parts[2] += " archive";
              table.setName(parts[2]);
            }
            default -> throw new IllegalArgumentException("Unexpected scope: " + type);
          }
          return null;
        },
        "Retain legacy object name",
        false);
    String name = String.join(".", parts);
    assertThat(tableOperations.getTable(name).getTableId()).isEqualTo(created.getTableId());
    assertExists(name, true);
  }

  @Test
  void tableExistsRejectsMalformedNames() throws Exception {
    for (String encodedName :
        List.of(
            "table",
            "catalog.table",
            "catalog.schema.table.extra",
            ".schema.table",
            "catalog..table",
            "catalog.schema.",
            "catalog.schema.bad%20name",
            "catalog.schema.bad%2Fname",
            "catalog.schema." + "a".repeat(256),
            "bad%20name.schema.table",
            "catalog.bad%2Fname.table",
            "a".repeat(256) + ".schema.table",
            "catalog." + "a".repeat(256) + ".table")) {
      assertHttpApiException(
          sendRawGet(serverConfig, TABLES_PATH + encodedName + "/exists"),
          ErrorCode.INVALID_ARGUMENT);
    }

    // Armeria rejects encoded control characters before routing to the service.
    for (String encodedControl : List.of("%00", "%0A")) {
      HttpResponse<String> response =
          sendRawGet(
              serverConfig, TABLES_PATH + "catalog.schema.bad" + encodedControl + "name/exists");
      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(response.body()).isEqualTo("Status: 400\nDescription: Invalid request path\n");
    }
  }

  @Test
  void hierarchyLookupDoesNotCombineNamesAcrossConcurrentRenames() throws Exception {
    TableInfo created = createAndVerifyExternalTable();
    Repositories repositories =
        new Repositories(
            hibernateConfigurator.getSessionFactory(),
            new ServerProperties(serverProperties),
            mock(CloudCredentialVendor.class));
    var catalog = repositories.getCatalogRepository().getCatalog(TestUtils.CATALOG_NAME);
    var schema = repositories.getSchemaRepository().getSchema(TestUtils.SCHEMA_FULL_NAME);
    assertThat(
            repositories
                .getTableRepository()
                .findTableHierarchy(
                    TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME))
        .contains(
            new TableHierarchy(
                UUID.fromString(catalog.getId()), catalog.getName(),
                UUID.fromString(schema.getSchemaId()), schema.getName(),
                UUID.fromString(created.getTableId()), created.getName()));

    AtomicBoolean renamed = new AtomicBoolean();
    SessionFactory lookupFactory = mock(SessionFactory.class);
    when(lookupFactory.openSession())
        .thenAnswer(
            invocation ->
                hibernateConfigurator
                    .getSessionFactory()
                    .withOptions()
                    .statementInspector(
                        (StatementInspector)
                            sql -> {
                              if (sql.contains("uc_tables") && renamed.compareAndSet(false, true)) {
                                renameSchemaAndTable(created.getTableId());
                              }
                              return sql;
                            })
                    .openSession());
    TableRepository tables =
        new TableRepository(
            repositories,
            lookupFactory,
            new ServerProperties(serverProperties),
            UnityCatalogMetrics.noop());

    assertThat(
            tables.findTableHierarchy(
                TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, "never_existed"))
        .isEmpty();
    assertThat(renamed).isTrue();
    assertThat(
            tableOperations
                .getTable(TestUtils.CATALOG_NAME + ".renamed_schema.never_existed")
                .getTableId())
        .isEqualTo(created.getTableId());
    assertExists(TestUtils.SCHEMA_FULL_NAME + ".never_existed", false);
  }

  @SneakyThrows
  private void renameSchemaAndTable(String tableId) {
    new SchemasApi(TestUtils.createApiClient(serverConfig))
        .updateSchema(TestUtils.SCHEMA_FULL_NAME, new UpdateSchema().newName("renamed_schema"));
    TransactionManager.executeWithTransaction(
        hibernateConfigurator.getSessionFactory(),
        session -> {
          session.get(TableInfoDAO.class, UUID.fromString(tableId)).setName("never_existed");
          return null;
        },
        "Rename table in test",
        false);
  }

  private void assertExists(String fullName, boolean expected) throws Exception {
    assertThat(tablesApi.tableExists(fullName).getTableExists()).isEqualTo(expected);
    HttpResponse<String> response =
        sendRawGet(serverConfig, TABLES_PATH + fullName.replace(" ", "%20") + "/exists");
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(MAPPER.readTree(response.body()))
        .isEqualTo(MAPPER.createObjectNode().put("table_exists", expected));
  }
}
