package io.unitycatalog.server.sdk.delta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.ApiResponse;
import io.unitycatalog.client.delta.model.DeltaErrorType;
import io.unitycatalog.client.delta.model.DeltaLoadTableResponse;
import io.unitycatalog.client.delta.model.DeltaRenameTableRequest;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.delta.DeltaBaseTableCRUDTestEnv;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.base.table.TableOperations;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Map;
import java.util.Optional;
import org.hibernate.Session;
import org.junit.jupiter.api.Test;

/**
 * E2E tests for the Delta REST Catalog {@code POST .../rename} endpoint (204 on success, 404 when
 * the source table is missing, 409 when the target name already exists).
 */
public class SdkRenameTableTest extends DeltaBaseTableCRUDTestEnv {

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig serverConfig) {
    return new SdkSchemaOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected TableOperations createTableOperations(ServerConfig serverConfig) {
    // Needed to plant a Parquet EXTERNAL table, which the Delta API cannot create.
    return new SdkTableOperations(TestUtils.createApiClient(serverConfig));
  }

  @Test
  public void testRenameTableEndpoint() throws Exception {
    String source = "renameSource";
    String existingTarget = "existingTarget";
    String missingSource = "missingSource";
    String unusedTarget = "unusedTarget";

    // Missing or blank target names return 400 before source lookup.
    for (String newName : new String[] {null, "", " ", "\t"}) {
      assertThatThrownBy(
              () ->
                  deltaTablesApi.renameTable(
                      TestUtils.CATALOG_NAME,
                      TestUtils.SCHEMA_NAME,
                      source,
                      new DeltaRenameTableRequest().newName(newName)))
          .isInstanceOfSatisfying(
              ApiException.class,
              e -> {
                assertThat(e.getCode()).isEqualTo(400);
                assertThat(e.getMessage()).contains("New table name is required");
              });
    }

    // A missing source returns 404 whether the target is unused, unchanged, or already exists.
    createDeltaManaged(existingTarget, Map.of());
    for (String newName : new String[] {unusedTarget, missingSource, existingTarget}) {
      TestUtils.assertDeltaApiException(
          () ->
              deltaTablesApi.renameTable(
                  TestUtils.CATALOG_NAME,
                  TestUtils.SCHEMA_NAME,
                  missingSource,
                  new DeltaRenameTableRequest().newName(newName)),
          DeltaErrorType.NO_SUCH_TABLE_EXCEPTION,
          "Table not found");
    }

    // A non-Delta table is rejected before the same-name no-op and the name-taken conflict,
    // and left in place.
    TableInfo parquet =
        createTestingTable(
            "parquetSource",
            TableType.EXTERNAL,
            Optional.of(testDirectoryRoot.resolve("external").toString()),
            DataSourceFormat.PARQUET,
            tableOperations);
    for (String newName : new String[] {unusedTarget, parquet.getName(), existingTarget}) {
      TestUtils.assertDeltaApiException(
          () ->
              deltaTablesApi.renameTable(
                  TestUtils.CATALOG_NAME,
                  TestUtils.SCHEMA_NAME,
                  parquet.getName(),
                  new DeltaRenameTableRequest().newName(newName)),
          DeltaErrorType.UNSUPPORTED_TABLE_FORMAT_EXCEPTION,
          "Table is not a Delta table");
    }
    assertThat(
            tableOperations
                .getTable(
                    String.join(
                        ".", TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, parquet.getName()))
                .getTableId())
        .isEqualTo(parquet.getTableId());

    createDeltaManaged(source, Map.of());
    DeltaLoadTableResponse originalTable =
        deltaTablesApi.loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, source);

    // Renaming to an existing target returns 409.
    TestUtils.assertDeltaApiException(
        () ->
            deltaTablesApi.renameTable(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                source,
                new DeltaRenameTableRequest().newName(existingTarget)),
        DeltaErrorType.ALREADY_EXISTS_EXCEPTION,
        "already exists");

    // Renaming a table to its current name is a no-op.
    ApiResponse<Void> noOpResponse =
        deltaTablesApi.renameTableWithHttpInfo(
            TestUtils.CATALOG_NAME,
            TestUtils.SCHEMA_NAME,
            source,
            new DeltaRenameTableRequest().newName(source));
    assertThat(noOpResponse.getStatusCode()).isEqualTo(204);

    DeltaLoadTableResponse afterNoOp =
        deltaTablesApi.loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, source);
    assertTableStateUnchanged(originalTable, afterNoOp);
    assertThat(afterNoOp.getMetadata().getUpdatedTime())
        .isEqualTo(originalTable.getMetadata().getUpdatedTime());
    assertThat(afterNoOp.getMetadata().getEtag()).isEqualTo(originalTable.getMetadata().getEtag());

    // A successful rename preserves table state and removes the old name.
    ApiResponse<Void> renameResponse =
        deltaTablesApi.renameTableWithHttpInfo(
            TestUtils.CATALOG_NAME,
            TestUtils.SCHEMA_NAME,
            source,
            new DeltaRenameTableRequest().newName(unusedTarget));
    assertThat(renameResponse.getStatusCode()).isEqualTo(204);

    DeltaLoadTableResponse renamedTable =
        deltaTablesApi.loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, unusedTarget);
    assertTableStateUnchanged(afterNoOp, renamedTable);

    TestUtils.assertDeltaApiException(
        () -> deltaTablesApi.loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, source),
        DeltaErrorType.NO_SUCH_TABLE_EXCEPTION,
        "Table not found");
  }

  /** A rename that waits for a concurrent drop gets 404, not a 500. */
  @Test
  public void renameLosingToADropIsNotFound() throws Exception {
    Handle table = createDeltaManaged("renameLoserSource", Map.of());

    TestUtils.assertDeltaApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  held.createMutationQuery("delete from ColumnInfoDAO where table.id = :id")
                      .setParameter("id", table.tableId())
                      .executeUpdate();
                  held.createMutationQuery("delete from TableInfoDAO where id = :id")
                      .setParameter("id", table.tableId())
                      .executeUpdate();
                },
                () -> {
                  deltaTablesApi.renameTable(
                      TestUtils.CATALOG_NAME,
                      TestUtils.SCHEMA_NAME,
                      "renameLoserSource",
                      new DeltaRenameTableRequest().newName("renameLoserTarget"));
                  return null;
                }),
        DeltaErrorType.NO_SUCH_TABLE_EXCEPTION,
        "Table not found");
  }

  /** A rename that waits while another rename of the same table commits gets 404. */
  @Test
  public void renameLosingToARenameIsNotFound() throws Exception {
    Handle table = createDeltaManaged("renameWinnerSource", Map.of());

    TestUtils.assertDeltaApiException(
        () ->
            runBlockedByHeldWrite(
                held ->
                    TestDatabase.setColumn(
                        held, TableInfoDAO.class, table.tableId(), "name", "renameWinnerTarget"),
                () -> {
                  deltaTablesApi.renameTable(
                      TestUtils.CATALOG_NAME,
                      TestUtils.SCHEMA_NAME,
                      "renameWinnerSource",
                      new DeltaRenameTableRequest().newName("renameLoserTarget2"));
                  return null;
                }),
        DeltaErrorType.NO_SUCH_TABLE_EXCEPTION,
        "Table not found");

    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.get(TableInfoDAO.class, table.tableId()).getName())
          .isEqualTo("renameWinnerTarget");
    }
  }

  /** A commit that lands while a rename waits keeps the metadata location it wrote. */
  @Test
  public void renameAfterACommitKeepsTheCommittedMetadataLocation() throws Exception {
    Handle table = createDeltaManaged("renameCommitSource", Map.of());
    String committedLocation = "file:///committed/metadata.json";

    runBlockedByHeldWrite(
        held ->
            held.createMutationQuery(
                    "update TableInfoDAO set icebergMetadataLocation = :location where id = :id")
                .setParameter("location", committedLocation)
                .setParameter("id", table.tableId())
                .executeUpdate(),
        () ->
            deltaTablesApi.renameTableWithHttpInfo(
                TestUtils.CATALOG_NAME,
                TestUtils.SCHEMA_NAME,
                "renameCommitSource",
                new DeltaRenameTableRequest().newName("renameCommitTarget")));

    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      TableInfoDAO renamed = session.get(TableInfoDAO.class, table.tableId());
      assertThat(renamed.getName()).isEqualTo("renameCommitTarget");
      assertThat(renamed.getIcebergMetadataLocation()).isEqualTo(committedLocation);
    }
  }

  /** A rename that waits for the source lock must see a target name taken in the meantime. */
  @Test
  public void renameSeesTargetCommittedWhileWaitingForSourceLock() throws Exception {
    Handle source = createDeltaManaged("renameRaceSource", Map.of());
    Handle other = createDeltaManaged("renameRaceOther", Map.of());

    TestUtils.assertDeltaApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  TestDatabase.setColumn(
                      held,
                      TableInfoDAO.class,
                      source.tableId(),
                      "icebergMetadataLocation",
                      "file:///held/metadata.json");
                  TestDatabase.setColumn(
                      held, TableInfoDAO.class, other.tableId(), "name", "renameRaceTarget");
                },
                () -> {
                  deltaTablesApi.renameTable(
                      TestUtils.CATALOG_NAME,
                      TestUtils.SCHEMA_NAME,
                      "renameRaceSource",
                      new DeltaRenameTableRequest().newName("renameRaceTarget"));
                  return null;
                }),
        DeltaErrorType.ALREADY_EXISTS_EXCEPTION,
        "already exists");
  }

  private static void assertTableStateUnchanged(
      DeltaLoadTableResponse originalTable, DeltaLoadTableResponse currentTable) {
    assertThat(currentTable.getMetadata().getTableUuid())
        .isEqualTo(originalTable.getMetadata().getTableUuid());
    assertThat(currentTable.getMetadata().getLocation())
        .isEqualTo(originalTable.getMetadata().getLocation());
    assertThat(currentTable.getMetadata().getCreatedTime())
        .isEqualTo(originalTable.getMetadata().getCreatedTime());
    assertThat(currentTable.getMetadata().getProperties())
        .isEqualTo(originalTable.getMetadata().getProperties());
    assertThat(currentTable.getCommits()).isEqualTo(originalTable.getCommits());
    assertThat(currentTable.getLatestTableVersion())
        .isEqualTo(originalTable.getLatestTableVersion());
  }
}
