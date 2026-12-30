package io.unitycatalog.server.sdk.delta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.ApiResponse;
import io.unitycatalog.client.delta.model.DeltaErrorType;
import io.unitycatalog.client.delta.model.DeltaLoadTableResponse;
import io.unitycatalog.client.delta.model.DeltaRenameTableRequest;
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
import java.util.Date;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.hibernate.Session;
import org.hibernate.Transaction;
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
    // Needed to plant a Parquet table and views, which the Delta API cannot create.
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

    // A non-Delta table or view is rejected before the same-name no-op and the name-taken conflict,
    // and left in place.
    for (TableInfo rejected :
        createNonDeltaEntries(testDirectoryRoot.resolve("external").toString(), tableOperations)) {
      for (String newName : new String[] {unusedTarget, rejected.getName(), existingTarget}) {
        TestUtils.assertDeltaApiException(
            () ->
                deltaTablesApi.renameTable(
                    TestUtils.CATALOG_NAME,
                    TestUtils.SCHEMA_NAME,
                    rejected.getName(),
                    new DeltaRenameTableRequest().newName(newName)),
            DeltaErrorType.UNSUPPORTED_TABLE_FORMAT_EXCEPTION,
            "Table is not a Delta table: " + TestUtils.SCHEMA_FULL_NAME + "." + rejected.getName());
      }
      TableInfo stored =
          tableOperations.getTable(TestUtils.SCHEMA_FULL_NAME + "." + rejected.getName());
      assertThat(stored.getTableId()).isEqualTo(rejected.getTableId());
    }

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

    // Plant an old updated time and a different updater, so the rename must overwrite both.
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      Transaction transaction = session.beginTransaction();
      TestDatabase.setColumn(
          session,
          TableInfoDAO.class,
          originalTable.getMetadata().getTableUuid(),
          "updatedAt",
          new Date(1_000L));
      TestDatabase.setColumn(
          session,
          TableInfoDAO.class,
          originalTable.getMetadata().getTableUuid(),
          "updatedBy",
          "planted@example.com");
      transaction.commit();
    }
    DeltaLoadTableResponse planted =
        deltaTablesApi.loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, source);
    assertThat(planted.getMetadata().getUpdatedTime()).isEqualTo(1_000L);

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
    // The rename stamps a new updated time (and so a new etag) and the caller as updater.
    assertThat(renamedTable.getMetadata().getUpdatedTime()).isGreaterThan(1_000L);
    assertThat(renamedTable.getMetadata().getEtag()).isNotEqualTo(planted.getMetadata().getEtag());
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(
              session
                  .get(TableInfoDAO.class, originalTable.getMetadata().getTableUuid())
                  .getUpdatedBy())
          .isNotEqualTo("planted@example.com");
    }

    TestUtils.assertDeltaApiException(
        () -> deltaTablesApi.loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, source),
        DeltaErrorType.NO_SUCH_TABLE_EXCEPTION,
        "Table not found");

    // An EXTERNAL Delta table can be renamed too.
    TableInfo external =
        createTestingTable(
            "externalSource",
            TableType.EXTERNAL,
            Optional.of(testDirectoryRoot.resolve("externalSource").toString()),
            tableOperations);
    deltaTablesApi.renameTable(
        TestUtils.CATALOG_NAME,
        TestUtils.SCHEMA_NAME,
        external.getName(),
        new DeltaRenameTableRequest().newName("externalTarget"));
    assertThat(
            tableOperations.getTable(TestUtils.SCHEMA_FULL_NAME + ".externalTarget").getTableId())
        .isEqualTo(external.getTableId());

    // Renames that race a concurrent write, each on its own tables in the same schema.
    assertRenameLosingToADropIsNotFound();
    assertRenameLosingToARenameIsNotFound();
    assertRenameAfterACommitKeepsTheCommittedMetadataLocation();
    assertRenameSeesTargetCommittedWhileWaitingForSourceLock();
  }

  /** A rename that waits for a concurrent drop gets 404, not a 500. */
  private void assertRenameLosingToADropIsNotFound() throws Exception {
    Handle table = createDeltaManaged("renameLoserSource", Map.of());
    AtomicBoolean waited = new AtomicBoolean();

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
                () -> waited.set(true),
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
    assertThat(waited).isTrue();
  }

  /**
   * A rename that waits while another rename of the same table commits gets 404. The held write
   * renames the table without taking the schema lock, so the waiting rename passes the name lookup
   * and blocks on the table-row lock; the id-and-old-name predicate must then match nothing. A real
   * concurrent rename blocks on the schema lock first and gets 404 from the name lookup.
   */
  private void assertRenameLosingToARenameIsNotFound() throws Exception {
    Handle table = createDeltaManaged("renameWinnerSource", Map.of());
    AtomicBoolean waited = new AtomicBoolean();

    TestUtils.assertDeltaApiException(
        () ->
            runBlockedByHeldWrite(
                held ->
                    TestDatabase.setColumn(
                        held, TableInfoDAO.class, table.tableId(), "name", "renameWinnerTarget"),
                () -> waited.set(true),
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
    assertThat(waited).isTrue();

    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.get(TableInfoDAO.class, table.tableId()).getName())
          .isEqualTo("renameWinnerTarget");
    }
  }

  /** A commit that lands while a rename waits keeps the metadata location it wrote. */
  private void assertRenameAfterACommitKeepsTheCommittedMetadataLocation() throws Exception {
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
  private void assertRenameSeesTargetCommittedWhileWaitingForSourceLock() throws Exception {
    Handle source = createDeltaManaged("renameRaceSource", Map.of());
    Handle other = createDeltaManaged("renameRaceOther", Map.of());
    AtomicBoolean waited = new AtomicBoolean();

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
                () -> waited.set(true),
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
    assertThat(waited).isTrue();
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
