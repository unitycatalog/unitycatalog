package io.unitycatalog.server.base.table;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.hibernate.Session;
import org.hibernate.Transaction;
import org.junit.jupiter.api.Test;

/**
 * Abstract base class that provides some test cases for table CRUD operations in Unity Catalog.
 *
 * <p>This class extends {@link BaseTableCRUDTestEnv} and implements test suite that verifies the
 * correct behavior of table operations including creation, retrieval, update, and deletion. It is
 * derived by both CliTableCRUDTest and SdkTableCRUDTest which would exercise CLI and SDK with the
 * test cases defined in this base class.
 */
public abstract class BaseTableCRUDTest extends BaseTableCRUDTestEnv {

  @Test
  public void testTableCRUD() throws IOException, ApiException {
    assertThatThrownBy(() -> tableOperations.getTable(TestUtils.TABLE_FULL_NAME))
        .isInstanceOf(Exception.class);

    // Create and verify a table
    TableInfo createdTable = createAndVerifyExternalTable();

    // Get table and verify columns
    TableInfo retrievedTable = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    verifyTableInfo(retrievedTable, createdTable);

    // Create multiple tables and verify pagination
    List<TableInfo> createdTables = createMultipleTestingTables(111);
    verifyTablePagination();
    // Sort and verify tables
    verifyTableSorting();
    // Clean up list tables
    cleanUpTables(createdTables);

    // Test delete table functionality
    testDeleteTable();

    // Test managed table creation and verify
    createAndVerifyManagedTable();

    // Test schema update and deletion scenarios
    testTableAfterSchemaUpdateAndDeletion();
  }

  /** A table create that waits for a delete of its schema finds no schema and leaves no orphan. */
  @Test
  public void createRacingASchemaDeleteFindsNoSchema() throws Exception {
    UUID id = UUID.fromString(schemaId);

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> deleteRow(held, SchemaInfoDAO.class, id),
                () ->
                    createTestingTable(
                        TestUtils.TABLE_NAME,
                        TableType.EXTERNAL,
                        Optional.of(
                            Files.createTempDirectory(testDirectoryRoot, "table").toString()),
                        tableOperations)),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found");

    assertThat(countChildren(TableInfoDAO.class, "schemaId", id)).isZero();
  }

  /** A table create that waits for a rename of its schema finds no schema and leaves no orphan. */
  @Test
  public void createRacingASchemaRenameFindsNoSchema() throws Exception {
    UUID id = UUID.fromString(schemaId);

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, SchemaInfoDAO.class, id, "name", "renamed_schema"),
                () ->
                    createTestingTable(
                        TestUtils.TABLE_NAME,
                        TableType.EXTERNAL,
                        Optional.of(
                            Files.createTempDirectory(testDirectoryRoot, "table").toString()),
                        tableOperations)),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found");

    assertThat(countChildren(TableInfoDAO.class, "schemaId", id)).isZero();
  }

  /**
   * Creates in one schema share its lock: on PostgreSQL and MySQL a create does not wait for the
   * lock another create holds. H2 has no shared row lock, so there the second create waits for the
   * first to commit.
   */
  @Test
  public void createsInOneSchemaShareTheSchemaLock() throws Exception {
    UUID id = UUID.fromString(schemaId);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Session held = testDatabase.sessionFactory().openSession()) {
      Transaction transaction = held.beginTransaction();
      // Like a create in flight: it holds the schema row shared.
      lockShared(held, SchemaInfoDAO.class, id);
      Future<TableInfo> create =
          executor.submit(
              () ->
                  createTestingTable(
                      TestUtils.TABLE_NAME,
                      TableType.EXTERNAL,
                      Optional.of(Files.createTempDirectory(testDirectoryRoot, "table").toString()),
                      tableOperations));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!create.isDone() && !testDatabase.hasLockWaiter() && System.nanoTime() < deadline) {
        Thread.sleep(100);
      }
      assertThat(create.isDone()).isEqualTo(SupportedDatabase.selected() != SupportedDatabase.H2);
      transaction.commit();
      assertThat(create.get(30, TimeUnit.SECONDS).getName()).isEqualTo(TestUtils.TABLE_NAME);
    } finally {
      executor.shutdownNow();
    }
  }

  private void verifyTableInfo(TableInfo retrievedTable, TableInfo expectedTable) {
    assertThat(retrievedTable).isEqualTo(expectedTable);
    Collection<ColumnInfo> columns = retrievedTable.getColumns();
    assertThat(columns)
        .hasSize(2)
        .extracting(ColumnInfo::getName)
        .as("Table should contain two columns with names '%s' and '%s'", "as_int", "as_string")
        .contains("as_int", "as_string");
  }

  private void verifyTablePagination() throws ApiException {
    Iterable<TableInfo> tables =
        tableOperations.listTables(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, Optional.empty());
    assertThat(tables).hasSize(100);

    // Test list tables with page token
    tables =
        tableOperations.listTables(
            TestUtils.CATALOG_NAME,
            TestUtils.SCHEMA_NAME,
            Optional.of(TestUtils.TABLE_NAME + "_1"));
    assertThat(tables).noneMatch(table -> table.getName().equals(TestUtils.TABLE_NAME + "_1"));
  }

  private void verifyTableSorting() throws ApiException {
    Iterable<TableInfo> tables =
        tableOperations.listTables(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, Optional.empty());
    List<TableInfo> sortedTables = new ArrayList<>();
    tables.forEach(sortedTables::add);
    assertThat(sortedTables).isSortedAccordingTo(Comparator.comparing(TableInfo::getName));
  }

  private void cleanUpTables(List<TableInfo> tables) {
    tables.forEach(
        table -> {
          try {
            tableOperations.deleteTable(
                TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NAME + "." + table.getName());
          } catch (ApiException e) {
            fail("Failed to delete table: " + e.getMessage());
          }
        });
  }

  private void testDeleteTable() throws ApiException {
    tableOperations.deleteTable(TestUtils.TABLE_FULL_NAME);
    assertThatThrownBy(() -> tableOperations.getTable(TestUtils.TABLE_FULL_NAME))
        .isInstanceOf(Exception.class);
  }

  private void testTableAfterSchemaUpdateAndDeletion() throws ApiException {
    TableInfo tableBeforeSchemaUpdate = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    schemaOperations.updateSchema(
        TestUtils.SCHEMA_FULL_NAME,
        new UpdateSchema()
            .newName(TestUtils.SCHEMA_NEW_NAME)
            .comment(TestUtils.SCHEMA_NEW_COMMENT));

    TableInfo tableAfterSchemaUpdate =
        tableOperations.getTable(
            TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NEW_NAME + "." + TestUtils.TABLE_NAME);
    assertThat(tableAfterSchemaUpdate.getTableId()).isEqualTo(tableBeforeSchemaUpdate.getTableId());

    assertThatThrownBy(
            () ->
                schemaOperations.deleteSchema(
                    TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NEW_NAME, Optional.of(false)))
        .isInstanceOf(Exception.class);

    String newTableFullName =
        TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NEW_NAME + "." + TestUtils.TABLE_NAME;
    schemaOperations.deleteSchema(
        TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NEW_NAME, Optional.of(true));
    assertThatThrownBy(() -> tableOperations.getTable(newTableFullName))
        .isInstanceOf(Exception.class);
    assertThatThrownBy(
            () ->
                schemaOperations.getSchema(
                    TestUtils.CATALOG_NAME + "." + TestUtils.SCHEMA_NEW_NAME))
        .isInstanceOf(Exception.class);
  }

  protected List<TableInfo> createMultipleTestingTables(int numberOfTables) {
    List<TableInfo> createdTables = new ArrayList<>();
    for (int i = numberOfTables; i > 0; i--) {
      String tableName = TestUtils.TABLE_NAME + "_" + i;
      String storageLocation = testDirectoryRoot + "/" + tableName;
      createdTables.add(
          createTestingTable(
              tableName, TableType.EXTERNAL, Optional.of(storageLocation), tableOperations));
    }
    return createdTables;
  }
}
