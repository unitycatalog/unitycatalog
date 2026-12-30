package io.unitycatalog.spark;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.createApiClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Checks that one {@link UCSingleCatalog#alterTable} call on a managed Delta table either applies
 * all of its changes or none of them. Delta runs each kind of change as its own commit, so a call
 * that mixes kinds must be rejected before any of them is committed.
 */
public class DeltaAlterTableAtomicityTest extends BaseSparkIntegrationTest {

  private static final String TABLE = "alter_atomicity";
  private static final String FULL_NAME = CATALOG_NAME + "." + SCHEMA_NAME + "." + TABLE;
  private static final Identifier IDENT = Identifier.of(new String[] {SCHEMA_NAME}, TABLE);
  private static final String REPLACE_COLUMNS_SAFE =
      "spark.databricks.delta.alter.replaceColumns.safe.enabled";

  private TableCatalog catalog;

  @BeforeEach
  public void createTable() {
    session = createSparkSessionWithCatalogs(CATALOG_NAME);
    sql("CREATE TABLE %s (i INT, s STRING) USING delta", FULL_NAME);
    catalog = (TableCatalog) session.sessionState().catalogManager().catalog(CATALOG_NAME);
  }

  @Test
  public void testMixedChangesAreRejectedWithoutPartialCommit() {
    TableChange appendOnly = TableChange.setProperty("delta.appendOnly", "true");
    // Each second change fails in Delta: STRING cannot become INT, and column `i` exists.
    assertRejectedWithoutChange(
        "SetProperty, UpdateColumnType",
        appendOnly,
        TableChange.updateColumnType(new String[] {"s"}, DataTypes.IntegerType));
    assertRejectedWithoutChange(
        "SetProperty, AddColumn",
        appendOnly,
        TableChange.addColumn(new String[] {"i"}, DataTypes.IntegerType));
  }

  @Test
  public void testStandaloneRenameIsOneCommit() throws Exception {
    long versionBefore = deltaVersion();

    catalog.alterTable(IDENT, TableChange.renameColumn(new String[] {"s"}, "full_name"));

    assertThat(deltaVersion()).isEqualTo(versionBefore + 1);
    assertThat(storedColumns()).extracting(ColumnInfo::getName).containsExactly("i", "full_name");
  }

  @Test
  public void testRenameCombinedWithOtherChangesIsRejectedWithoutChange() throws Exception {
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')", FULL_NAME);

    // A top-level comment on another column.
    assertRenameRejectedWithoutChange(
        TableChange.renameColumn(new String[] {"s"}, "full_name"),
        TableChange.updateColumnComment(new String[] {"i"}, "id comment"));
    // A widening of the renamed column, whose type change history Delta would not record.
    assertRenameRejectedWithoutChange(
        TableChange.renameColumn(new String[] {"i"}, "id"),
        TableChange.updateColumnType(new String[] {"i"}, DataTypes.LongType));
    // A change Delta would refuse, which must not surface as Delta's error.
    assertRenameRejectedWithoutChange(
        TableChange.renameColumn(new String[] {"s"}, "full_name"),
        TableChange.updateColumnType(new String[] {"i"}, DataTypes.StringType));
    // A property, which Delta would commit before the rename.
    assertRenameRejectedWithoutChange(
        TableChange.setProperty("delta.appendOnly", "true"),
        TableChange.renameColumn(new String[] {"s"}, "full_name"));
  }

  @Test
  public void testReplaceColumnsRunsAtomicallyOnlyWhenDeltaReplacesInOneCommit() {
    // Delta registers this key and defaults it to true; a misspelled key would read as unset.
    assertThat(session.conf().get(REPLACE_COLUMNS_SAFE)).isEqualTo("true");
    sql("ALTER TABLE %s REPLACE COLUMNS (i INT, s STRING, n INT)", FULL_NAME);
    assertThat(session.table(FULL_NAME).schema().fieldNames()).containsExactly("i", "s", "n");

    // Partial drop/add with safe replace on needs multiple commits; do not suggest enabling it.
    Throwable partialThrown =
        assertRejectedWithoutChange(
            "REPLACE COLUMNS is applied in one commit only when every top-level column is dropped.",
            TableChange.deleteColumn(new String[] {"i"}, false),
            TableChange.addColumn(new String[] {"x"}, DataTypes.IntegerType));
    assertThat(partialThrown.getMessage()).doesNotContain(REPLACE_COLUMNS_SAFE + "=true");

    // With the setting off, Delta runs the drops and the adds as two separate commands.
    session.conf().set(REPLACE_COLUMNS_SAFE, "false");
    TableChange[] replaceChanges = {
      TableChange.deleteColumn(new String[] {"i"}, false),
      TableChange.deleteColumn(new String[] {"s"}, false),
      TableChange.deleteColumn(new String[] {"n"}, false),
      TableChange.addColumn(new String[] {"x"}, DataTypes.IntegerType)
    };
    assertRejectedWithoutChange(REPLACE_COLUMNS_SAFE + "=true", replaceChanges);

    // Clearing the thread-local active session still reads safe replace from the default session.
    SparkSession.clearActiveSession();
    try {
      assertRejectedWithoutChange(REPLACE_COLUMNS_SAFE + "=true", replaceChanges);
    } finally {
      SparkSession.setActiveSession(session);
    }
  }

  /** Asserts the call is rejected and leaves the table's properties and schema as they were. */
  private Throwable assertRejectedWithoutChange(
      String expectedMessagePart, TableChange... changes) {
    StructType schemaBefore = session.table(FULL_NAME).schema();
    List<String> propertiesBefore = tableProperties();

    Throwable thrown = catchThrowable(() -> catalog.alterTable(IDENT, changes));

    // Check the table first, so a partial commit is what a failure reports.
    assertThat(tableProperties()).isEqualTo(propertiesBefore);
    assertThat(session.table(FULL_NAME).schema()).isEqualTo(schemaBefore);
    assertThat(thrown)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Apply each kind in its own ALTER TABLE.")
        .hasMessageContaining(expectedMessagePart);
    return thrown;
  }

  /**
   * Asserts the call is rejected as a rename combined with other changes, and that the Delta
   * version, the table properties and the schema stored in UC are as they were.
   */
  private void assertRenameRejectedWithoutChange(TableChange... changes) throws Exception {
    long versionBefore = deltaVersion();
    List<String> propertiesBefore = tableProperties();
    List<String> columnsBefore = storedColumnJson();

    Throwable thrown = catchThrowable(() -> catalog.alterTable(IDENT, changes));

    // Check the table first, so a partial commit is what a failure reports.
    assertThat(deltaVersion()).isEqualTo(versionBefore);
    assertThat(tableProperties()).isEqualTo(propertiesBefore);
    assertThat(storedColumnJson()).isEqualTo(columnsBefore);
    assertThat(thrown)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "RENAME COLUMN must be issued as its own ALTER TABLE statement, "
                + "not combined with other changes");
  }

  private long deltaVersion() {
    return sql("DESCRIBE HISTORY %s LIMIT 1", FULL_NAME).get(0).getLong(0);
  }

  private List<ColumnInfo> storedColumns() throws Exception {
    return new SdkTableOperations(createApiClient(serverConfig)).getTable(FULL_NAME).getColumns();
  }

  private List<String> storedColumnJson() throws Exception {
    return storedColumns().stream()
        .map(c -> c.getName() + "|" + c.getComment() + "|" + c.getTypeJson())
        .collect(Collectors.toList());
  }

  private List<String> tableProperties() {
    return sql("SHOW TBLPROPERTIES %s", FULL_NAME).stream()
        .map(row -> row.getString(0) + "=" + row.getString(1))
        .collect(Collectors.toList());
  }
}
