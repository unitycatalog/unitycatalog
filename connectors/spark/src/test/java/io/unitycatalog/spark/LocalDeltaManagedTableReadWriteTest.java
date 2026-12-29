package io.unitycatalog.spark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.nio.file.Path;
import java.util.stream.Stream;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.provider.Arguments;

/**
 * This test suite starts UC server with managed storage root on local path and exercise the tests.
 */
public class LocalDeltaManagedTableReadWriteTest extends DeltaManagedTableReadWriteTest {
  /**
   * This function provides a set of test parameters that cloud-aware tests should run for this
   * class.
   *
   * @return A stream of Arguments.of(String scheme, boolean renewCredEnabled, boolean
   *     credScopedFsEnabled)
   */
  protected static Stream<Arguments> cloudParameters() {
    return Stream.of(Arguments.of("file", false, false), Arguments.of("file", false, true));
  }

  @Override
  protected String managedStorageCloudScheme() {
    return "file";
  }

  /**
   * Runs only in this suite: the table is a path table under a local temp directory, so the S3
   * suite would repeat the same test against the same local path.
   */
  @Test
  public void testAlterTableRenameWithPropertyDoesNotPartiallyCommit(@TempDir Path tempDir)
      throws Exception {
    session = createSparkSessionWithCatalogs(SPARK_CATALOG);
    String path = tempDir.resolve("rename_with_property").toString();
    String tableName = String.format("delta.`%s`", path);
    sql(new TableSetupOptions().createDeltaPathTableSql(path));
    long versionBefore = latestDeltaVersion(tableName);

    UCSingleCatalog catalog =
        (UCSingleCatalog) session.sessionState().catalogManager().catalog(SPARK_CATALOG);
    Identifier ident = Identifier.of(new String[] {"delta"}, path);
    Throwable failure =
        catchThrowable(
            () ->
                catalog.alterTable(
                    ident,
                    new TableChange[] {
                      TableChange.setProperty("delta.appendOnly", "true"),
                      TableChange.renameColumn(new String[] {"s"}, "full_name")
                    }));

    assertThat(failure)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("RENAME COLUMN must be issued as its own ALTER TABLE statement");
    assertThat(latestDeltaVersion(tableName)).isEqualTo(versionBefore);
    assertThat(sql("SHOW TBLPROPERTIES %s", tableName))
        .noneMatch(
            row -> row.getString(0).equals("delta.appendOnly") && row.getString(1).equals("true"));
    assertThat(session.table(tableName).schema().fieldNames())
        .contains("s")
        .doesNotContain("full_name");
  }
}
