package io.unitycatalog.cli.delta;

import static io.delta.kernel.internal.util.Utils.toCloseableIterator;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tests sample data writes on {@code s3a} paths, which {@code table write} uses for S3 tables. */
public class DeltaKernelWriteUtilsTest {
  private static final URI BUCKET = URI.create("s3a://test-bucket");
  private static final StructType SCHEMA = new StructType().add("id", IntegerType.INTEGER);
  private static final StructType PARTITIONED =
      new StructType()
          .add("id", IntegerType.INTEGER)
          .add("region", StringType.STRING)
          .add("bucket", IntegerType.INTEGER);

  /** Serves {@code s3a://test-bucket/<local path>} from the local file system. */
  public static class LocalS3aFileSystem extends RawLocalFileSystem {
    @Override
    public URI getUri() {
      return BUCKET;
    }

    @Override
    public File pathToFile(org.apache.hadoop.fs.Path path) {
      return super.pathToFile(new org.apache.hadoop.fs.Path(path.toUri().getPath()));
    }
  }

  /** Serves {@code s3://test-bucket/<local path>}, as a table location stores S3 paths. */
  public static class LocalS3FileSystem extends LocalS3aFileSystem {
    @Override
    public URI getUri() {
      return URI.create("s3://test-bucket");
    }
  }

  @TempDir Path tempDir;
  private Engine engine;

  @BeforeEach
  public void setUp() {
    Configuration conf = new Configuration();
    conf.set("fs.s3a.impl", LocalS3aFileSystem.class.getName());
    conf.set("fs.s3a.impl.disable.cache", "true");
    conf.set("fs.s3.impl", LocalS3FileSystem.class.getName());
    conf.set("fs.s3.impl.disable.cache", "true");
    engine = DefaultEngine.create(conf);
  }

  @Test
  public void testWriteAppendsToTableInitializedByTableCreate() throws IOException {
    String tablePath = s3aPath("created");
    // Like `bin/uc table create`, which commits an empty version 0 before any `table write`.
    TableManager.buildCreateTableTransaction(tablePath, SCHEMA, "test")
        .build(engine)
        .commit(engine, CloseableIterable.emptyIterable());

    DeltaKernelWriteUtils.writeSampleDataToExistingDeltaTable(engine, tablePath, SCHEMA);

    assertSampleRowsAtVersion(tablePath, 1);
  }

  @Test
  public void testWriteCreatesTableInDirectoryWithoutDeltaLog() throws IOException {
    Files.createDirectory(tempDir.resolve("empty"));
    String tablePath = s3aPath("empty");

    DeltaKernelWriteUtils.writeSampleDataToExistingDeltaTable(engine, tablePath, SCHEMA);

    assertSampleRowsAtVersion(tablePath, 0);
  }

  @Test
  public void testS3RootWritesRelativeDataFiles() throws IOException {
    String tablePath = "s3://test-bucket" + tempDir.resolve("original");
    TableManager.buildCreateTableTransaction(tablePath, SCHEMA, "test")
        .build(engine)
        .commit(engine, CloseableIterable.emptyIterable());
    DeltaKernelWriteUtils.writeSampleDataToExistingDeltaTable(engine, tablePath, SCHEMA);

    List<String> actions =
        Files.readAllLines(tempDir.resolve("original/_delta_log/00000000000000000001.json"));
    String add =
        actions.stream().filter(line -> line.contains("\"add\":")).findFirst().orElseThrow();
    String addPath = new ObjectMapper().readTree(add).get("add").get("path").asText();
    assertThat(URI.create(addPath).isAbsolute()).isFalse();
    assertThat(addPath).doesNotStartWith("/");
    Path relocated = tempDir.resolve("relocated");
    Files.move(tempDir.resolve("original"), relocated);
    assertSampleRowsAtVersion("s3://test-bucket" + relocated, 1);
  }

  /** S3 escapes name literal characters of the key, as on main; only file URIs are decoded. */
  @ParameterizedTest
  @CsvSource({"orders%2F2026, orders/2026", "sales%20data, sales data", "100%25, 100%"})
  public void testS3PathEscapesStayLiteral(String name, String decoded) throws IOException {
    Files.createDirectory(tempDir.resolve(name));
    // As `table write` converts the stored location before writing.
    String kernelPath = DeltaKernelUtils.toKernelPath("s3://test-bucket" + tempDir.resolve(name));

    DeltaKernelWriteUtils.writeSampleDataToExistingDeltaTable(engine, kernelPath, SCHEMA);

    assertThat(tempDir.resolve(name + "/_delta_log/00000000000000000000.json")).exists();
    assertThat(tempDir.resolve(decoded)).doesNotExist();
    assertSampleRowsAtVersion(kernelPath, 0);
  }

  @Test
  public void testWriteAppendsToPartitionedTable() throws IOException {
    String tablePath = createPartitionedTable("partitioned", Map.of());

    DeltaKernelWriteUtils.writeSampleDataToExistingDeltaTable(engine, tablePath, PARTITIONED);

    assertSampleRowsInSeparatePartitions(tablePath, false);
  }

  @Test
  public void testWriteMaterializesPartitionValuesInDataFiles() throws IOException {
    String tablePath =
        createPartitionedTable(
            "materialized", Map.of("delta.feature.materializePartitionColumns", "supported"));

    DeltaKernelWriteUtils.writeSampleDataToExistingDeltaTable(engine, tablePath, PARTITIONED);

    assertSampleRowsInSeparatePartitions(tablePath, true);
  }

  @Test
  public void testWriteRejectsPartitionColumnWithDifferentCaseThanSchema() throws IOException {
    String tablePath = createPartitionedTable("case", Map.of());
    try (DirectoryStream<Path> logFiles =
        Files.newDirectoryStream(tempDir.resolve("case").resolve("_delta_log"), "*.{json,crc}")) {
      for (Path logFile : logFiles) {
        String log = Files.readString(logFile);
        Files.writeString(
            logFile,
            log.replace(
                "\"partitionColumns\":[\"region\",\"bucket\"]",
                "\"partitionColumns\":[\"REGION\",\"BUCKET\"]"));
      }
    }
    assertThat(Table.forPath(engine, tablePath).getLatestSnapshot(engine).getPartitionColumnNames())
        .containsExactly("REGION", "BUCKET");

    assertThatThrownBy(
            () ->
                DeltaKernelWriteUtils.writeSampleDataToExistingDeltaTable(
                    engine, tablePath, PARTITIONED))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Partition column REGION does not match");
    assertThat(Table.forPath(engine, tablePath).getLatestSnapshot(engine).getVersion())
        .isEqualTo(0);
  }

  private String createPartitionedTable(String name, Map<String, String> properties) {
    String tablePath = s3aPath(name);
    TableManager.buildCreateTableTransaction(tablePath, PARTITIONED, "test")
        .withTableProperties(properties)
        .withDataLayoutSpec(
            DataLayoutSpec.partitioned(List.of(new Column("region"), new Column("bucket"))))
        .build(engine)
        .commit(engine, CloseableIterable.emptyIterable());
    return tablePath;
  }

  /**
   * Checks that the 15 sample rows went to three partitions, five rows each. When the data files
   * keep the partition columns, their values must agree with the partition values in the log.
   */
  private void assertSampleRowsInSeparatePartitions(String tablePath, boolean materialized)
      throws IOException {
    Snapshot snapshot = Table.forPath(engine, tablePath).getLatestSnapshot(engine);
    assertThat(snapshot.getVersion()).isEqualTo(1);
    List<Row> rows = DeltaKernelReadUtils.readData(engine, PARTITIONED, scan(snapshot), 100);
    assertThat(rows.stream().map(row -> row.getInt(0)))
        .containsExactlyInAnyOrderElementsOf(IntStream.rangeClosed(1, 15).boxed().toList());
    assertThat(rows).noneMatch(row -> row.isNullAt(1) || row.isNullAt(2));

    List<Row> scanFiles = new ArrayList<>();
    try (CloseableIterator<FilteredColumnarBatch> batches = scan(snapshot).getScanFiles(engine)) {
      batches.forEachRemaining(batch -> batch.getRows().forEachRemaining(scanFiles::add));
    }
    Set<Map<String, String>> partitions = new HashSet<>();
    for (Row scanFile : scanFiles) {
      Map<String, String> partitionValues = InternalScanFileUtils.getPartitionValues(scanFile);
      partitions.add(partitionValues);
      List<Row> fileRows = readDataFile(InternalScanFileUtils.getAddFileStatus(scanFile));
      assertThat(fileRows).hasSize(5);
      if (materialized) {
        assertThat(fileRows)
            .allSatisfy(
                row -> {
                  assertThat(row.getString(1)).isEqualTo(partitionValues.get("region")).isNotNull();
                  assertThat(String.valueOf(row.getInt(2)))
                      .isEqualTo(partitionValues.get("bucket"));
                });
      }
    }
    assertThat(partitions).hasSize(3);
  }

  private static Scan scan(Snapshot snapshot) {
    return snapshot.getScanBuilder().withReadSchema(PARTITIONED).build();
  }

  private List<Row> readDataFile(FileStatus file) throws IOException {
    List<Row> rows = new ArrayList<>();
    try (CloseableIterator<FileReadResult> results =
        engine
            .getParquetHandler()
            .readParquetFiles(
                toCloseableIterator(List.of(file).iterator()), PARTITIONED, Optional.empty())) {
      results.forEachRemaining(result -> result.getData().getRows().forEachRemaining(rows::add));
    }
    return rows;
  }

  private String s3aPath(String name) {
    return BUCKET + tempDir.resolve(name).toUri().getPath();
  }

  private void assertSampleRowsAtVersion(String tablePath, long version) throws IOException {
    Snapshot snapshot = Table.forPath(engine, tablePath).getLatestSnapshot(engine);
    assertThat(snapshot.getVersion()).isEqualTo(version);
    assertThat(snapshot.getSchema()).isEqualTo(SCHEMA);
    assertThat(
            DeltaKernelReadUtils.readData(
                    engine, SCHEMA, snapshot.getScanBuilder().withReadSchema(SCHEMA).build(), 100)
                .stream()
                .map(row -> row.getInt(0)))
        .containsExactlyInAnyOrderElementsOf(IntStream.rangeClosed(1, 15).boxed().toList());
  }
}
