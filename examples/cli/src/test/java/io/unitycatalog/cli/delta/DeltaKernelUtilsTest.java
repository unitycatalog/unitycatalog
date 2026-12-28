package io.unitycatalog.cli.delta;

import static io.delta.kernel.internal.util.Utils.toCloseableIterator;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.delta.kernel.DataWriteContext;
import io.delta.kernel.Operation;
import io.delta.kernel.Table;
import io.delta.kernel.Transaction;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.defaults.internal.data.vector.DefaultArrayVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultBinaryVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultIntVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultMapVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultStructVector;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.TableAlreadyExistsException;
import io.delta.kernel.exceptions.UnknownConfigurationException;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import io.unitycatalog.cli.utils.CliException;
import io.unitycatalog.client.model.AwsCredentials;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.ExternalLocationSettings;
import io.unitycatalog.client.model.S3CompatibleSettings;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TemporaryCredentials;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class DeltaKernelUtilsTest {
  private static final String COMPAT_TABLE = "s3://bucket/t";

  @Test
  public void testMalformedLocalUri() {
    String location = "file:/sales%";
    assertThatThrownBy(() -> DeltaKernelUtils.decodeLocalFileUri(location))
        .isInstanceOf(CliException.class)
        .hasMessageContaining(location);
  }

  @Test
  public void testLiteralCloudPathWithSpace() {
    // The server accepts a cloud location with a space as a literal object path.
    assertThat(DeltaKernelUtils.toKernelPath("s3://bucket/sales data"))
        .isEqualTo("s3a://bucket/sales data");
  }

  @Test
  public void testLiteralCloudPathsGiveAnEngineUri() {
    // Table read and write choose the file system from this URI.
    assertThat(DeltaKernelUtils.toUri("s3://bucket/sales data").getAuthority()).isEqualTo("bucket");
    assertThat(DeltaKernelUtils.toUri("s3://bucket/a%zz").getPath()).isEqualTo("/a%zz");
    assertThatThrownBy(() -> DeltaKernelUtils.toUri("s3:"))
        .isInstanceOf(CliException.class)
        .hasMessageContaining("s3:");
  }

  @Test
  public void testReadAndWriteReachStorageAtLiteralCloudPaths() {
    TemporaryCredentials credentials =
        new TemporaryCredentials()
            .awsTempCredentials(
                new AwsCredentials().accessKeyId("k").secretAccessKey("s").sessionToken("t"))
            .externalLocationSettings(settings("http://127.0.0.1:1", "us-east-1", true));
    for (String location : List.of("s3://bucket/sales data", "s3://bucket/a%zz")) {
      TableInfo table = new TableInfo().storageLocation(location);
      // The storage is unreachable, so each call fails; it must fail in the file system, not
      // while parsing the location.
      assertThatThrownBy(() -> DeltaKernelUtils.readDeltaTable(table, credentials, 1, null, null))
          .satisfies(e -> assertReachedStorage(e));
      assertThatThrownBy(
              () ->
                  DeltaKernelWriteUtils.writeSampleDataToDeltaTable(table, credentials, null, null))
          .satisfies(e -> assertReachedStorage(e));
    }
  }

  private static void assertReachedStorage(Throwable failure) {
    StringBuilder chain = new StringBuilder();
    for (Throwable t = failure; t != null; t = t.getCause()) {
      chain.append(t.getClass().getName()).append(": ").append(t.getMessage()).append('\n');
    }
    assertThat(chain.toString())
        .doesNotContain("URISyntaxException")
        .doesNotContain("Illegal character")
        .doesNotContain("Invalid storage location");
  }

  @Test
  public void testEncodedDirectoryWithoutALogDirectory(@TempDir Path root) throws IOException {
    Path decoded = root.resolve("sales data");
    String location = decoded.toUri().toString();
    // A file, not a directory, named _delta_log in the encoded directory is not a log.
    Files.createFile(Files.createDirectories(root.resolve("sales%20data")).resolve("_delta_log"));
    DeltaKernelUtils.checkNoLogAtEncodedLocation(location);

    // A table with its own log is not checked against the encoded directory.
    Files.write(
        Files.createDirectories(decoded.resolve("_delta_log")).resolve("00000000000000000000.json"),
        new byte[] {1});
    DeltaKernelUtils.checkNoLogAtEncodedLocation(location);
  }

  @Test
  public void testCheckpointAtEncodedLocation(@TempDir Path root) throws IOException {
    Path decoded = root.resolve("sales data");
    String location = decoded.toUri().toString();
    Path encodedLog = Files.createDirectories(root.resolve("sales%20data/_delta_log"));
    Files.createFile(encodedLog.resolve("_last_checkpoint"));
    DeltaKernelUtils.checkNoLogAtEncodedLocation(location);

    Files.write(
        encodedLog.resolve("00000000000000000010.checkpoint.0000000001.0000000002.parquet"),
        new byte[] {1});
    assertThatThrownBy(() -> DeltaKernelUtils.checkNoLogAtEncodedLocation(location))
        .isInstanceOf(CliException.class)
        .hasMessageContaining("has no Delta log");

    // Delta Kernel ignores an empty checkpoint, so it is not a log at the decoded location.
    Path decodedLog = Files.createDirectories(decoded.resolve("_delta_log"));
    Files.createFile(
        decodedLog.resolve(
            "00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json"));
    assertThatThrownBy(() -> DeltaKernelUtils.checkNoLogAtEncodedLocation(location))
        .isInstanceOf(CliException.class)
        .hasMessageContaining("has no Delta log");

    Files.write(decodedLog.resolve("00000000000000000010.checkpoint.parquet"), new byte[] {1});
    DeltaKernelUtils.checkNoLogAtEncodedLocation(location);
  }

  @Test
  public void testS3CompatibleConfigurationUsesTheVendedEndpoint() {
    String endpoint = "http://storage.example.com:9000";
    Configuration withKeys =
        DeltaKernelUtils.getHDFSConfiguration(
            URI.create(COMPAT_TABLE),
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials().accessKeyId("key-id-1").secretAccessKey("key-value-1"))
                .externalLocationSettings(settings(endpoint, "eu-test-1", true)));
    // At the table's bucket scope, which a bucket option in core-site.xml cannot override.
    assertThat(withKeys.get("fs.s3a.bucket.bucket.endpoint")).isEqualTo(endpoint);
    // Hadoop's file system cache, keyed by bucket and user, would ignore the endpoint and keys.
    assertThat(withKeys.get("fs.s3a.impl.disable.cache")).isEqualTo("true");
    assertThat(withKeys.get("fs.s3.impl.disable.cache")).isEqualTo("true");
    assertThat(withKeys.get("fs.s3a.bucket.bucket.endpoint.region")).isEqualTo("eu-test-1");
    assertThat(withKeys.get("fs.s3a.bucket.bucket.path.style.access")).isEqualTo("true");
    // Virtual-hosted when the location says so, or does not say.
    for (Boolean pathStyleAccess : Arrays.asList(false, null)) {
      assertThat(
              DeltaKernelUtils.getHDFSConfiguration(
                      URI.create(COMPAT_TABLE),
                      new TemporaryCredentials()
                          .externalLocationSettings(settings(endpoint, null, pathStyleAccess)))
                  .get("fs.s3a.bucket.bucket.path.style.access"))
          .isEqualTo("false");
    }
    assertThat(withKeys.get("fs.s3a.bucket.bucket.session.token")).isEmpty();
    assertThat(withKeys.get("fs.s3a.bucket.bucket.access.key")).isEqualTo("key-id-1");
    assertThat(withKeys.get("fs.s3a.bucket.bucket.aws.credentials.provider"))
        .isEqualTo("org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
    // Only at the bucket's scope, so that a file in another bucket does not get the keys.
    assertThat(withKeys.get("fs.s3a.access.key")).isNull();
    assertThat(withKeys.get("fs.s3a.secret.key")).isNull();

    // A credential that does not vend keys sends only the location's settings.
    Configuration endpointOnly =
        DeltaKernelUtils.getHDFSConfiguration(
            URI.create(COMPAT_TABLE),
            new TemporaryCredentials().externalLocationSettings(settings(endpoint, null, true)));
    assertThat(endpointOnly.get("fs.s3a.bucket.bucket.endpoint")).isEqualTo(endpoint);
    assertThat(endpointOnly.get("fs.s3a.bucket.bucket.session.token")).isNull();
    assertThat(endpointOnly.get("fs.s3a.bucket.bucket.access.key")).isNull();
    assertThat(endpointOnly.get("fs.s3a.access.key")).isNull();
  }

  @Test
  public void testAwsConfigurationIsUnchanged() {
    Configuration aws =
        DeltaKernelUtils.getHDFSConfiguration(
            URI.create(COMPAT_TABLE),
            new TemporaryCredentials()
                .awsTempCredentials(
                    new AwsCredentials()
                        .accessKeyId("key-id-1")
                        .secretAccessKey("key-value-1")
                        .sessionToken("session-1")));
    assertThat(aws.get("fs.s3a.session.token")).isEqualTo("session-1");
    assertThat(aws.get("fs.s3a.bucket.bucket.endpoint")).isNull();
    assertThat(aws.get("fs.s3a.bucket.bucket.endpoint.region")).isNull();
  }

  private static ExternalLocationSettings settings(
      String endpoint, String region, Boolean pathStyleAccess) {
    return new ExternalLocationSettings()
        .s3Compatible(
            new S3CompatibleSettings()
                .endpoint(endpoint)
                .region(region)
                .pathStyleAccess(pathStyleAccess));
  }

  private record Malformed(TemporaryCredentials credentials, String error) {}

  @Test
  public void testMalformedCredentialsAreRejected() {
    // Only a response with just the location's settings leaves the keys to the environment.
    ExternalLocationSettings compat = settings("http://storage.example.com", null, true);
    List<Malformed> cases =
        List.of(
            new Malformed(new TemporaryCredentials(), "AWS temporary credentials are missing"),
            new Malformed(
                new TemporaryCredentials().awsTempCredentials(new AwsCredentials()),
                "AWS access key is missing"),
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(new AwsCredentials().secretAccessKey("v")),
                "AWS access key is missing"),
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(new AwsCredentials().sessionToken("t"))
                    .externalLocationSettings(compat),
                "AWS access key is missing"),
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(new AwsCredentials().accessKeyId("k")),
                "AWS secret key is missing"),
            // AWS S3 always vends a session token.
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(new AwsCredentials().accessKeyId("k").secretAccessKey("v")),
                "AWS session token is missing"),
            // S3-compatible storage may vend none, but one that is set must not be empty.
            new Malformed(
                new TemporaryCredentials()
                    .awsTempCredentials(
                        new AwsCredentials().accessKeyId("k").secretAccessKey("v").sessionToken(""))
                    .externalLocationSettings(compat),
                "AWS session token is missing"));
    for (Malformed c : cases) {
      assertThatThrownBy(
              () ->
                  DeltaKernelUtils.getHDFSConfiguration(URI.create(COMPAT_TABLE), c.credentials()))
          .as(c.toString())
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage(c.error());
    }
  }

  @Test
  public void testCreateCatalogManagedDeltaTablePreservesRequiredAndUserProperties(
      @TempDir Path tempDir) {
    List<ColumnInfo> columns = List.of(new ColumnInfo().name("id").typeName(ColumnTypeName.INT));

    for (Map<String, String> emptyProps : Arrays.<Map<String, String>>asList(null, Map.of())) {
      String tableId = emptyProps == null ? "uc-table-null-props" : "uc-table-empty-props";
      Path tableDir = tempDir.resolve(tableId);
      Map<String, String> props =
          DeltaKernelUtils.createDeltaTable(
              tableDir.toUri().toString(),
              columns,
              null,
              tableId,
              "http://localhost:8080",
              null,
              emptyProps);
      assertThat(props)
          .containsEntry("delta.feature.catalogManaged", "supported")
          .containsEntry("delta.feature.vacuumProtocolCheck", "supported")
          .containsEntry("io.unitycatalog.tableId", tableId);
    }

    String customTableId = "uc-table-custom-props";
    Path customTableDir = tempDir.resolve(customTableId);
    Map<String, String> customProps =
        DeltaKernelUtils.createDeltaTable(
            customTableDir.toUri().toString(),
            columns,
            null,
            customTableId,
            "http://localhost:8080",
            null,
            Map.of("custom.prop", "custom-value", "delta.enableRowTracking", "true"));
    assertThat(customProps)
        .containsEntry("delta.feature.catalogManaged", "supported")
        .containsEntry("delta.feature.vacuumProtocolCheck", "supported")
        .containsEntry("io.unitycatalog.tableId", customTableId)
        .containsEntry("custom.prop", "custom-value")
        .containsEntry("delta.enableRowTracking", "true");
  }

  @Test
  public void testCreateExternalDeltaTableWritesUserProperties(@TempDir Path tempDir) {
    String tablePath = tempDir.resolve("external").toUri().toString();
    Map<String, String> properties = Map.of("delta.appendOnly", "true", "custom.prop", "value");
    createExternalTable(tablePath, properties);

    Engine engine = DeltaKernelUtils.getEngine(URI.create(tablePath), null);
    assertThat(Table.forPath(engine, tablePath).getLatestSnapshot(engine).getTableProperties())
        .containsAllEntriesOf(properties);
  }

  @Test
  public void testCreateExternalDeltaTableChecksForATableBeforeItsProperties(@TempDir Path tempDir)
      throws IOException {
    String tablePath = tempDir.resolve("external").toUri().toString();
    // Kernel does not know the first property, and the others are for managed tables (Kernel
    // matches a feature name in any case), so a table cannot be created with any of them.
    Map<String, Class<? extends Exception>> rejected =
        Map.of(
            "delta.unknownToKernel", UnknownConfigurationException.class,
            "io.unitycatalog.tableId", CliException.class,
            "delta.feature.catalogManaged", CliException.class,
            "delta.feature.catalogmanaged", CliException.class);
    rejected.forEach(
        (key, cause) -> {
          assertThatThrownBy(() -> createExternalTable(tablePath, Map.of(key, "supported")))
              .hasCauseInstanceOf(cause)
              .hasStackTraceContaining(key);
          assertThat(tempDir.resolve("external")).doesNotExist();
        });

    // A table that is already there is only registered, whatever the properties.
    createExternalTable(tablePath, null);
    Path log = tempDir.resolve("external").resolve("_delta_log");
    Path commit = log.resolve("00000000000000000000.json");
    String commitBefore = Files.readString(commit);
    for (String key : rejected.keySet()) {
      assertThatThrownBy(() -> createExternalTable(tablePath, Map.of(key, "supported")))
          .hasCauseInstanceOf(TableAlreadyExistsException.class);
    }
    // The log of the table that is already there is left as it was.
    assertThat(commit).hasContent(commitBefore);
    assertThat(log).isDirectoryNotContaining("glob:**/*1.json");
  }

  private static void createExternalTable(String tablePath, Map<String, String> properties) {
    DeltaKernelUtils.createDeltaTable(
        tablePath,
        List.of(new ColumnInfo().name("id").typeName(ColumnTypeName.INT)),
        null,
        /* tableId= */ null,
        null,
        null,
        properties);
  }

  @Test
  public void testReadDeltaTableShowsNullValues(@TempDir Path tempDir) throws IOException {
    String tablePath = tempDir.resolve("nulls").toUri().toString();
    Engine engine = DeltaKernelUtils.getEngine(URI.create(tablePath), null);
    ArrayType arrayType = new ArrayType(StringType.STRING, true);
    MapType mapType = new MapType(StringType.STRING, IntegerType.INTEGER, true);
    StructType structType = new StructType().add("x", IntegerType.INTEGER);
    StructType schema =
        new StructType()
            .add("id", IntegerType.INTEGER)
            .add("num", IntegerType.INTEGER)
            .add("arr", arrayType)
            .add("m", mapType)
            .add("s", structType)
            .add("val", IntegerType.INTEGER);
    // Row 1 holds a value in each nullable column, row 2 a null.
    Optional<boolean[]> secondIsNull = Optional.of(new boolean[] {false, true});
    ColumnVector[] vectors = {
      intVector(1, 2),
      new DefaultIntVector(IntegerType.INTEGER, 2, secondIsNull, new int[] {10, 0}),
      new DefaultArrayVector(2, arrayType, secondIsNull, new int[] {0, 1, 1}, stringVector("a")),
      new DefaultMapVector(
          2, mapType, secondIsNull, new int[] {0, 1, 1}, stringVector("k"), intVector(3)),
      new DefaultStructVector(2, structType, secondIsNull, new ColumnVector[] {intVector(4, 0)}),
      new DefaultIntVector(IntegerType.INTEGER, 2, secondIsNull, new int[] {5, 0})
    };
    writeTable(engine, tablePath, new DefaultColumnarBatch(2, schema, vectors));

    String rendered =
        DeltaKernelUtils.readDeltaTable(
            new TableInfo().storageLocation(tablePath), null, 100, null, null);
    assertThat(rendered)
        .containsPattern(
            "1\\s*\\W\\s*10\\s*\\W\\s*\\[\"a\"]\\s*\\W\\s*\\{\"k\" -> 3}\\s*\\W\\s*\\{\"x\":"
                + " 4}\\s*\\W\\s*5\\s*\\W");
    assertThat(rendered).containsPattern("2\\s*\\W(\\s*null\\s*\\W){5}");
  }

  private static ColumnVector intVector(int... values) {
    return new DefaultIntVector(IntegerType.INTEGER, values.length, Optional.empty(), values);
  }

  private static ColumnVector stringVector(String... values) {
    byte[][] bytes =
        Arrays.stream(values).map(v -> v.getBytes(StandardCharsets.UTF_8)).toArray(byte[][]::new);
    return new DefaultBinaryVector(StringType.STRING, values.length, bytes);
  }

  /** Creates an unpartitioned Delta table at {@code tablePath} holding the rows of {@code data}. */
  private static void writeTable(Engine engine, String tablePath, ColumnarBatch data)
      throws IOException {
    Transaction txn =
        Table.forPath(engine, tablePath)
            .createTransactionBuilder(engine, "test", Operation.CREATE_TABLE)
            .withSchema(engine, data.getSchema())
            .build(engine);
    Row txnState = txn.getTransactionState(engine);
    CloseableIterator<FilteredColumnarBatch> physicalData =
        Transaction.transformLogicalData(
            engine,
            txnState,
            toCloseableIterator(
                List.of(new FilteredColumnarBatch(data, Optional.empty())).iterator()),
            Map.of());
    DataWriteContext writeContext = Transaction.getWriteContext(engine, txnState, Map.of());
    CloseableIterator<DataFileStatus> dataFiles =
        engine
            .getParquetHandler()
            .writeParquetFiles(
                writeContext.getTargetDirectory(),
                physicalData,
                writeContext.getStatisticsColumns());
    txn.commit(
        engine,
        CloseableIterable.inMemoryIterable(
            Transaction.generateAppendActions(engine, txnState, dataFiles, writeContext)));
  }
}
