package io.unitycatalog.cli.delta;

import de.vandermeer.asciitable.AsciiTable;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.TableManager;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.SnapshotImpl;
// Kernel has no public JSON type deserializer for GeometryType/GeographyType yet.
import io.delta.kernel.internal.types.DataTypeJsonSerDe;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.types.BasePrimitiveType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.VariantType;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCTableIdentifier;
import io.delta.kernel.unitycatalog.UnityCatalogUtils;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.storage.commit.uccommitcoordinator.UCDeltaTokenBasedRestClient;
import io.unitycatalog.cli.utils.CliException;
import io.unitycatalog.cli.utils.Constants;
import io.unitycatalog.client.model.AwsCredentials;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.S3CompatibleSettings;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.TemporaryCredentials;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility class to create and read Delta tables. The create method creates a Delta table with the
 * given schema at the given path. The create method just initializes the Delta log and does not
 * write any data to the table. The read method reads the data from the Delta table The code has
 * evolved from examples provided in <a
 * href="https://github.com/delta-io/delta/tree/master/kernel/examples/kernel-examples/src/main/java/io/delta/kernel/examples">Delta
 * examples</a>
 */
public class DeltaKernelUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(DeltaKernelUtils.class);
  // A commit, or a classic, multi-part or V2 checkpoint, as Delta Kernel recognizes them.
  private static final Pattern DELTA_LOG_FILE =
      Pattern.compile(
          "\\d{20}\\.(json|checkpoint(\\.\\d+\\.\\d+)?\\.parquet"
              + "|checkpoint\\.[^.]+\\.(parquet|json))");
  private static final String ENGINE_INFO = "UnityCatalogCli";

  public static Map<String, String> createDeltaTable(
      String tablePath,
      List<ColumnInfo> columns,
      TemporaryCredentials temporaryCredentials,
      String tableId,
      String serverUrl,
      String authToken,
      Map<String, String> userProperties) {
    try {
      URI tablePathUri = toUri(tablePath);
      Engine engine = getEngine(tablePathUri, temporaryCredentials);
      // construct the schema
      StructType tableSchema = getSchema(columns);

      TransactionCommitResult commitResult;
      if (tableId != null) {
        // Catalog-managed table: use UCCatalogManagedClient for coordinated commits.
        CreateTableTransactionBuilder txBuilder =
            catalogManagedClient(serverUrl, authToken)
                // Unity Catalog takes the table's own s3:// URI; fs.s3.impl serves it.
                .buildCreateTableTransaction(tableId, tablePath, tableSchema, ENGINE_INFO);
        if (userProperties != null) {
          // User properties are added to the kernel's required ones; a conflicting value for a
          // required key is rejected, and the returned properties reflect the actual state.
          txBuilder.withTableProperties(userProperties);
        }
        commitResult =
            txBuilder
                .build(engine)
                .commit(engine, CloseableIterable.emptyIterable() /* dataActions */);
        LOGGER.info(
            "Table created successfully at version {}: {}",
            commitResult.getVersion(),
            tablePathUri);
        // UnityCatalogUtils.getPropertiesForCreate requires SnapshotImpl (an internal Delta
        // Kernel class) to access protocol/table-property internals not exposed on the public
        // Snapshot interface. The cast is safe here because the post-commit snapshot returned
        // by Delta Kernel is always a SnapshotImpl at runtime. This should be fixed in the
        // kernel by exposing the needed accessors on the public Snapshot interface.
        SnapshotImpl postCreateSnapshot =
            (SnapshotImpl)
                commitResult
                    .getPostCommitSnapshot()
                    .orElseThrow(
                        () ->
                            new IllegalStateException(
                                "Post-commit snapshot unavailable after table creation"));
        return UnityCatalogUtils.getPropertiesForCreate(engine, postCreateSnapshot);
      } else {
        // External table: write Delta log directly to storage, no UC commit coordination needed.
        // commit() throws on failure, so no explicit version check is needed.
        CreateTableTransactionBuilder txBuilder =
            TableManager.buildCreateTableTransaction(
                toKernelPath(tablePath), tableSchema, ENGINE_INFO);
        if (userProperties != null) {
          // withTableProperties rejects a delta.* key Kernel does not know, and build() is what
          // looks for a table at the path. Build once without the properties and discard the
          // result, so that a table already there is reported first: table create only registers
          // it, and it may use delta.* properties Kernel does not know.
          txBuilder.build(engine);
          // These mark a catalog-managed table, which an external table never is.
          for (String key : userProperties.keySet()) {
            // Kernel matches a feature name in any case.
            if (key.equalsIgnoreCase(UCCatalogManagedClient.UC_TABLE_ID_KEY)
                || key.equalsIgnoreCase("delta.feature.catalogManaged")) {
              throw new CliException("Property '" + key + "' cannot be set on an external table");
            }
          }
          // Engines read properties such as delta.appendOnly from the Delta log, not Unity Catalog.
          txBuilder.withTableProperties(userProperties);
        }
        commitResult =
            txBuilder
                .build(engine)
                .commit(engine, CloseableIterable.emptyIterable() /* dataActions */);
        LOGGER.info(
            "Table created successfully at version {}: {}",
            commitResult.getVersion(),
            tablePathUri);
        return Map.of();
      }
    } catch (Exception e) {
      String errorMsg = String.format("Failed to create Delta table at '%s'", tablePath);
      throw new IllegalArgumentException(errorMsg, e);
    }
  }

  /**
   * A client that commits to and loads catalog-managed tables through the Unity Catalog server.
   *
   * @param serverUrl the Unity Catalog server URL
   * @param authToken the bearer token for the server, or null for none
   * @return the client
   */
  public static UCCatalogManagedClient catalogManagedClient(String serverUrl, String authToken) {
    // The UC Delta API client, whose commits keep the table's properties in Unity Catalog in sync
    // with its Delta metadata. "static" means a pre-configured bearer token.
    return new UCCatalogManagedClient(
        new UCDeltaTokenBasedRestClient(
            Map.of(
                "uri",
                serverUrl,
                "auth.type",
                "static",
                "auth.token",
                authToken != null ? authToken : ""),
            Configuration::new));
  }

  public static String substituteSchemeForS3(String tablePath) {
    return tablePath.replace("s3://", "s3a://");
  }

  /**
   * Converts a storage location URI to the path Delta Kernel takes. Local {@code file:} URIs are
   * percent-decoded, because Kernel reads a path as a Hadoop path and does not decode it. Other
   * URIs keep their escapes, and {@code s3} maps to {@code s3a}.
   *
   * @param storageLocation the stored location URI
   * @return the Hadoop path used by Kernel
   */
  public static String toKernelPath(String storageLocation) {
    return substituteSchemeForS3(decodeLocalFileUri(storageLocation));
  }

  /**
   * Decodes a local file URI for Hadoop, leaving other locations unchanged. Hadoop otherwise treats
   * URI escapes as literal path characters. A cloud location is already a literal Hadoop path, so
   * it is not parsed as a URI.
   *
   * @param location the stored location
   * @return the Hadoop path for the local table, or the unchanged location
   */
  static String decodeLocalFileUri(String location) {
    return isFileLocation(location) ? new Path(toUri(location)).toString() : location;
  }

  /**
   * Returns the URI that names a stored location, for choosing a file system. A {@code file:}
   * location is a URI, so its escapes are parsed. Any other location is a literal Hadoop path, so a
   * space or a bare {@code %} in it is part of the name and is escaped in the URI that is returned.
   *
   * @param location the stored location
   * @return the location as a URI
   * @throws CliException if the location cannot be parsed
   */
  static URI toUri(String location) {
    try {
      return isFileLocation(location) ? URI.create(location) : new Path(location).toUri();
    } catch (IllegalArgumentException e) {
      throw new CliException("Invalid storage location: " + location, e);
    }
  }

  private static boolean isFileLocation(String location) {
    return location.regionMatches(true, 0, "file:", 0, "file:".length());
  }

  /**
   * Fails when a local table that is not catalog-managed has no Delta log in its directory, but the
   * directory named after its percent-encoded location (such as {@code sales%20data}) has one. A
   * read or write there would otherwise use or start a second table. The encoded directory may also
   * hold an unrelated table, so it is never moved here.
   *
   * @param table the table, as Unity Catalog returns it
   * @throws CliException if the log is only at the encoded directory
   */
  public static void checkNoLogAtEncodedLocation(TableInfo table) {
    if (!isCatalogManaged(table)) {
      checkNoLogAtEncodedLocation(table.getStorageLocation());
    }
  }

  /**
   * Fails when the local location has no Delta log, but the directory named after its
   * percent-encoded form has one. See {@link #checkNoLogAtEncodedLocation(TableInfo)}.
   *
   * @param location the storage location URI
   * @throws CliException if the log is only at the encoded directory
   */
  public static void checkNoLogAtEncodedLocation(String location) {
    File[] dirs = logOnlyAtEncodedLocation(location);
    if (dirs != null) {
      throw new CliException(
          String.format(
              "The table at %s has no Delta log, but its percent-encoded path %s has one."
                  + " If %s holds this table's data, move it to %s.",
              dirs[0], dirs[1], dirs[1], dirs[0]));
    }
  }

  /**
   * Fails a create at a local location whose percent-encoded directory already has a Delta log,
   * before anything is written. That directory may hold an earlier version of this table, which a
   * new log at the location would hide, or an unrelated table; it is never moved here.
   *
   * @param location the storage location URI
   * @throws CliException if the encoded directory has a Delta log and the location does not
   */
  public static void checkCreateBesideLogAtEncodedLocation(String location) {
    File[] dirs = logOnlyAtEncodedLocation(location);
    if (dirs != null) {
      throw new CliException(
          String.format(
              "Cannot create a Delta table at %s because its percent-encoded path %s already"
                  + " contains a Delta log. If that directory holds an earlier version of this"
                  + " table, verify its contents before moving it. If it belongs to another table,"
                  + " choose a different location.",
              dirs[0], dirs[1]));
    }
  }

  /**
   * Returns {@code {decoded, encoded}} when only the percent-encoded directory has a Delta log, or
   * null otherwise.
   */
  private static File[] logOnlyAtEncodedLocation(String location) {
    URI uri;
    try {
      // Normalized as Hadoop does before writing, so "missing/../x" checks x.
      uri = URI.create(location).normalize();
    } catch (IllegalArgumentException e) {
      // The operation reports a location that does not parse.
      return null;
    }
    // With no escape in the path there is no second directory to look for.
    if (!"file".equalsIgnoreCase(uri.getScheme()) || uri.getRawPath().equals(uri.getPath())) {
      return null;
    }
    File dir = new File(uri.getPath());
    // A table with its own log does not depend on the encoded directory.
    if (hasDeltaLog(dir)) {
      return null;
    }
    File encodedDir = new File(uri.getRawPath());
    return hasDeltaLog(encodedDir) ? new File[] {dir, encodedDir} : null;
  }

  private static boolean hasDeltaLog(File dir) {
    File log = new File(dir, "_delta_log");
    try (var files = Files.list(log.toPath())) {
      return files.anyMatch(
          file ->
              DELTA_LOG_FILE.matcher(file.getFileName().toString()).matches()
                  && isNonEmptyFile(file));
    } catch (NoSuchFileException | NotDirectoryException e) {
      return false;
    } catch (IOException | UncheckedIOException e) {
      throw new CliException("Cannot list Delta log at " + log, e);
    }
  }

  /** Delta Kernel ignores an empty checkpoint, and a table's first commit is never empty. */
  private static boolean isNonEmptyFile(java.nio.file.Path file) {
    try {
      return Files.isRegularFile(file) && Files.size(file) > 0;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public static Engine getEngine(URI tablePathUri, TemporaryCredentials temporaryCredentials) {
    return DefaultEngine.create(getHDFSConfiguration(tablePathUri, temporaryCredentials));
  }

  public static FileSystem getFileSystem(URI tablePathURI, Configuration conf) {
    try {
      return FileSystem.get(tablePathURI, conf);
    } catch (Exception e) {
      throw new IllegalArgumentException("Failed to get file system", e);
    }
  }

  public static Configuration getHDFSConfiguration(
      URI tablePathUri, TemporaryCredentials temporaryCredentials) {
    Configuration conf = new Configuration();
    String scheme = tablePathUri.getScheme();
    if (scheme == null) {
      throw new IllegalArgumentException("URI scheme is missing");
    }
    if (scheme.equals(Constants.URI_SCHEME_S3)) {
      // The settings of the location on S3-compatible storage; absent for AWS S3.
      S3CompatibleSettings s3Compatible =
          temporaryCredentials.getExternalLocationSettings() == null
              ? null
              : temporaryCredentials.getExternalLocationSettings().getS3Compatible();
      AwsCredentials awsTempCredentials = temporaryCredentials.getAwsTempCredentials();
      // S3-compatible storage may vend only its settings, leaving the keys to the environment.
      boolean isEndpointOnly = s3Compatible != null && awsTempCredentials == null;
      if (awsTempCredentials == null && !isEndpointOnly) {
        throw new IllegalArgumentException("AWS temporary credentials are missing");
      }
      if (!isEndpointOnly) {
        requireValue(awsTempCredentials.getAccessKeyId(), "AWS access key is missing");
        requireValue(awsTempCredentials.getSecretAccessKey(), "AWS secret key is missing");
        // Only S3-compatible storage vends a key pair without a session token; one that is set
        // must not be empty.
        if (s3Compatible == null || awsTempCredentials.getSessionToken() != null) {
          requireValue(awsTempCredentials.getSessionToken(), "AWS session token is missing");
        }
        // Keys for S3-compatible storage go only to its bucket, below, so that a file of the table
        // in another bucket, on AWS S3 by default, does not get them.
        if (s3Compatible == null) {
          conf.set("fs.s3a.access.key", awsTempCredentials.getAccessKeyId());
          conf.set("fs.s3a.secret.key", awsTempCredentials.getSecretAccessKey());
          conf.set("fs.s3a.session.token", awsTempCredentials.getSessionToken());
        }
      }
      conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
      // Catalog-managed tables keep their s3:// URI, which Unity Catalog checks on each commit.
      conf.set("fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
      // Hadoop caches a file system by scheme, bucket and user, not by endpoint or keys, so a
      // cached one could keep the endpoint and keys of an earlier table in the same bucket name.
      // The setting is per scheme, so both schemes need it.
      conf.set("fs.s3a.impl.disable.cache", "true");
      conf.set("fs.s3.impl.disable.cache", "true");
      conf.set("fs.s3a.path.style.access", "true");
      if (s3Compatible != null) {
        // At the table's bucket scope, since a bucket option in core-site.xml overrides the global
        // one.
        String bucketPrefix = "fs.s3a.bucket." + tablePathUri.getAuthority();
        conf.set(bucketPrefix + ".endpoint", s3Compatible.getEndpoint());
        if (s3Compatible.getRegion() != null) {
          conf.set(bucketPrefix + ".endpoint.region", s3Compatible.getRegion());
        }
        // Virtual-hosted when the setting is missing.
        conf.set(
            bucketPrefix + ".path.style.access",
            String.valueOf(Boolean.TRUE.equals(s3Compatible.getPathStyleAccess())));
        if (!isEndpointOnly) {
          conf.set(bucketPrefix + ".access.key", awsTempCredentials.getAccessKeyId());
          conf.set(bucketPrefix + ".secret.key", awsTempCredentials.getSecretAccessKey());
          conf.set(
              bucketPrefix + ".session.token",
              awsTempCredentials.getSessionToken() != null
                  ? awsTempCredentials.getSessionToken()
                  : "");
          // A provider that reads these keys, rather than one configured for other credentials.
          conf.set(
              bucketPrefix + ".aws.credentials.provider",
              awsTempCredentials.getSessionToken() != null
                  ? "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"
                  : "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
        }
      }
    } else if (scheme.equals(Constants.URI_SCHEME_FILE)) {
      conf.set("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem");
    } else {
      throw new IllegalArgumentException("Unsupported URI scheme: " + scheme);
    }
    return conf;
  }

  private static void requireValue(String value, String message) {
    if (value == null || value.isEmpty()) {
      throw new IllegalArgumentException(message);
    }
  }

  /**
   * Whether a table's commits go through Unity Catalog: a managed table with the {@code
   * catalogManaged} table feature. A managed table from before that feature, such as the sample
   * {@code marksheet} table, is committed to by path, as an external table is.
   *
   * @param table the table, as Unity Catalog returns it
   * @return whether the table is catalog-managed
   */
  static boolean isCatalogManaged(TableInfo table) {
    return table.getTableType() == TableType.MANAGED
        && table.getProperties() != null
        && "supported".equals(table.getProperties().get("delta.feature.catalogManaged"));
  }

  /**
   * The latest snapshot of a Delta table. A catalog-managed table's snapshot comes through Unity
   * Catalog, which knows the commits not yet published to the table's {@code _delta_log}; any other
   * table's snapshot is read from its storage path.
   *
   * @param engine the engine for the table's storage
   * @param table the table, as Unity Catalog returns it
   * @param serverUrl the Unity Catalog server URL, used for a catalog-managed table
   * @param authToken the bearer token for the server, or null for none
   * @return the latest snapshot
   */
  public static Snapshot loadLatestSnapshot(
      Engine engine, TableInfo table, String serverUrl, String authToken) {
    if (!isCatalogManaged(table)) {
      return Table.forPath(engine, toKernelPath(table.getStorageLocation()))
          .getLatestSnapshot(engine);
    }
    // Unity Catalog takes the table's own s3:// URI; fs.s3.impl serves it.
    return catalogManagedClient(serverUrl, authToken)
        .loadSnapshot(
            engine,
            table.getTableId(),
            table.getStorageLocation(),
            new UCTableIdentifier(table.getCatalogName(), table.getSchemaName(), table.getName()),
            Optional.empty() /* versionOpt */,
            Optional.empty() /* timestampOpt */);
  }

  /**
   * Reads up to {@code maxResults} rows of a Delta table, rendered as a text table.
   *
   * @param table the table, as Unity Catalog returns it
   * @param temporaryCredentials the credentials for the table's storage, or null for local paths
   * @param maxResults the most rows to read
   * @param serverUrl the Unity Catalog server URL, used for a catalog-managed table
   * @param authToken the bearer token for the server, or null for none
   * @return the rows, with a header of column names and types
   */
  public static String readDeltaTable(
      TableInfo table,
      TemporaryCredentials temporaryCredentials,
      int maxResults,
      String serverUrl,
      String authToken) {
    Engine engine = getEngine(toUri(table.getStorageLocation()), temporaryCredentials);
    try {
      Snapshot snapshot = loadLatestSnapshot(engine, table, serverUrl, authToken);
      StructType readSchema = snapshot.getSchema();
      Object[] schema =
          readSchema.fields().stream()
              .map(x -> x.getName() + "(" + x.getDataType().toString() + ")")
              .toArray(String[]::new);
      AsciiTable at = new AsciiTable();
      at.addRule();
      at.addRow(schema);
      at.addRule();
      // might need to prune it later
      ScanBuilder scanBuilder = snapshot.getScanBuilder().withReadSchema(readSchema);
      List<Row> rowData =
          DeltaKernelReadUtils.readData(engine, readSchema, scanBuilder.build(), maxResults);
      for (Row row : rowData) {
        Object[] rowValues =
            IntStream.range(0, schema.length)
                .mapToObj(colOrdinal -> getCellValue(row, colOrdinal))
                .toArray();
        at.addRow(rowValues);
        at.addRule();
      }
      return at.render();
    } catch (Exception e) {
      throw new IllegalArgumentException("Failed to read Delta table", e);
    }
  }

  /**
   * The value of a column as an {@link AsciiTable} cell. AsciiTable takes a null cell as a column
   * span, so a null value of any type is shown as {@code null}.
   */
  private static String getCellValue(Row row, int colOrdinal) {
    String value = DeltaKernelReadUtils.getValue(row, colOrdinal);
    return value == null ? "null" : value;
  }

  // TODO : INTERVAL, CHAR and NULL, ARRAY, MAP, STRUCT
  public static StructType getSchema(List<ColumnInfo> columns) {
    StructType structType = new StructType();
    for (ColumnInfo column : columns) {
      DataType dataType = getDataType(column);
      structType = structType.add(column.getName(), dataType);
    }
    return structType;
  }

  public static DataType getDataType(ColumnInfo column) {
    if (column.getTypeName() == null) {
      throw new IllegalArgumentException("Column type is missing: " + column.getName());
    }
    if (column.getTypeName() == ColumnTypeName.DECIMAL) {
      if (column.getTypePrecision() == null || column.getTypeScale() == null) {
        throw new IllegalArgumentException(
            "DECIMAL column is missing precision or scale: " + column.getName());
      }
      return new DecimalType(column.getTypePrecision(), column.getTypeScale());
    }
    if (column.getTypeName() == ColumnTypeName.GEOMETRY
        || column.getTypeName() == ColumnTypeName.GEOGRAPHY) {
      return parseGeoType(column);
    }
    return findBasicTypeFromString(column.getTypeName().toString());
  }

  /** Reads a geo type, with its CRS and algorithm, from the column's {@code type_json}. */
  private static DataType parseGeoType(ColumnInfo column) {
    if (column.getTypeJson() == null) {
      throw new IllegalArgumentException("Column type JSON is missing: " + column.getName());
    }
    DataType parsed;
    try {
      parsed =
          DataTypeJsonSerDe.deserializeStructType(
                  "{\"type\":\"struct\",\"fields\":[" + column.getTypeJson() + "]}")
              .at(0)
              .getDataType();
    } catch (Exception e) {
      throw new IllegalArgumentException(
          "Failed to parse " + column.getTypeName() + " column type JSON: " + column.getName(), e);
    }
    if ((column.getTypeName() == ColumnTypeName.GEOMETRY && !(parsed instanceof GeometryType))
        || (column.getTypeName() == ColumnTypeName.GEOGRAPHY
            && !(parsed instanceof GeographyType))) {
      throw new IllegalArgumentException(
          "Column "
              + column.getName()
              + " type_json does not match type_name "
              + column.getTypeName()
              + ": "
              + parsed);
    }
    return parsed;
  }

  public static DataType findBasicTypeFromString(String typeText) {
    DataType dataType = null;
    switch (typeText) {
      case "INT":
        dataType = IntegerType.INTEGER;
        break;
      case "STRING":
      case "DOUBLE":
      case "BOOLEAN":
      case "LONG":
      case "FLOAT":
      case "SHORT":
      case "BYTE":
      case "DATE":
      case "TIMESTAMP":
      case "TIMESTAMP_NTZ":
      case "BINARY":
        dataType = BasePrimitiveType.createPrimitive(typeText.toLowerCase(Locale.ROOT));
        break;
      case "VARIANT":
        dataType = VariantType.VARIANT;
        break;
      default:
        throw new IllegalArgumentException("Unsupported basic data type: " + typeText);
    }
    return dataType;
  }
}
