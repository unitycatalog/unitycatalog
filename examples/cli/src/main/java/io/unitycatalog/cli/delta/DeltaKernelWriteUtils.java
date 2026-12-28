package io.unitycatalog.cli.delta;

import static io.delta.kernel.internal.util.Utils.toCloseableIterator;

import io.delta.kernel.DataWriteContext;
import io.delta.kernel.Operation;
import io.delta.kernel.Table;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionBuilder;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import io.unitycatalog.cli.UnityCatalogCli;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TemporaryCredentials;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.stream.Collectors;

/**
 * Helper class to write a sample Delta table. Generates random data conforming to the given schema
 * and writes it to the given table path. For adding more data types, add the corresponding methods
 * in the ColumnVectorUtils class. Most of the code in this class has been copied from <a
 * href="https://github.com/delta-io/delta/blob/master/kernel/examples/kernel-examples/src/main/java/io/delta/kernel/examples/BaseTableWriter.java">BaseTableWriter.java</a>
 */
public class DeltaKernelWriteUtils {

  static String accessKey = "";
  static String secretKey = "";
  static String sessionToken = "";
  private static final Random random = new Random();

  /**
   * Appends sample data to a Delta table. A catalog-managed table's commit goes through Unity
   * Catalog; any other table's commit goes to its storage path.
   *
   * @param table the table, as Unity Catalog returns it
   * @param temporaryCredentials the credentials for the table's storage, or null for local paths
   * @param serverUrl the Unity Catalog server URL, used for a catalog-managed table
   * @param authToken the bearer token for the server, or null for none
   * @return a message naming the table written to
   */
  public static String writeSampleDataToDeltaTable(
      TableInfo table,
      TemporaryCredentials temporaryCredentials,
      String serverUrl,
      String authToken) {
    String tablePath = table.getStorageLocation();
    try {
      Engine engine =
          DeltaKernelUtils.getEngine(DeltaKernelUtils.toUri(tablePath), temporaryCredentials);
      String kernelPath = DeltaKernelUtils.toKernelPath(tablePath);
      if (DeltaKernelUtils.isCatalogManaged(table)) {
        // Unity Catalog keeps a limited number of unpublished commits and refuses more, so publish
        // them to _delta_log first.
        Transaction txn =
            DeltaKernelUtils.loadLatestSnapshot(engine, table, serverUrl, authToken)
                .publish(engine)
                .buildUpdateTableTransaction(UnityCatalogCli.class.toString(), Operation.WRITE)
                .build(engine);
        appendSampleData(engine, txn, kernelPath);
      } else {
        writeSampleDataToExistingDeltaTable(
            engine, kernelPath, DeltaKernelUtils.getSchema(table.getColumns()));
      }
      return "Table written to successfully at: " + tablePath;
    } catch (Exception e) {
      throw new IllegalArgumentException("Failed to write to delta table", e);
    }
  }

  /**
   * Appends sample data to the Delta table at the given path. If the path has no Delta log yet, the
   * table is created with the given schema in the same commit; otherwise the rows follow the
   * table's own schema.
   */
  public static void writeSampleDataToExistingDeltaTable(
      Engine engine, String tablePath, StructType tableSchema) throws IOException {
    // Create a `Table` object with the given destination table path
    Table table = Table.forPath(engine, tablePath);
    boolean isNewTable = isNewTable(engine, table);
    // Create a transaction builder to build the transaction
    TransactionBuilder txnBuilder =
        table.createTransactionBuilder(
            engine,
            UnityCatalogCli.class.toString(), /* engineInfo */
            isNewTable ? Operation.CREATE_TABLE : Operation.WRITE);
    // Set the schema of the new table on the transaction builder
    if (isNewTable) {
      txnBuilder = txnBuilder.withSchema(engine, tableSchema);
    }
    appendSampleData(engine, txnBuilder.build(engine), tablePath);
  }

  /**
   * Writes 15 rows of sample data with {@code txn} and commits it. The rows follow the schema of
   * the transaction, since the columns registered in Unity Catalog can differ from the Delta
   * schema. Each batch of rows goes to one partition of a partitioned table.
   */
  private static void appendSampleData(Engine engine, Transaction txn, String tablePath)
      throws IOException {
    StructType tableSchema = txn.getSchema(engine);
    List<String> partitionColumns = txn.getPartitionColumns(engine);
    Row txnState = txn.getTransactionState(engine);
    List<FilteredColumnarBatch> batches = new ArrayList<>();
    List<Map<String, Literal>> batchPartitionValues = new ArrayList<>();
    for (int offset = 0; offset < 15; offset += 5) {
      ColumnVector[] vectors = createVectorsFromSchema(tableSchema, 5, offset);
      Map<String, Literal> partitionValues = new HashMap<>();
      for (String partitionColumn : partitionColumns) {
        int index = partitionColumnIndex(tableSchema, partitionColumn);
        Literal value = firstValueAsLiteral(vectors[index]);
        partitionValues.put(partitionColumn, value);
        vectors[index] =
            ColumnVectorUtils.createVector(
                Collections.nCopies(5, value.getValue()),
                value.getDataType(),
                row -> value.getValue());
      }
      batches.add(
          new FilteredColumnarBatch(
              new DefaultColumnarBatch(5, tableSchema, vectors), Optional.empty()));
      batchPartitionValues.add(partitionValues);
    }
    List<Row> dataActions = new ArrayList<>();
    if (partitionColumns.isEmpty()) {
      writeBatches(engine, txnState, batches, Collections.emptyMap(), dataActions);
    } else {
      for (int i = 0; i < batches.size(); i++) {
        writeBatches(
            engine, txnState, List.of(batches.get(i)), batchPartitionValues.get(i), dataActions);
      }
    }
    TransactionCommitResult commitResult =
        txn.commit(
            engine,
            CloseableIterable.inMemoryIterable(toCloseableIterator(dataActions.iterator())));
    // Check the transaction commit result
    if (commitResult.getVersion() >= 0) {
      System.out.println("Table written to successfully at: " + tablePath);
    } else {
      throw new RuntimeException("Table writing failed");
    }
  }

  /** Writes the batches to one partition and adds their append actions to {@code dataActions}. */
  private static void writeBatches(
      Engine engine,
      Row txnState,
      List<FilteredColumnarBatch> batches,
      Map<String, Literal> partitionValues,
      List<Row> dataActions)
      throws IOException {
    // Transform the logical data to the physical data that is written to the Parquet files
    CloseableIterator<FilteredColumnarBatch> physicalData =
        Transaction.transformLogicalData(
            engine, txnState, toCloseableIterator(batches.iterator()), partitionValues);
    DataWriteContext writeContext = Transaction.getWriteContext(engine, txnState, partitionValues);
    CloseableIterator<DataFileStatus> dataFiles =
        engine
            .getParquetHandler()
            .writeParquetFiles(
                // The target directory is a URI; the default handler reads it as a Hadoop path.
                DeltaKernelUtils.decodeLocalFileUri(writeContext.getTargetDirectory()),
                physicalData,
                writeContext.getStatisticsColumns());
    try (CloseableIterator<Row> actions =
        Transaction.generateAppendActions(engine, txnState, dataFiles, writeContext)) {
      actions.forEachRemaining(dataActions::add);
    }
  }

  /**
   * Delta Kernel looks up partition columns in the schema by their exact name when it writes, so a
   * column that differs only in case cannot be written either way.
   */
  private static int partitionColumnIndex(StructType schema, String column) {
    int index = schema.indexOf(column);
    if (index < 0) {
      throw new IllegalArgumentException(
          "Partition column " + column + " does not match the name of any column in the schema");
    }
    return index;
  }

  private static Literal firstValueAsLiteral(ColumnVector vector) {
    DataType dataType = vector.getDataType();
    if (dataType == IntegerType.INTEGER) {
      return Literal.ofInt(vector.getInt(0));
    } else if (dataType == StringType.STRING) {
      return Literal.ofString(vector.getString(0));
    } else if (dataType == DoubleType.DOUBLE) {
      return Literal.ofDouble(vector.getDouble(0));
    } else if (dataType == ByteType.BYTE) {
      return Literal.ofByte(vector.getByte(0));
    } else if (dataType == LongType.LONG) {
      return Literal.ofLong(vector.getLong(0));
    } else if (dataType == FloatType.FLOAT) {
      return Literal.ofFloat(vector.getFloat(0));
    } else if (dataType == ShortType.SHORT) {
      return Literal.ofShort(vector.getShort(0));
    }
    throw new UnsupportedOperationException(
        "table write does not support partition columns of type " + dataType);
  }

  private static boolean isNewTable(Engine engine, Table table) {
    try {
      table.getLatestSnapshot(engine);
      return false;
    } catch (TableNotFoundException e) {
      return true;
    }
  }

  // Method to create ColumnVectors based on the schema
  @SuppressWarnings("unchecked")
  public static ColumnVector[] createVectorsFromSchema(StructType schema, int count, int offset) {
    ColumnVector[] vectors = new ColumnVector[schema.length()];
    for (int i = 0; i < schema.length(); i++) {
      StructField field = schema.at(i);
      DataType dataType = field.getDataType();
      List<?> values;
      if (dataType == IntegerType.INTEGER) {
        values =
            generateRandomValues(dataType, count, field.getName().equalsIgnoreCase("id"), offset);
        vectors[i] = intVector((List<Integer>) values);
      } else if (dataType == StringType.STRING) {
        values = generateRandomValues(dataType, count, false, offset);
        vectors[i] = stringVector((List<String>) values);
      } else if (dataType == DoubleType.DOUBLE) {
        values = generateRandomValues(dataType, count, false, offset);
        vectors[i] = doubleVector((List<Double>) values);
      } else if (dataType == ByteType.BYTE) {
        values = generateRandomValues(dataType, count, false, offset);
        vectors[i] = byteVector((List<Byte>) values);
      } else if (dataType == LongType.LONG) {
        values = generateRandomValues(dataType, count, false, offset);
        vectors[i] = longVector((List<Long>) values);
      } else if (dataType == FloatType.FLOAT) {
        values = generateRandomValues(dataType, count, false, offset);
        vectors[i] = floatVector((List<Float>) values);
      } else if (dataType == ShortType.SHORT) {
        values = generateRandomValues(dataType, count, false, offset);
        vectors[i] = shortVector((List<Short>) values);
      } else {
        throw new UnsupportedOperationException(
            "table write does not support column " + field.getName() + " of type " + dataType);
      }
    }
    return vectors;
  }

  // Utility function to generate random values based on the data type and whether it's an ID
  @SuppressWarnings("unchecked")
  public static <T> List<T> generateRandomValues(
      DataType dataType, int count, boolean isId, int offset) {
    List<T> values = new ArrayList<>(count);
    if (isId && dataType == IntegerType.INTEGER) {
      // Generate monotonically increasing IDs
      for (int i = 0; i < count; i++) {
        values.add((T) Integer.valueOf(i + 1 + offset)); // IDs starting from 1
      }
    } else {
      for (int i = 0; i < count; i++) {
        if (dataType == DoubleType.DOUBLE) {
          values.add((T) (Double) (random.nextDouble() * 1000)); // Random double values
        } else if (dataType == StringType.STRING) {
          values.add((T) generateRandomString(10)); // Random string of length 10
        } else if (dataType == IntegerType.INTEGER) {
          values.add((T) (Integer) random.nextInt(1000)); // Random integer values
        } else if (dataType == ByteType.BYTE) {
          // A bound above Byte.MAX_VALUE + 1 would wrap into negative values
          values.add((T) (Byte) (byte) random.nextInt(Byte.MAX_VALUE + 1));
        } else if (dataType == LongType.LONG) {
          values.add((T) (Long) (long) random.nextInt(1000)); // Random long values
        } else if (dataType == FloatType.FLOAT) {
          values.add((T) (Float) (float) random.nextInt(1000)); // Random float values
        } else if (dataType == ShortType.SHORT) {
          values.add((T) (Short) (short) random.nextInt(1000)); // Random short values
        }
        // Add more types as needed
      }
    }
    return values;
  }

  // Helper method to generate a random string of a given length
  private static String generateRandomString(int length) {
    String characters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    return random
        .ints(length, 0, characters.length())
        .mapToObj(i -> String.valueOf(characters.charAt(i)))
        .collect(Collectors.joining());
  }

  static ColumnVector doubleVector(List<Double> data) {
    return ColumnVectorUtils.createVector(data, DoubleType.DOUBLE, data::get);
  }

  static ColumnVector stringVector(List<String> data) {
    return ColumnVectorUtils.createVector(data, StringType.STRING, data::get);
  }

  static ColumnVector intVector(List<Integer> data) {
    return ColumnVectorUtils.createVector(data, IntegerType.INTEGER, data::get);
  }

  static ColumnVector byteVector(List<Byte> data) {
    return ColumnVectorUtils.createVector(data, ByteType.BYTE, data::get);
  }

  static ColumnVector longVector(List<Long> data) {
    return ColumnVectorUtils.createVector(data, LongType.LONG, data::get);
  }

  static ColumnVector floatVector(List<Float> data) {
    return ColumnVectorUtils.createVector(data, FloatType.FLOAT, data::get);
  }

  static ColumnVector shortVector(List<Short> data) {
    return ColumnVectorUtils.createVector(data, ShortType.SHORT, data::get);
  }
}
