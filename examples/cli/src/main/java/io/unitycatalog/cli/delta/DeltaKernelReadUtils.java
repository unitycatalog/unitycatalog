package io.unitycatalog.cli.delta;

import static io.delta.kernel.internal.util.Utils.singletonCloseableIterator;

import de.vandermeer.asciitable.AsciiTable;
import io.delta.kernel.Scan;
import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.data.ChildVectorBasedRow;
import io.delta.kernel.internal.data.ScanStateRow;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Utility class to read data from a Delta table. It helps read data from delta file existing at the
 * given table path and prints the contents to the console with the help of the {@link AsciiTable}
 * class. The code has evolved from examples provided in <a
 * href="https://github.com/delta-io/delta/blob/master/kernel/examples/kernel-examples/src/main/java/io/delta/kernel/examples/BaseTableReader.java">BaseTableReader.java</a>
 */
public class DeltaKernelReadUtils {

  protected static List<Row> getData(FilteredColumnarBatch data, int maxRowsToPrint) {
    int printedRowCount = 0;
    List<Row> toReturn = new ArrayList<>();
    try (CloseableIterator<Row> rows = data.getRows()) {
      while (rows.hasNext()) {
        toReturn.add(rows.next());
        printedRowCount++;
        if (printedRowCount == maxRowsToPrint) {
          break;
        }
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    return toReturn;
  }

  public static String getValue(Row row, int columnOrdinal) {
    DataType dataType = row.getSchema().at(columnOrdinal).getDataType();
    if (row.isNullAt(columnOrdinal)) {
      return null;
    } else if (dataType instanceof BooleanType) {
      return Boolean.toString(row.getBoolean(columnOrdinal));
    } else if (dataType instanceof ByteType) {
      return Byte.toString(row.getByte(columnOrdinal));
    } else if (dataType instanceof ShortType) {
      return Short.toString(row.getShort(columnOrdinal));
    } else if (dataType instanceof IntegerType) {
      return Integer.toString(row.getInt(columnOrdinal));
    } else if (dataType instanceof DateType) {
      // DateType data is stored internally as the number of days since 1970-01-01
      int daysSinceEpochUTC = row.getInt(columnOrdinal);
      return LocalDate.ofEpochDay(daysSinceEpochUTC).toString();
    } else if (dataType instanceof LongType) {
      return Long.toString(row.getLong(columnOrdinal));
    } else if (dataType instanceof TimestampType || dataType instanceof TimestampNTZType) {
      // Both are microseconds since epoch, TIMESTAMP in UTC and TIMESTAMP_NTZ with no zone
      Instant instant = Instant.EPOCH.plus(row.getLong(columnOrdinal), ChronoUnit.MICROS);
      return LocalDateTime.ofInstant(instant, ZoneOffset.UTC).toString();
    } else if (dataType instanceof FloatType) {
      return Float.toString(row.getFloat(columnOrdinal));
    } else if (dataType instanceof DoubleType) {
      return Double.toString(row.getDouble(columnOrdinal));
    } else if (dataType instanceof StringType) {
      return row.getString(columnOrdinal);
    } else if (dataType instanceof BinaryType) {
      return new String(row.getBinary(columnOrdinal));
    } else if (dataType instanceof DecimalType) {
      return row.getDecimal(columnOrdinal).toString();
    } else if (dataType instanceof GeometryType || dataType instanceof GeographyType) {
      // The value is well-known binary (WKB); show it as hex.
      return "0x" + HexFormat.of().formatHex(row.getBinary(columnOrdinal));
    } else if (dataType instanceof StructType) {
      Row struct = row.getStruct(columnOrdinal);
      StructType structType = (StructType) dataType;
      return IntStream.range(0, structType.length())
          .mapToObj(i -> structType.at(i).getName() + ": " + getNestedValue(struct, i))
          .collect(Collectors.joining(", ", "{", "}"));
    } else if (dataType instanceof ArrayType) {
      ArrayValue array = row.getArray(columnOrdinal);
      ColumnVector elements = array.getElements();
      return IntStream.range(0, array.getSize())
          .mapToObj(i -> getNestedValue(elements, i))
          .collect(Collectors.joining(", ", "[", "]"));
    } else if (dataType instanceof MapType) {
      MapValue map = row.getMap(columnOrdinal);
      ColumnVector keys = map.getKeys();
      ColumnVector values = map.getValues();
      return IntStream.range(0, map.getSize())
          .mapToObj(i -> getNestedValue(keys, i) + " -> " + getNestedValue(values, i))
          .collect(Collectors.joining(", ", "{", "}"));
    } else {
      throw new UnsupportedOperationException("unsupported data type: " + dataType);
    }
  }

  private static String getNestedValue(Row row, int columnOrdinal) {
    return String.valueOf(getValue(row, columnOrdinal));
  }

  private static String getNestedValue(ColumnVector vector, int rowId) {
    StructType schema = new StructType().add("value", vector.getDataType());
    Row row =
        new ChildVectorBasedRow(rowId, schema) {
          @Override
          protected ColumnVector getChild(int ordinal) {
            return vector;
          }
        };
    return getNestedValue(row, 0);
  }

  public static List<Row> readData(Engine engine, StructType readSchema, Scan scan, int maxRowCount)
      throws IOException {
    // printSchema(readSchema);
    List<Row> toReturn = new ArrayList<>();
    Row scanState = scan.getScanState(engine);
    CloseableIterator<FilteredColumnarBatch> scanFileIter = scan.getScanFiles(engine);
    int readRecordCount = 0;
    try {
      StructType physicalReadSchema = ScanStateRow.getPhysicalDataReadSchema(scanState);
      outer:
      while (scanFileIter.hasNext()) {
        FilteredColumnarBatch scanFilesBatch = scanFileIter.next();
        try (CloseableIterator<Row> scanFileRows = scanFilesBatch.getRows()) {
          while (scanFileRows.hasNext()) {
            Row scanFileRow = scanFileRows.next();
            FileStatus fileStatus = InternalScanFileUtils.getAddFileStatus(scanFileRow);
            CloseableIterator<ColumnarBatch> physicalDataIter =
                engine
                    .getParquetHandler()
                    .readParquetFiles(
                        singletonCloseableIterator(fileStatus),
                        physicalReadSchema,
                        Optional.empty())
                    .map(FileReadResult::getData);
            try (CloseableIterator<FilteredColumnarBatch> transformedData =
                Scan.transformPhysicalData(engine, scanState, scanFileRow, physicalDataIter)) {
              while (transformedData.hasNext()) {
                FilteredColumnarBatch filteredData = transformedData.next();
                List<Row> rows = getData(filteredData, maxRowCount - readRecordCount);
                readRecordCount += rows.size();
                toReturn.addAll(rows);
                if (readRecordCount >= maxRowCount) {
                  break outer;
                }
              }
            }
          }
        }
      }
    } finally {
      scanFileIter.close();
    }
    return toReturn;
  }
}
