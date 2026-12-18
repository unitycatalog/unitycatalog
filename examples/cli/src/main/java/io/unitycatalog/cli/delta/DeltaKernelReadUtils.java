package io.unitycatalog.cli.delta;

import static io.delta.kernel.internal.util.Utils.singletonCloseableIterator;

import com.fasterxml.jackson.core.io.JsonStringEncoder;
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
import java.math.BigDecimal;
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
    return getValue(dataType, new RowCell(row, columnOrdinal));
  }

  /**
   * Renders a value using the logical {@code dataType} passed down from the read schema. Nested
   * rows and vectors are not used for types because on column-mapped tables they carry physical
   * field names.
   */
  private static String getValue(DataType dataType, Cell cell) {
    if (cell.isNull()) {
      return null;
    } else if (dataType instanceof BooleanType) {
      return Boolean.toString(cell.getBoolean());
    } else if (dataType instanceof ByteType) {
      return Byte.toString(cell.getByte());
    } else if (dataType instanceof ShortType) {
      return Short.toString(cell.getShort());
    } else if (dataType instanceof IntegerType) {
      return Integer.toString(cell.getInt());
    } else if (dataType instanceof DateType) {
      // DateType data is stored internally as the number of days since 1970-01-01
      int daysSinceEpochUTC = cell.getInt();
      return LocalDate.ofEpochDay(daysSinceEpochUTC).toString();
    } else if (dataType instanceof LongType) {
      return Long.toString(cell.getLong());
    } else if (dataType instanceof TimestampType || dataType instanceof TimestampNTZType) {
      // Both are microseconds since epoch, TIMESTAMP in UTC and TIMESTAMP_NTZ with no zone
      Instant instant = Instant.EPOCH.plus(cell.getLong(), ChronoUnit.MICROS);
      return LocalDateTime.ofInstant(instant, ZoneOffset.UTC).toString();
    } else if (dataType instanceof FloatType) {
      return Float.toString(cell.getFloat());
    } else if (dataType instanceof DoubleType) {
      return Double.toString(cell.getDouble());
    } else if (dataType instanceof StringType) {
      return cell.getString();
    } else if (dataType instanceof BinaryType) {
      return new String(cell.getBinary());
    } else if (dataType instanceof DecimalType) {
      return cell.getDecimal().toString();
    } else if (dataType instanceof GeometryType || dataType instanceof GeographyType) {
      // The value is well-known binary (WKB); show it as hex.
      return "0x" + HexFormat.of().formatHex(cell.getBinary());
    } else if (dataType instanceof StructType structType) {
      return IntStream.range(0, structType.length())
          .mapToObj(
              i ->
                  quoteNested(structType.at(i).getName())
                      + ": "
                      + getNestedValue(structType.at(i).getDataType(), cell.field(i)))
          .collect(Collectors.joining(", ", "{", "}"));
    } else if (dataType instanceof ArrayType arrayType) {
      ArrayValue array = cell.getArray();
      ColumnVector elements = array.getElements();
      return IntStream.range(0, array.getSize())
          .mapToObj(i -> getNestedValue(arrayType.getElementType(), new VectorCell(elements, i)))
          .collect(Collectors.joining(", ", "[", "]"));
    } else if (dataType instanceof MapType mapType) {
      MapValue map = cell.getMap();
      ColumnVector keys = map.getKeys();
      ColumnVector values = map.getValues();
      return IntStream.range(0, map.getSize())
          .mapToObj(
              i ->
                  getNestedValue(mapType.getKeyType(), new VectorCell(keys, i))
                      + " -> "
                      + getNestedValue(mapType.getValueType(), new VectorCell(values, i)))
          .collect(Collectors.joining(", ", "{", "}"));
    } else {
      throw new UnsupportedOperationException("unsupported data type: " + dataType);
    }
  }

  /**
   * Renders a value inside an array, map or struct. Strings are quoted and binary values are shown
   * as hex, so distinct values print distinctly: an empty array is {@code []} and an array holding
   * an empty string is {@code [""]}.
   */
  private static String getNestedValue(DataType dataType, Cell cell) {
    if (cell.isNull()) {
      return "null";
    }
    if (dataType instanceof StringType) {
      return quoteNested(cell.getString());
    }
    if (dataType instanceof BinaryType) {
      return "0x" + HexFormat.of().formatHex(cell.getBinary());
    }
    return getValue(dataType, cell);
  }

  private static String quoteNested(String value) {
    return "\"" + new String(JsonStringEncoder.getInstance().quoteAsString(value)) + "\"";
  }

  /** One value inside a {@link Row} or a {@link ColumnVector}. */
  private interface Cell {
    boolean isNull();

    boolean getBoolean();

    byte getByte();

    short getShort();

    int getInt();

    long getLong();

    float getFloat();

    double getDouble();

    String getString();

    byte[] getBinary();

    BigDecimal getDecimal();

    ArrayValue getArray();

    MapValue getMap();

    Cell field(int fieldOrdinal);
  }

  private record RowCell(Row row, int ordinal) implements Cell {
    @Override
    public boolean isNull() {
      return row.isNullAt(ordinal);
    }

    @Override
    public boolean getBoolean() {
      return row.getBoolean(ordinal);
    }

    @Override
    public byte getByte() {
      return row.getByte(ordinal);
    }

    @Override
    public short getShort() {
      return row.getShort(ordinal);
    }

    @Override
    public int getInt() {
      return row.getInt(ordinal);
    }

    @Override
    public long getLong() {
      return row.getLong(ordinal);
    }

    @Override
    public float getFloat() {
      return row.getFloat(ordinal);
    }

    @Override
    public double getDouble() {
      return row.getDouble(ordinal);
    }

    @Override
    public String getString() {
      return row.getString(ordinal);
    }

    @Override
    public byte[] getBinary() {
      return row.getBinary(ordinal);
    }

    @Override
    public BigDecimal getDecimal() {
      return row.getDecimal(ordinal);
    }

    @Override
    public ArrayValue getArray() {
      return row.getArray(ordinal);
    }

    @Override
    public MapValue getMap() {
      return row.getMap(ordinal);
    }

    @Override
    public Cell field(int fieldOrdinal) {
      return new RowCell(row.getStruct(ordinal), fieldOrdinal);
    }
  }

  private record VectorCell(ColumnVector vector, int rowId) implements Cell {
    @Override
    public boolean isNull() {
      return vector.isNullAt(rowId);
    }

    @Override
    public boolean getBoolean() {
      return vector.getBoolean(rowId);
    }

    @Override
    public byte getByte() {
      return vector.getByte(rowId);
    }

    @Override
    public short getShort() {
      return vector.getShort(rowId);
    }

    @Override
    public int getInt() {
      return vector.getInt(rowId);
    }

    @Override
    public long getLong() {
      return vector.getLong(rowId);
    }

    @Override
    public float getFloat() {
      return vector.getFloat(rowId);
    }

    @Override
    public double getDouble() {
      return vector.getDouble(rowId);
    }

    @Override
    public String getString() {
      return vector.getString(rowId);
    }

    @Override
    public byte[] getBinary() {
      return vector.getBinary(rowId);
    }

    @Override
    public BigDecimal getDecimal() {
      return vector.getDecimal(rowId);
    }

    @Override
    public ArrayValue getArray() {
      return vector.getArray(rowId);
    }

    @Override
    public MapValue getMap() {
      return vector.getMap(rowId);
    }

    @Override
    public Cell field(int fieldOrdinal) {
      return new VectorCell(vector.getChild(fieldOrdinal), rowId);
    }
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
