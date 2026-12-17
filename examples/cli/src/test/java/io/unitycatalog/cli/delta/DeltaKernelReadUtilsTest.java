package io.unitycatalog.cli.delta;

import static org.assertj.core.api.Assertions.assertThat;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.defaults.internal.data.vector.DefaultArrayVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultBinaryVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultIntVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultLongVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultMapVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultStructVector;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.utils.CloseableIterator;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class DeltaKernelReadUtilsTest {

  private static String readTimestamp(DataType type, long micros) throws IOException {
    ColumnVector vector = new DefaultLongVector(type, 1, Optional.empty(), new long[] {micros});
    StructType schema = new StructType().add("ts", type);
    try (CloseableIterator<Row> rows =
        new DefaultColumnarBatch(1, schema, new ColumnVector[] {vector}).getRows()) {
      return DeltaKernelReadUtils.getValue(rows.next(), 0);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "1704067200123456, 2024-01-01T00:00:00.123456",
    "1704067200000000, 2024-01-01T00:00",
    "1500000, 1970-01-01T00:00:01.500",
    "-1, 1969-12-31T23:59:59.999999",
    "-1500000, 1969-12-31T23:59:58.500",
    "-86399876544, 1969-12-31T00:00:00.123456"
  })
  public void testTimestampValues(long micros, String expected) throws IOException {
    assertThat(readTimestamp(TimestampType.TIMESTAMP, micros)).isEqualTo(expected);
    assertThat(readTimestamp(TimestampNTZType.TIMESTAMP_NTZ, micros)).isEqualTo(expected);
  }

  @ParameterizedTest
  @CsvSource({"GEOMETRY", "GEOGRAPHY"})
  public void testGeoValuesAreShownAsWkbHex(String kind) throws IOException {
    DataType type = kind.equals("GEOMETRY") ? GeometryType.ofDefault() : GeographyType.ofDefault();
    // POINT(1 2) as little-endian WKB.
    byte[] wkb = HexFormat.of().parseHex("0101000000000000000000f03f0000000000000040");
    ColumnVector vector = new DefaultBinaryVector(type, 3, new byte[][] {wkb, null, new byte[0]});
    StructType schema = new StructType().add("g", type);
    try (CloseableIterator<Row> rows =
        new DefaultColumnarBatch(3, schema, new ColumnVector[] {vector}).getRows()) {
      assertThat(DeltaKernelReadUtils.getValue(rows.next(), 0))
          .isEqualTo("0x0101000000000000000000f03f0000000000000040");
      assertThat(DeltaKernelReadUtils.getValue(rows.next(), 0)).isNull();
      assertThat(DeltaKernelReadUtils.getValue(rows.next(), 0)).isEqualTo("0x");
    }
  }

  private static ColumnVector strings(String... values) {
    byte[][] bytes = new byte[values.length][];
    for (int i = 0; i < values.length; i++) {
      bytes[i] = values[i] == null ? null : values[i].getBytes(StandardCharsets.UTF_8);
    }
    return new DefaultBinaryVector(StringType.STRING, values.length, bytes);
  }

  private static ColumnVector ints(DataType type, Integer... values) {
    boolean[] nulls = new boolean[values.length];
    int[] ints = new int[values.length];
    for (int i = 0; i < values.length; i++) {
      nulls[i] = values[i] == null;
      ints[i] = values[i] == null ? 0 : values[i];
    }
    return new DefaultIntVector(type, values.length, Optional.of(nulls), ints);
  }

  private static List<String> readColumn(ColumnVector vector) throws IOException {
    int size = vector.getSize();
    StructType schema = new StructType().add("c", vector.getDataType());
    List<String> values = new ArrayList<>();
    try (CloseableIterator<Row> rows =
        new DefaultColumnarBatch(size, schema, new ColumnVector[] {vector}).getRows()) {
      while (rows.hasNext()) {
        values.add(DeltaKernelReadUtils.getValue(rows.next(), 0));
      }
    }
    return values;
  }

  @Test
  public void testArrayValues() throws IOException {
    ArrayType type = new ArrayType(StringType.STRING, true);
    ColumnVector vector =
        new DefaultArrayVector(
            4,
            type,
            Optional.of(new boolean[] {false, false, false, true}),
            new int[] {0, 1, 4, 4, 4},
            strings("a", "b", null, "c"));
    assertThat(readColumn(vector)).containsExactly("[\"a\"]", "[\"b\", null, \"c\"]", "[]", null);
  }

  @Test
  public void testMapValues() throws IOException {
    MapType type = new MapType(StringType.STRING, DateType.DATE, true);
    ColumnVector vector =
        new DefaultMapVector(
            2,
            type,
            Optional.empty(),
            new int[] {0, 2, 2},
            strings("start", "end"),
            ints(DateType.DATE, 19723, null));
    assertThat(readColumn(vector))
        .containsExactly("{\"start\" -> 2024-01-01, \"end\" -> null}", "{}");
  }

  @Test
  public void testStructValues() throws IOException {
    StructType type = new StructType().add("x", IntegerType.INTEGER).add("d", DateType.DATE);
    ColumnVector vector =
        new DefaultStructVector(
            2,
            type,
            Optional.of(new boolean[] {false, true}),
            new ColumnVector[] {ints(IntegerType.INTEGER, 1, 2), ints(DateType.DATE, null, 19723)});
    assertThat(readColumn(vector)).containsExactly("{\"x\": 1, \"d\": null}", null);
  }

  @Test
  public void testNestedValues() throws IOException {
    StructType structType =
        new StructType()
            .add("id", IntegerType.INTEGER)
            .add("tags", new ArrayType(StringType.STRING, true));
    ColumnVector structs =
        new DefaultStructVector(
            3,
            structType,
            Optional.of(new boolean[] {false, true, false}),
            new ColumnVector[] {
              ints(IntegerType.INTEGER, 1, 0, 3),
              new DefaultArrayVector(
                  3,
                  new ArrayType(StringType.STRING, true),
                  Optional.empty(),
                  new int[] {0, 2, 2, 3},
                  strings("a", "b", "c"))
            });
    ColumnVector vector =
        new DefaultArrayVector(
            2, new ArrayType(structType, true), Optional.empty(), new int[] {0, 2, 3}, structs);
    assertThat(readColumn(vector))
        .containsExactly(
            "[{\"id\": 1, \"tags\": [\"a\", \"b\"]}, null]", "[{\"id\": 3, \"tags\": [\"c\"]}]");
  }

  @Test
  public void testNestedStringsBinaryAndFieldNamesPrintDistinctly() throws IOException {
    // An empty array and an array holding an empty string, and strings with quotes or separators.
    ColumnVector arrays =
        new DefaultArrayVector(
            4,
            new ArrayType(StringType.STRING, true),
            Optional.empty(),
            new int[] {0, 0, 1, 2, 4},
            strings("", "a, b", "\"q\"", "null"));
    assertThat(readColumn(arrays))
        .containsExactly("[]", "[\"\"]", "[\"a, b\"]", "[\"\\\"q\\\"\", \"null\"]");
    // Binary values that are not valid UTF-8 are shown as hex.
    ColumnVector binaries =
        new DefaultArrayVector(
            1,
            new ArrayType(BinaryType.BINARY, true),
            Optional.empty(),
            new int[] {0, 3},
            new DefaultBinaryVector(
                BinaryType.BINARY, 3, new byte[][] {{(byte) 0xff}, {(byte) 0xfe}, null}));
    assertThat(readColumn(binaries)).containsExactly("[0xff, 0xfe, null]");
    // A field name holding the separators is quoted like a string.
    StructType structType = new StructType().add("a: 1, b", IntegerType.INTEGER);
    ColumnVector structs =
        new DefaultStructVector(
            1, structType, Optional.empty(), new ColumnVector[] {ints(IntegerType.INTEGER, 2)});
    assertThat(readColumn(structs)).containsExactly("{\"a: 1, b\": 2}");
  }

  @Test
  public void testNestedFieldNamesOnColumnMappedTables() throws IOException {
    StructType physicalInner = new StructType().add("col-2", IntegerType.INTEGER);
    StructType physicalOuter = new StructType().add("col-1", physicalInner);
    ColumnVector structs =
        new DefaultStructVector(
            1,
            physicalOuter,
            Optional.empty(),
            new ColumnVector[] {
              new DefaultStructVector(
                  1,
                  physicalInner,
                  Optional.empty(),
                  new ColumnVector[] {ints(IntegerType.INTEGER, 7)})
            });
    StructType physicalElement = new StructType().add("col-4", IntegerType.INTEGER);
    ColumnVector arrays =
        new DefaultArrayVector(
            1,
            new ArrayType(physicalElement, true),
            Optional.empty(),
            new int[] {0, 1},
            new DefaultStructVector(
                1,
                physicalElement,
                Optional.empty(),
                new ColumnVector[] {ints(IntegerType.INTEGER, 1)}));
    StructType physicalValue = new StructType().add("col-6", IntegerType.INTEGER);
    ColumnVector maps =
        new DefaultMapVector(
            1,
            new MapType(StringType.STRING, physicalValue, true),
            Optional.empty(),
            new int[] {0, 1},
            strings("k"),
            new DefaultStructVector(
                1,
                physicalValue,
                Optional.empty(),
                new ColumnVector[] {ints(IntegerType.INTEGER, 2)}));
    StructType physicalSchema =
        new StructType()
            .add("col-0", physicalOuter)
            .add("col-3", arrays.getDataType())
            .add("col-5", maps.getDataType());
    StructType logicalSchema =
        new StructType()
            .add("s", new StructType().add("a", new StructType().add("b", IntegerType.INTEGER)))
            .add("arr", new ArrayType(new StructType().add("c", IntegerType.INTEGER), true))
            .add(
                "m",
                new MapType(
                    StringType.STRING, new StructType().add("d", IntegerType.INTEGER), true));
    ColumnarBatch batch =
        new DefaultColumnarBatch(1, physicalSchema, new ColumnVector[] {structs, arrays, maps})
            .withNewSchema(logicalSchema);
    try (CloseableIterator<Row> rows = batch.getRows()) {
      Row row = rows.next();
      assertThat(DeltaKernelReadUtils.getValue(row, 0)).isEqualTo("{\"a\": {\"b\": 7}}");
      assertThat(DeltaKernelReadUtils.getValue(row, 1)).isEqualTo("[{\"c\": 1}]");
      assertThat(DeltaKernelReadUtils.getValue(row, 2)).isEqualTo("{\"k\" -> {\"d\": 2}}");
    }
  }
}
