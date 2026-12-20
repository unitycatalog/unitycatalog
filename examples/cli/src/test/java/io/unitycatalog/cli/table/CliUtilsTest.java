package io.unitycatalog.cli.table;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.StructType;
import io.unitycatalog.cli.delta.DeltaKernelUtils;
import io.unitycatalog.cli.delta.DeltaKernelWriteUtils;
import io.unitycatalog.cli.utils.CliUtils;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.FunctionParameterInfo;
import java.util.List;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public class CliUtilsTest {
  @Test
  public void testParseDecimalColumns() {
    List<ColumnInfo> columns =
        CliUtils.parseColumns(
            "price DECIMAL(12, 3), amount DECIMAL, tax decimal (10,2), qty DECIMAL(7), id INT");
    assertThat(columns)
        .extracting(
            ColumnInfo::getName,
            ColumnInfo::getTypeText,
            ColumnInfo::getTypePrecision,
            ColumnInfo::getTypeScale,
            ColumnInfo::getPosition)
        .containsExactly(
            tuple("price", "decimal(12,3)", 12, 3, 0),
            tuple("amount", "decimal(10,0)", 10, 0, 1),
            tuple("tax", "decimal(10,2)", 10, 2, 2),
            tuple("qty", "decimal(7,0)", 7, 0, 3),
            tuple("id", "int", 0, 0, 4));
    assertThat(columns.get(0).getTypeJson()).contains("\"type\":\"decimal(12,3)\"");
    assertThat(columns.get(1).getTypeJson()).contains("\"type\":\"decimal(10,0)\"");
    assertThat(DeltaKernelUtils.getSchema(columns.subList(0, 4)))
        .isEqualTo(
            new StructType()
                .add("price", new DecimalType(12, 3))
                .add("amount", new DecimalType(10, 0))
                .add("tax", new DecimalType(10, 2))
                .add("qty", new DecimalType(7, 0)));
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "price DECIMAL(12,3,4) | DECIMAL takes at most 2 parameters: (12,3,4)",
        "price DECIMAL(12,)    | Invalid DECIMAL parameters: (12,)",
        "price DECIMAL(,)      | Invalid DECIMAL parameters: (,)",
        "price DECIMAL()       | Invalid DECIMAL parameters: ()",
        "price DECIMAL(a,2)    | Invalid DECIMAL parameters: (a,2)",
        "price DECIMAL(5,-1)   | Invalid DECIMAL parameters: (5,-1)",
        "price DECIMAL(0,0)    | DECIMAL precision must be between 1 and 38: 0",
        "price DECIMAL(39,0)   | DECIMAL precision must be between 1 and 38: 39",
        "price DECIMAL(5,6)    | DECIMAL scale must be between 0 and precision 5: 6",
        "price DECIMAL(12,3    | Malformed DECIMAL parameters, expected DECIMAL(p) or DECIMAL(p,s)",
        "price DECIMAL[10,2]   | Malformed DECIMAL parameters, expected DECIMAL(p) or DECIMAL(p,s)",
        "price DECIMAL 10      | Malformed DECIMAL parameters, expected DECIMAL(p) or DECIMAL(p,s)",
        "price DECIMAL NOT NULL | Expected <name> <type>, got: price DECIMAL NOT NULL",
        "loc GEOMETRY NOT NULL | Expected <name> <type>, got: loc GEOMETRY NOT NULL",
        "loc GEOGRAPHY NOT NULL | Expected <name> <type>, got: loc GEOGRAPHY NOT NULL",
        "price DECIMAL(10,2) NOT NULL | Expected <name> <type>, got: price DECIMAL(10,2) NOT NULL",
        "loc GEOMETRY(OGC:CRS84) NOT NULL | Expected <name> <type>, got: loc GEOMETRY(OGC:CRS84)"
            + " NOT NULL",
        "a INT (5)             | INT does not accept parameters",
        "b INT()               | INT does not accept parameters",
        "rate DOUBLE(10,2)     | DOUBLE does not accept parameters",
        "code CHAR(10)         | CHAR does not accept parameters",
        "id INT(name STRING, age INT) | INT does not accept parameters",
        "x VARCHAR(10)         | Unsupported type: VARCHAR",
        "x VARCHAR             | Unsupported type: VARCHAR",
        "m MAP<STRING,INT>     | MAP columns are not supported",
        "tags ARRAY<INT>       | ARRAY columns are not supported",
        "s STRUCT<a: INT, b: STRING> | STRUCT columns are not supported"
      })
  public void testParseInvalidColumnTypes(String columns, String reason) {
    assertThatThrownBy(() -> CliUtils.parseColumns(columns))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid column definition: " + columns)
        .cause()
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(reason);
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {"DECIMAL(38,38) | 38 | 38", "DECIMAL(1,1) | 1 | 1", "DECIMAL(38,0) | 38 | 0"})
  public void testParseDecimalBoundaries(String type, int precision, int scale) {
    ColumnInfo column = CliUtils.parseColumns("price " + type).get(0);
    assertThat(column.getTypePrecision()).isEqualTo(precision);
    assertThat(column.getTypeScale()).isEqualTo(scale);
    assertThat(column.getTypeText()).isEqualTo("decimal(" + precision + "," + scale + ")");
    assertThat(DeltaKernelUtils.getDataType(column)).isEqualTo(new DecimalType(precision, scale));
  }

  @Test
  public void testParseColumnsKeepsEveryColumnNameExactly() {
    List<ColumnInfo> columns = CliUtils.parseColumns("café STRING, first-name  STRING,id INT");
    assertThat(columns)
        .extracting(ColumnInfo::getName, ColumnInfo::getTypeText, ColumnInfo::getPosition)
        .containsExactly(
            tuple("café", "string", 0), tuple("first-name", "string", 1), tuple("id", "int", 2));
    assertThat(DeltaKernelUtils.getSchema(columns).fieldNames())
        .containsExactly("café", "first-name", "id");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "id INT NOT NULL, name STRING",
        "id INT COMMENT 'key', name STRING",
        "id INT name STRING",
        "tags ARRAY<STRING>",
        "tags ARRAY",
        "attrs MAP",
        "point STRUCT",
        "id",
        "c DECIMAL extra",
        "full name STRING",
        "id INT, name$ STRING"
      })
  public void testParseColumnsRejectsSpecsItCannotFullyParse(String columns) {
    assertThatThrownBy(() -> CliUtils.parseColumns(columns))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Invalid column definition");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", ",", "id INT, , name STRING", "id INT,,", ", id INT"})
  public void testParseColumnsRejectsEmptyDefinitions(String columns) {
    assertThatThrownBy(() -> CliUtils.parseColumns(columns))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Empty column definition in: " + columns);
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "'id INT,'              | id",
        "'id INT, '             | id",
        "id INT, name STRING, | id,name"
      })
  public void testParseColumnsAcceptsOneTrailingComma(String columns, String names) {
    assertThat(CliUtils.parseColumns(columns))
        .extracting(ColumnInfo::getName)
        .containsExactly(names.split(","));
  }

  @Test
  public void testParseInputParamsUsesTheColumnSpecParser() {
    JSONObject json =
        new JSONObject().put("input_params", "amount DECIMAL(10,2),  first-name STRING");
    assertThat(CliUtils.parseInputParams(json).getParameters())
        .extracting(
            FunctionParameterInfo::getName,
            FunctionParameterInfo::getTypeName,
            FunctionParameterInfo::getTypeText,
            FunctionParameterInfo::getTypePrecision,
            FunctionParameterInfo::getTypeScale,
            FunctionParameterInfo::getPosition)
        .containsExactly(
            tuple("amount", ColumnTypeName.DECIMAL, "decimal(10,2)", 10, 2, 0),
            tuple("first-name", ColumnTypeName.STRING, "string", 0, 0, 1));
    assertThat(json.has("input_params")).isFalse();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"x INT NOT NULL", "x INT y INT", "x", "x DECIMAL NOT NULL", "x ARRAY<INT>"})
  public void testParseInputParamsRejectsSpecsItCannotFullyParse(String inputParams) {
    JSONObject json = new JSONObject().put("input_params", inputParams);
    assertThatThrownBy(() -> CliUtils.parseInputParams(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Invalid column definition");
  }

  @Test
  public void testParseGeoColumnsKeepsCrsAndAlgorithm() {
    List<ColumnInfo> columns =
        CliUtils.parseColumns(
            "a GEOMETRY, b geometry(OGC:CRS84), c GEOGRAPHY, d GEOGRAPHY(EPSG:4326,karney),"
                + " e geography(vincenty), f GEOMETRY (EPSG:3857), g GEOGRAPHY (EPSG:4326,"
                + " SPHERICAL), h GEOMETRY(EPSG:-1)");
    assertThat(columns)
        .extracting(
            ColumnInfo::getTypeName,
            ColumnInfo::getTypeText,
            ColumnInfo::getTypePrecision,
            ColumnInfo::getTypeScale)
        .containsExactly(
            tuple(ColumnTypeName.GEOMETRY, "geometry", 0, 0),
            tuple(ColumnTypeName.GEOMETRY, "geometry(OGC:CRS84)", 0, 0),
            tuple(ColumnTypeName.GEOGRAPHY, "geography", 0, 0),
            tuple(ColumnTypeName.GEOGRAPHY, "geography(EPSG:4326, karney)", 0, 0),
            tuple(ColumnTypeName.GEOGRAPHY, "geography(vincenty)", 0, 0),
            tuple(ColumnTypeName.GEOMETRY, "geometry(EPSG:3857)", 0, 0),
            tuple(ColumnTypeName.GEOGRAPHY, "geography(EPSG:4326, spherical)", 0, 0),
            tuple(ColumnTypeName.GEOMETRY, "geometry(EPSG:-1)", 0, 0));
    assertThat(columns.get(3).getTypeJson()).contains("\"type\":\"geography(EPSG:4326, karney)\"");
    assertThat(columns.get(5).getTypeJson()).contains("\"type\":\"geometry(EPSG:3857)\"");
    assertThat(columns.get(6).getTypeJson())
        .contains("\"type\":\"geography(EPSG:4326, spherical)\"");
    assertThat(columns.get(7).getTypeJson()).contains("\"type\":\"geometry(EPSG:-1)\"");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "g GEOMETRY()",
        "g GEOMETRY ( )",
        "g GEOMETRY(EPSG:3857",
        "g GEOMETRY (EPSG:3857",
        "g GEOMETRY(EPSG:4326, id INT",
        "g GEOMETRY[EPSG:4326]",
        "g GEOMETRY 4326",
        "g GEOMETRY(not_a_crs)",
        "g GEOMETRY(:4326)",
        "g GEOMETRY(EPSG:)",
        "g GEOMETRY(EPSG:-)",
        "g GEOMETRY(EPSG:--1)",
        "g GEOMETRY(\"EPSG:4326\")",
        "g GEOMETRY(EPSG:4326, spherical)",
        "g GEOGRAPHY()",
        "g GEOGRAPHY(EPSG:4326",
        "g GEOGRAPHY(EPSG:4326, spherical",
        "g GEOGRAPHY(EPSG:4326, )",
        "g GEOGRAPHY(, spherical)",
        "g GEOGRAPHY(EPSG:4326, bogus)",
        "g GEOGRAPHY(EPSG:4326, spherical, extra)",
        "g GEOGRAPHY(\"bad\")"
      })
  public void testParseGeoColumnsRejectsMalformedParameters(String columns) {
    assertThatThrownBy(() -> CliUtils.parseColumns(columns))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void testGeoColumnTypeComesFromTypeJson() {
    assertThat(
            DeltaKernelUtils.getSchema(
                CliUtils.parseColumns(
                    "a GEOMETRY, b geometry(EPSG:4326), c GEOGRAPHY, d"
                        + " GEOGRAPHY(EPSG:4326,karney), e geography(vincenty),"
                        + " f GEOGRAPHY(EPSG:4326), g GEOMETRY(EPSG:-1),"
                        + " h GEOGRAPHY (EPSG:4326, SPHERICAL)")))
        .isEqualTo(
            new StructType()
                .add("a", GeometryType.ofDefault())
                .add("b", GeometryType.ofCRS("EPSG:4326"))
                .add("c", GeographyType.ofDefault())
                .add("d", new GeographyType("EPSG:4326", "karney"))
                .add("e", GeographyType.ofAlgorithm("vincenty"))
                .add("f", GeographyType.ofCRS("EPSG:4326"))
                .add("g", GeometryType.ofCRS("EPSG:-1"))
                .add("h", new GeographyType("EPSG:4326", "spherical")));
    ColumnInfo noJson = new ColumnInfo().name("g").typeName(ColumnTypeName.GEOMETRY);
    assertThatThrownBy(() -> DeltaKernelUtils.getDataType(noJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Column type JSON is missing: g");

    ColumnInfo malformedJson =
        new ColumnInfo().name("g").typeName(ColumnTypeName.GEOMETRY).typeJson("{bad json");
    assertThatThrownBy(() -> DeltaKernelUtils.getDataType(malformedJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Failed to parse GEOMETRY column type JSON: g");

    ColumnInfo mismatchedType =
        new ColumnInfo()
            .name("g")
            .typeName(ColumnTypeName.GEOMETRY)
            .typeJson("{\"name\":\"g\",\"type\":\"geography\",\"nullable\":true,\"metadata\":{}}");
    assertThatThrownBy(() -> DeltaKernelUtils.getDataType(mismatchedType))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Column g type_json does not match type_name GEOMETRY");

    ColumnInfo mismatchedGeoReverse =
        new ColumnInfo()
            .name("g")
            .typeName(ColumnTypeName.GEOGRAPHY)
            .typeJson("{\"name\":\"g\",\"type\":\"geometry\",\"nullable\":true,\"metadata\":{}}");
    assertThatThrownBy(() -> DeltaKernelUtils.getDataType(mismatchedGeoReverse))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Column g type_json does not match type_name GEOGRAPHY");
  }

  @ParameterizedTest
  @CsvSource({
    "price, 'DECIMAL(10,2)'",
    "place, GEOMETRY",
    "area, 'GEOGRAPHY(OGC:CRS84, spherical)'",
    "flag, BOOLEAN",
    "day, DATE",
    "ts, TIMESTAMP",
    "ts_ntz, TIMESTAMP_NTZ",
    "payload, BINARY"
  })
  public void testWriteRejectsUnsupportedColumnType(String column, String type) {
    StructType schema =
        DeltaKernelUtils.getSchema(CliUtils.parseColumns("id INT, " + column + " " + type));
    assertThatThrownBy(() -> DeltaKernelWriteUtils.createVectorsFromSchema(schema, 1, 0))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "table write does not support column "
                + column
                + " of type "
                + schema.get(column).getDataType());
  }

  @Test
  public void testWriteGeneratesValuesForSupportedColumnTypes() {
    StructType schema =
        DeltaKernelUtils.getSchema(
            CliUtils.parseColumns(
                "id INT, b BYTE, s SHORT, i INT, l LONG, f FLOAT, d DOUBLE, str STRING"));
    int count = 100;
    ColumnVector[] vectors = DeltaKernelWriteUtils.createVectorsFromSchema(schema, count, 10);
    assertThat(vectors).hasSize(schema.length());
    for (int col = 0; col < vectors.length; col++) {
      assertThat(vectors[col].getDataType()).isEqualTo(schema.at(col).getDataType());
      assertThat(vectors[col].getSize()).isEqualTo(count);
    }
    for (int row = 0; row < count; row++) {
      assertThat(vectors[0].getInt(row)).isEqualTo(row + 11);
      assertThat(vectors[1].getByte(row)).isNotNegative();
      assertThat(vectors[2].getShort(row)).isBetween((short) 0, (short) 999);
      assertThat(vectors[3].getInt(row)).isBetween(0, 999);
      assertThat(vectors[4].getLong(row)).isBetween(0L, 999L);
      assertThat(vectors[5].getFloat(row)).isBetween(0f, 999f);
      assertThat(vectors[6].getDouble(row)).isGreaterThanOrEqualTo(0).isLessThan(1000);
      assertThat(vectors[7].getString(row)).matches("[A-Za-z]{10}");
    }
  }

  @ParameterizedTest
  @CsvSource({",", "10,", ",2"})
  public void testDecimalColumnWithoutPrecisionOrScaleFails(Integer precision, Integer scale) {
    ColumnInfo column =
        new ColumnInfo()
            .name("price")
            .typeName(ColumnTypeName.DECIMAL)
            .typePrecision(precision)
            .typeScale(scale);
    assertThatThrownBy(() -> DeltaKernelUtils.getDataType(column))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("DECIMAL column is missing precision or scale: price");
  }
}
