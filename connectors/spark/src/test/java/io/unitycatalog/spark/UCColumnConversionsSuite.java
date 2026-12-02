package io.unitycatalog.spark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.model.ColumnInfo;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Unit tests for the Spark V2 {@code Column} &lt;-&gt; UC {@code ColumnInfo.type_json} round-trip
 * helpers in {@link UCColumnConversions}. Pins the wire-format contract: a happy-path round-trip
 * plus the three malformed-input guards that {@code parseColumnJson} adds so a bad/missing {@code
 * type_json} fails with a clear, actionable message instead of an opaque cast/parse exception out
 * of the view-load path.
 *
 * <p>The shared helpers preserve DDL collation and JSON field attributes on every supported Spark
 * version.
 */
public class UCColumnConversionsSuite {

  static Stream<Arguments> viewTypes() {
    DataType collated = DataType.fromDDL("string collate UTF8_LCASE");
    Metadata nested = new MetadataBuilder().putString("comment", "nested").build();
    return Stream.of(
        Arguments.of("string collate UTF8_LCASE", DataTypes.StringType, collated),
        Arguments.of(
            "array<string collate UTF8_LCASE>",
            DataTypes.createArrayType(DataTypes.StringType, false),
            DataTypes.createArrayType(collated, false)),
        Arguments.of(
            "map<string collate UTF8_LCASE,array<string collate UTF8_LCASE>>",
            DataTypes.createMapType(
                DataTypes.StringType,
                DataTypes.createArrayType(DataTypes.StringType, false),
                false),
            DataTypes.createMapType(collated, DataTypes.createArrayType(collated, false), false)),
        Arguments.of(
            "struct<label:string collate UTF8_LCASE>",
            new StructType(
                new StructField[] {new StructField("label", DataTypes.StringType, false, nested)}),
            new StructType(new StructField[] {new StructField("label", collated, false, nested)})));
  }

  @ParameterizedTest
  @MethodSource("viewTypes")
  public void viewColumnsCombineSqlCollationWithJsonAttributes(
      String sql, DataType jsonType, DataType expected) {
    var field =
        new StructField(
            "c",
            jsonType,
            false,
            new MetadataBuilder()
                .putString("comment", "a column")
                .putString("owner", "test")
                .build());
    var column =
        new ColumnInfo().typeText(sql).typeJson(UCColumnConversions.toStructFieldJson(field));
    Column parsed = UCColumnConversions.parseViewColumn(column);
    assertThat(parsed.dataType()).isEqualTo(expected);
    assertThat(parsed.nullable()).isFalse();
    assertThat(parsed.comment()).isEqualTo("a column");
    assertThat(Metadata.fromJson(parsed.metadataInJSON()).getString("owner")).isEqualTo("test");
  }

  static Stream<Arguments> inconsistentViewTypes() {
    return Stream.of(
        Arguments.of("int", "bigint"),
        Arguments.of("string", "char(4)"),
        Arguments.of("char(4)", "string"),
        Arguments.of("string", "varchar(4)"),
        Arguments.of("varchar(4)", "string"),
        Arguments.of("varchar(4)", "varchar(8)"),
        Arguments.of("array<int>", "array<bigint>"),
        Arguments.of("map<int,string>", "map<bigint,string>"),
        Arguments.of("struct<a:int>", "struct<a:int,b:int>"),
        Arguments.of("struct<a:int>", "struct<b:int>"));
  }

  @ParameterizedTest
  @MethodSource("inconsistentViewTypes")
  public void viewColumnsRejectConflictingSqlAndJsonTypes(String sql, String json) {
    var field = new StructField("c", DataType.fromDDL(json), true, Metadata.empty());
    var column =
        new ColumnInfo().typeText(sql).typeJson(UCColumnConversions.toStructFieldJson(field));
    assertThatThrownBy(() -> UCColumnConversions.parseViewColumn(column))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("disagree");
  }

  @Test
  public void viewColumnsWithoutSqlTypeKeepTheJsonType() {
    var field = new StructField("c", DataTypes.IntegerType, true, Metadata.empty());
    for (String sql : new String[] {null, ""}) {
      var column =
          new ColumnInfo().typeText(sql).typeJson(UCColumnConversions.toStructFieldJson(field));
      assertThat(UCColumnConversions.parseViewColumn(column).dataType())
          .isEqualTo(DataTypes.IntegerType);
    }
  }

  @Test
  public void viewTimestampTypesDoNotFollowTheReaderDefault() {
    SQLConf reader = new SQLConf();
    reader.setConfString("spark.sql.timestampType", "TIMESTAMP_NTZ");
    SQLConf.withExistingConf(
        reader,
        () -> {
          var types =
              Map.of(
                  "timestamp",
                  DataTypes.TimestampType,
                  "timestamp_ntz",
                  DataTypes.TimestampNTZType,
                  "array<timestamp>",
                  DataTypes.createArrayType(DataTypes.TimestampType, false),
                  "struct<t:timestamp>",
                  new StructType().add("t", DataTypes.TimestampType, false));
          for (var entry : types.entrySet()) {
            DataType expected = entry.getValue();
            var field = new StructField("c", expected, false, Metadata.empty());
            var column =
                new ColumnInfo()
                    .typeText(entry.getKey())
                    .typeJson(UCColumnConversions.toStructFieldJson(field));
            assertThat(UCColumnConversions.parseViewColumn(column).dataType()).isEqualTo(expected);
            assertThat(SQLConf.get().getConfString("spark.sql.timestampType"))
                .isEqualTo("TIMESTAMP_NTZ");
          }
          var conflict =
              new ColumnInfo()
                  .typeText("timestamp_ntz")
                  .typeJson(
                      "{\"name\":\"c\",\"type\":\"timestamp\",\"nullable\":true,\"metadata\":{}}");
          assertThatThrownBy(() -> UCColumnConversions.parseViewColumn(conflict))
              .isInstanceOf(IllegalArgumentException.class)
              .hasMessageContaining("disagree");
          assertThat(SQLConf.get().getConfString("spark.sql.timestampType"))
              .isEqualTo("TIMESTAMP_NTZ");
          return null;
        });
  }

  @Test
  public void viewColumnsReloadDottedAndQuotedNestedNames() {
    for (String name : java.util.List.of("a.b", "has space", "a`b")) {
      var type = new StructType().add(name, DataTypes.IntegerType, false);
      var field = new StructField("c", type, false, Metadata.empty());
      var column =
          new ColumnInfo()
              .typeText(type.catalogString())
              .typeJson(UCColumnConversions.toStructFieldJson(field));
      assertThat(UCColumnConversions.parseViewColumn(column).dataType()).isEqualTo(type);
    }
  }

  @Test
  public void viewColumnsKeepJsonCollationAtEveryDepth() throws Exception {
    DataType string = DataType.fromDDL("string collate UTF8_LCASE");
    for (DataType type :
        java.util.List.of(
            string,
            new StructType().add("label", string, false),
            new StructType().add("a.b", string, false),
            DataTypes.createArrayType(string, false),
            DataTypes.createMapType(DataTypes.StringType, string, false))) {
      var field = new StructField("c", type, false, Metadata.empty());
      var column =
          new ColumnInfo()
              .typeText(type.catalogString().replace(" collate UTF8_LCASE", ""))
              .typeJson(
                  new com.fasterxml.jackson.databind.ObjectMapper()
                      .readTree(new StructType(new StructField[] {field}).json())
                      .get("fields")
                      .get(0)
                      .toString());
      assertThat(UCColumnConversions.parseViewColumn(column).dataType()).isEqualTo(type);
    }
    var field = new StructField("c", string, true, Metadata.empty());
    var conflict =
        new ColumnInfo()
            .typeText("string collate UNICODE")
            .typeJson(
                new com.fasterxml.jackson.databind.ObjectMapper()
                    .readTree(new StructType(new StructField[] {field}).json())
                    .get("fields")
                    .get(0)
                    .toString());
    assertThatThrownBy(() -> UCColumnConversions.parseViewColumn(conflict))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("collation");
  }

  private Column parse(String json) {
    return UCColumnConversions.parseColumnJson(json);
  }

  @Test
  public void testRoundTripPreservesNameTypeNullableAndComment() {
    Column original = Column.create("region", DataTypes.StringType, true, "geo dimension", null);

    String json = UCColumnConversions.buildColumnJson(original);
    Column parsed = parse(json);

    assertThat(parsed.name()).isEqualTo("region");
    assertThat(parsed.dataType()).isEqualTo(DataTypes.StringType);
    assertThat(parsed.nullable()).isTrue();
    assertThat(parsed.comment()).isEqualTo("geo dimension");
  }

  @Test
  public void testNullJsonThrowsNullPointer() {
    assertThatThrownBy(() -> parse(null))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("Column type_json is missing");
  }

  @Test
  public void testNonStringNameThrowsIllegalArgument() {
    String json = "{\"name\":123,\"type\":\"string\",\"nullable\":true,\"metadata\":{}}";
    assertThatThrownBy(() -> parse(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Expected string `name`");
  }

  @Test
  public void testNonBooleanNullableThrowsIllegalArgument() {
    String json = "{\"name\":\"region\",\"type\":\"string\",\"nullable\":\"yes\",\"metadata\":{}}";
    assertThatThrownBy(() -> parse(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Expected boolean `nullable`");
  }

  private static String typeJsonWithMetadata(String metadataJson) {
    return "{\"name\":\"b\",\"type\":\"integer\",\"nullable\":true,\"metadata\":"
        + metadataJson
        + "}";
  }

  @Test
  public void testMetadataOfReadsTypeJsonMetadata() {
    String json = typeJsonWithMetadata("{\"CURRENT_DEFAULT\":\"42\",\"EXISTS_DEFAULT\":\"42\"}");
    Metadata expected =
        new MetadataBuilder()
            .putString("CURRENT_DEFAULT", "42")
            .putString("EXISTS_DEFAULT", "42")
            .build();
    assertThat(UCColumnConversions.metadataOf("b", json)).isEqualTo(expected);
  }

  @Test
  public void testMetadataOfDropsDeltaColumnMappingKeys() {
    String json =
        typeJsonWithMetadata(
            "{\"delta.columnMapping.id\":3,"
                + "\"delta.columnMapping.physicalName\":\"col-5f1c\","
                + "\"delta.columnMapping.nested.ids\":{\"b.element\":4},"
                + "\"delta.columnMappingMode\":\"kept\","
                + "\"__CHAR_VARCHAR_TYPE_STRING\":\"varchar(3)\","
                + "\"CURRENT_DEFAULT\":\"'x'\"}");
    Metadata expected =
        new MetadataBuilder()
            .putString("delta.columnMappingMode", "kept")
            .putString("__CHAR_VARCHAR_TYPE_STRING", "varchar(3)")
            .putString("CURRENT_DEFAULT", "'x'")
            .build();
    assertThat(UCColumnConversions.metadataOf("b", json)).isEqualTo(expected);
  }

  @Test
  public void testMetadataOfReadsNonStringValues() {
    String json =
        typeJsonWithMetadata(
            "{\"n\":7,\"d\":1.5,\"flag\":true,\"tags\":[\"x\",\"y\"],\"nested\":{\"k\":\"v\"}}");
    Metadata expected =
        new MetadataBuilder()
            .putLong("n", 7)
            .putDouble("d", 1.5)
            .putBoolean("flag", true)
            .putStringArray("tags", new String[] {"x", "y"})
            .putMetadata("nested", new MetadataBuilder().putString("k", "v").build())
            .build();
    assertThat(UCColumnConversions.metadataOf("b", json)).isEqualTo(expected);
  }

  static Stream<Arguments> typeJsonWithoutMetadata() {
    return Stream.of(
        Arguments.of("null type_json", null),
        Arguments.of("empty type_json", ""),
        Arguments.of("missing metadata", "{\"name\":\"b\",\"type\":\"integer\"}"),
        Arguments.of("empty metadata", typeJsonWithMetadata("{}")),
        Arguments.of("null metadata", typeJsonWithMetadata("null")),
        Arguments.of("string metadata", typeJsonWithMetadata("\"x\"")),
        Arguments.of("array metadata", typeJsonWithMetadata("[1]")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("typeJsonWithoutMetadata")
  public void testMetadataOfAbsentMetadataIsEmpty(String description, String typeJson) {
    assertThat(UCColumnConversions.metadataOf("b", typeJson)).isEqualTo(Metadata.empty());
  }

  @Test
  public void testMetadataOfMalformedTypeJsonIsEmpty() {
    assertThat(UCColumnConversions.metadataOf("b", "{not json")).isEqualTo(Metadata.empty());
  }

  @Test
  public void testMetadataOfUnrepresentableMetadataIsEmpty() {
    assertThat(UCColumnConversions.metadataOf("b", typeJsonWithMetadata("{\"mixed\":[1,\"a\"]}")))
        .isEqualTo(Metadata.empty());
    assertThat(UCColumnConversions.metadataOf("b", typeJsonWithMetadata("{\"nested\":[[1]]}")))
        .isEqualTo(Metadata.empty());
  }
}
