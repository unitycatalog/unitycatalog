package io.unitycatalog.server.service.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnTypeName;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class IcebergSchemaConverterTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  void validatesNativeStorageBoundsBeforeConversion() {
    var fields =
        java.util.stream.IntStream.rangeClosed(0, Short.MAX_VALUE + 1)
            .mapToObj(i -> Types.NestedField.optional(i + 1, "c" + i, Types.LongType.get()))
            .toList();
    var allowed =
        IcebergSchemaConverter.toViewColumnInfos(
            new Schema(fields.subList(0, Short.MAX_VALUE + 1)));
    assertThat(allowed.get(Short.MAX_VALUE).getPosition()).isEqualTo((int) Short.MAX_VALUE);
    assertThatThrownBy(() -> IcebergSchemaConverter.toViewColumnInfos(new Schema(fields)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("32768");
    for (String name : List.of("a".repeat(256), Character.toString(0x1F600).repeat(128), "a\0b")) {
      var invalid = new Schema(Types.NestedField.optional(1, name, Types.LongType.get()));
      assertThatThrownBy(() -> IcebergSchemaConverter.toViewColumnInfos(invalid))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("Column names");
    }
    String unicodeName = Character.toString(0x1F600).repeat(127) + "a";
    var allowedName = new Schema(Types.NestedField.optional(1, unicodeName, Types.LongType.get()));
    assertThat(IcebergSchemaConverter.toViewColumnInfos(allowedName).get(0).getName())
        .isEqualTo(unicodeName);
    for (String comment : List.of("a".repeat(65536), "a\0b")) {
      var invalid = new Schema(Types.NestedField.optional(1, "id", Types.LongType.get(), comment));
      assertThatThrownBy(() -> IcebergSchemaConverter.toViewColumnInfos(invalid))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("Column comments");
    }
    var nestedNul =
        new Schema(
            Types.NestedField.optional(
                1,
                "s",
                Types.StructType.of(Types.NestedField.optional(2, "a\0b", Types.LongType.get()))));
    assertThatThrownBy(() -> IcebergSchemaConverter.toViewColumnInfos(nestedNul))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("Column type metadata");
    String oversizedText = "x".repeat(16777216);
    for (String name : List.of(oversizedText, oversizedText.substring(64))) {
      var oversized =
          new Schema(
              Types.NestedField.optional(
                  1,
                  "s",
                  Types.StructType.of(Types.NestedField.optional(2, name, Types.LongType.get()))));
      assertThatThrownBy(() -> IcebergSchemaConverter.toViewColumnInfos(oversized))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("Column type metadata");
    }
  }

  @Test
  void rejectsViewTypesThatWouldChangeDuringNativeStorage() {
    for (var type : List.of(Types.UUIDType.get(), Types.FixedType.ofLength(16))) {
      var schema = new Schema(Types.NestedField.optional(1, "id", type));
      assertThatThrownBy(() -> IcebergSchemaConverter.toViewColumnInfos(schema))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("native UC column types");
    }
  }

  @Test
  void rejectsGeoTypesInViewSchemas() {
    for (var type : List.of(Types.GeometryType.crs84(), Types.GeographyType.crs84())) {
      for (var outputType :
          List.of(
              type,
              Types.StructType.of(Types.NestedField.optional(2, "g", type)),
              Types.ListType.ofOptional(2, type),
              Types.MapType.ofOptional(2, 3, Types.StringType.get(), type))) {
        var schema = new Schema(Types.NestedField.optional(1, "v", outputType));
        assertThatThrownBy(() -> IcebergSchemaConverter.toViewColumnInfos(schema))
            .isInstanceOf(BadRequestException.class)
            .hasMessageContaining("Unsupported native view type");
      }
    }
  }

  @Test
  void quotesIdentifierBoundariesInSparkDdl() {
    var cases =
        Map.of(
            "_x1", "_x1", "Name", "Name", "1a", "`1a`", "a-b", "`a-b`", "a b", "`a b`", "", "``");
    cases.forEach(
        (name, quoted) -> {
          var schema =
              new Schema(
                  Types.NestedField.optional(
                      1,
                      "s",
                      Types.StructType.of(
                          Types.NestedField.optional(2, name, Types.LongType.get()))));
          assertThat(IcebergSchemaConverter.toViewColumnInfos(schema).get(0).getTypeText())
              .isEqualTo("struct<" + quoted + ":bigint>");
        });
  }

  private static Stream<Arguments> nativePrimitives() {
    return Stream.of(
        Arguments.of("boolean", Types.BooleanType.get()),
        Arguments.of("integer", Types.IntegerType.get()),
        Arguments.of("int", Types.IntegerType.get()),
        Arguments.of("long", Types.LongType.get()),
        Arguments.of("float", Types.FloatType.get()),
        Arguments.of("double", Types.DoubleType.get()),
        Arguments.of("date", Types.DateType.get()),
        Arguments.of("timestamp", Types.TimestampType.withZone()),
        Arguments.of("timestamp_ntz", Types.TimestampType.withoutZone()),
        Arguments.of("string", Types.StringType.get()),
        Arguments.of("binary", Types.BinaryType.get()),
        Arguments.of("variant", Types.VariantType.get()),
        Arguments.of("decimal(18,4)", Types.DecimalType.of(18, 4)));
  }

  private static ColumnInfo nativeColumn(String typeJson) {
    return new ColumnInfo()
        .name("v")
        .position(0)
        .nullable(false)
        .typeJson(typeJson)
        .comment("a column");
  }

  @ParameterizedTest
  @MethodSource("nativePrimitives")
  void convertsNativePrimitivesWithoutWidening(String nativeType, Type expected) {
    var column =
        nativeColumn(
            "{\"name\":\"v\",\"type\":\"" + nativeType + "\",\"nullable\":false,\"metadata\":{}}");
    var schema = IcebergSchemaConverter.toIcebergSchema(List.of(column));
    assertThat(schema.columns())
        .containsExactly(Types.NestedField.required(1, "v", expected, "a column"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void convertsNestedNativeTypesWithStableUniqueIdsAndNullability(boolean nullable) {
    String json =
        """
        {"name":"v","nullable":false,"metadata":{},"type":{"type":"struct","fields":[
          {"name":"items","nullable":true,"metadata":{"comment":"items comment"},
           "type":{"type":"array","elementType":"long","containsNull":%s}},
          {"name":"lookup","nullable":false,"metadata":{},
           "type":{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":%s}}
        ]}}
        """
            .formatted(nullable, nullable);
    var column = nativeColumn(json);
    var schema = IcebergSchemaConverter.toIcebergSchema(List.of(column));
    assertThat(schema.findField("v.items").doc()).isEqualTo("items comment");
    assertThat(schema.findField("v.items").type().asListType().isElementOptional())
        .isEqualTo(nullable);
    assertThat(schema.findField("v.items.element").type()).isEqualTo(Types.LongType.get());
    assertThat(schema.findField("v.lookup").type().asMapType().isValueOptional())
        .isEqualTo(nullable);
    assertThat(schema.findField("v.lookup.key").type()).isEqualTo(Types.StringType.get());
    assertThat(schema.findField("v.lookup.value").type()).isEqualTo(Types.IntegerType.get());
    assertThat(TypeUtil.indexById(schema.asStruct()).keySet())
        .containsExactlyInAnyOrder(1, 2, 3, 4, 5, 6);
    assertThat(IcebergSchemaConverter.toIcebergSchema(List.of(column)).asStruct())
        .isEqualTo(schema.asStruct());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "byte",
        "short",
        "void",
        "char(8)",
        "unknown",
        "string collate UTF8_LCASE",
        "geometry",
        "geometry(OGC:CRS84)",
        "geography",
        "geography(EPSG:4326, spherical)"
      })
  void rejectsUnsupportedNativeTypes(String type) {
    var column =
        nativeColumn(
            "{\"name\":\"v\",\"nullable\":true,\"metadata\":{},\"type\":\"" + type + "\"}");
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(column)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("Unsupported native view type");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"", "not-json", "{}", "{\"name\":\"v\",\"nullable\":true,\"metadata\":{}}"})
  void rejectsMalformedNativeSchemas(String typeJson) {
    assertThatThrownBy(
            () -> IcebergSchemaConverter.toIcebergSchema(List.of(nativeColumn(typeJson))))
        .isInstanceOf(BadRequestException.class);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        """
        {"type":"struct","fields":[{"name":"x","type":"string"},{"name":"x","type":"long"}]}
        """,
        """
        {"type":"struct","fields":[{"name":"a.b","type":"string"},
          {"name":"a","type":{"type":"struct","fields":[{"name":"b","type":"long"}]}}]}
        """,
        "{\"type\":\"struct\",\"fields\":[{\"type\":\"long\"}]}",
        "{\"type\":\"struct\",\"fields\":null}",
        "{\"type\":\"struct\",\"fields\":[null]}",
        "{\"type\":\"decimal\"}",
        "{\"type\":\"decimal\",\"precision\":8}",
        "{\"type\":\"decimal\",\"precision\":0,\"scale\":0}",
        "{\"type\":\"decimal\",\"precision\":8,\"scale\":9}"
      })
  void rejectsMalformedOrAmbiguousNativeTypes(String type) {
    var column =
        nativeColumn(
            """
            {"name":"v","type":%s,"nullable":false,"metadata":{}}
            """
                .formatted(type));
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(column)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("Native view");
  }

  @Test
  void rejectsCollationsInSparkFieldMetadataAtEveryDepth() {
    String field =
        """
        {"name":"v","type":"string","nullable":false,
         "metadata":{"__COLLATIONS":{"v":"spark.UTF8_LCASE"}}}
        """;
    var nested =
        """
        {"name":"v","type":{"type":"array","elementType":{"type":"map","keyType":"string",
         "valueType":{"type":"struct","fields":[%s]}}},"nullable":false,"metadata":{}}
        """
            .formatted(field);
    for (var fieldJson : List.of(field, nested)) {
      assertThatThrownBy(
              () -> IcebergSchemaConverter.toIcebergSchema(List.of(nativeColumn(fieldJson))))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("string collation");
      assertThat(
              IcebergSchemaConverter.toIcebergSchema(
                      List.of(
                          nativeColumn(fieldJson.replace("spark.UTF8_LCASE", "spark.UTF8_BINARY"))))
                  .columns())
          .hasSize(1);
    }
  }

  @Test
  void checksCollationWhenTheConnectorStoresItOnlyInTypeText() {
    String type =
        """
        {"type":"array","elementType":"string","containsNull":true}
        """;
    var column =
        nativeColumn(
            """
            {"name":"v","type":%s,"nullable":false,"metadata":{}}
            """
                .formatted(type));
    column.setTypeText("array<string collate UTF8_LCASE>");
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(column)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("string collation");
    column.setTypeText("array<string collate UTF8_BINARY>");
    assertThat(IcebergSchemaConverter.toIcebergSchema(List.of(column)).columns()).hasSize(1);

    var struct =
        nativeColumn(
            """
            {"name":"v","type":{"type":"struct","fields":[{"name":"x:string collate UTF8_LCASE>",
            "type":"string","nullable":true,"metadata":{}}]},"nullable":false,"metadata":{}}
            """);
    struct.setTypeText("struct<`x:string collate UTF8_LCASE>`:string>");
    assertThat(IcebergSchemaConverter.toIcebergSchema(List.of(struct)).columns()).hasSize(1);
  }

  @Test
  void nativeColumnsFollowPositionsAndRejectAmbiguousOrderingOrNames() {
    var first =
        nativeColumn("{\"name\":\"v\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}}");
    var second =
        nativeColumn("{\"name\":\"w\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}")
            .name("w")
            .position(1);
    assertThat(IcebergSchemaConverter.toIcebergSchema(List.of(second, first)).columns())
        .extracting(Types.NestedField::name)
        .containsExactly("v", "w");
    for (int invalid : List.of(-1, 1)) {
      first.setPosition(invalid);
      assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(first)))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("order or name");
    }
    first.setPosition(0);
    second.setPosition(0);
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(first, second)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("order or name");
    second.setPosition(1);
    second.setName("v");
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(first, second)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("order or name");
  }

  @Test
  public void convertsPrimitivesWithPositionAndNullability() {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get(), "the name"));

    List<ColumnInfo> columns = IcebergSchemaConverter.toColumnInfos(schema);

    assertThat(columns).hasSize(2);

    ColumnInfo id = columns.get(0);
    assertThat(id.getName()).isEqualTo("id");
    assertThat(id.getPosition()).isEqualTo(0);
    assertThat(id.getNullable()).isFalse();
    assertThat(id.getTypeName()).isEqualTo(ColumnTypeName.LONG);
    // Spark DDL text renders LONG as "bigint" while the type JSON uses "long".
    assertThat(id.getTypeText()).isEqualTo("bigint");

    ColumnInfo name = columns.get(1);
    assertThat(name.getName()).isEqualTo("name");
    assertThat(name.getPosition()).isEqualTo(1);
    assertThat(name.getNullable()).isTrue();
    assertThat(name.getComment()).isEqualTo("the name");
    assertThat(name.getTypeName()).isEqualTo(ColumnTypeName.STRING);
  }

  @Test
  public void rendersStructFieldTypeJsonInSparkShape() throws Exception {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    ColumnInfo id = IcebergSchemaConverter.toColumnInfos(schema).get(0);
    JsonNode json = MAPPER.readTree(id.getTypeJson());

    assertThat(json.get("name").asText()).isEqualTo("id");
    assertThat(json.get("type").asText()).isEqualTo("long");
    assertThat(json.get("nullable").asBoolean()).isFalse();
    assertThat(json.get("metadata")).isNotNull();

    ColumnInfo named =
        IcebergSchemaConverter.toColumnInfos(
                new Schema(
                    Types.NestedField.optional(2, "name", Types.StringType.get(), "the name")))
            .get(0);
    assertThat(MAPPER.readTree(named.getTypeJson()).path("metadata").path("comment").asText())
        .isEqualTo("the name");
  }

  @Test
  public void carriesDecimalPrecisionAndScale() {
    Schema schema =
        new Schema(Types.NestedField.required(1, "amount", Types.DecimalType.of(18, 4)));

    ColumnInfo amount = IcebergSchemaConverter.toColumnInfos(schema).get(0);
    assertThat(amount.getTypeName()).isEqualTo(ColumnTypeName.DECIMAL);
    assertThat(amount.getTypePrecision()).isEqualTo(18);
    assertThat(amount.getTypeScale()).isEqualTo(4);
    assertThat(amount.getTypeText()).isEqualTo("decimal(18,4)");
  }

  @Test
  public void distinguishesTimestampWithAndWithoutZone() {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "ts", Types.TimestampType.withZone()),
            Types.NestedField.required(2, "ts_ntz", Types.TimestampType.withoutZone()));

    List<ColumnInfo> columns = IcebergSchemaConverter.toColumnInfos(schema);
    assertThat(columns.get(0).getTypeName()).isEqualTo(ColumnTypeName.TIMESTAMP);
    assertThat(columns.get(1).getTypeName()).isEqualTo(ColumnTypeName.TIMESTAMP_NTZ);
  }

  @Test
  public void mapsUuidToStringLossily() {
    Schema schema = new Schema(Types.NestedField.required(1, "key", Types.UUIDType.get()));

    ColumnInfo key = IcebergSchemaConverter.toColumnInfos(schema).get(0);
    assertThat(key.getTypeName()).isEqualTo(ColumnTypeName.STRING);
    assertThat(key.getTypeText()).isEqualTo("string");
  }

  @Test
  public void quotesNestedFieldNamesInSparkDdl() {
    var struct =
        Types.StructType.of(
            Types.NestedField.optional(5, "a.b", Types.IntegerType.get()),
            Types.NestedField.optional(6, "c`d", Types.StringType.get()));
    var map = Types.MapType.ofRequired(3, 4, Types.StringType.get(), struct);
    var schema =
        new Schema(Types.NestedField.required(1, "items", Types.ListType.ofRequired(2, map)));

    assertThat(IcebergSchemaConverter.toColumnInfos(schema).get(0).getTypeText())
        .isEqualTo("array<map<string,struct<`a.b`:int,`c``d`:string>>>");
  }

  @Test
  public void convertsGeoTypesKeepingCrsAndAlgorithm() throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.optional(1, "geom", Types.GeometryType.crs84()),
            Types.NestedField.optional(2, "geom_4326", Types.GeometryType.of("EPSG:4326")),
            Types.NestedField.optional(3, "geog", Types.GeographyType.crs84()),
            Types.NestedField.optional(
                4, "geog_karney", Types.GeographyType.of("EPSG:4326", EdgeAlgorithm.KARNEY)));

    List<ColumnInfo> columns = IcebergSchemaConverter.toColumnInfos(schema);

    assertThat(columns)
        .extracting(ColumnInfo::getTypeName, ColumnInfo::getTypeText)
        .containsExactly(
            tuple(ColumnTypeName.GEOMETRY, "geometry(OGC:CRS84)"),
            tuple(ColumnTypeName.GEOMETRY, "geometry(EPSG:4326)"),
            tuple(ColumnTypeName.GEOGRAPHY, "geography(OGC:CRS84, spherical)"),
            tuple(ColumnTypeName.GEOGRAPHY, "geography(EPSG:4326, karney)"));
    for (ColumnInfo column : columns) {
      JsonNode field = MAPPER.readTree(column.getTypeJson());
      assertThat(field.get("type").asText()).isEqualTo(column.getTypeText());
    }
  }

  @Test
  public void rejectsGeoCrsDeltaCannotParse() {
    List<String> projjsonRefs =
        List.of("projjson:crs_def", "PROJJSON:crs_def", "projjson:my.crs", "projjson:crs-def");
    for (String crs : projjsonRefs) {
      Schema geomSchema =
          new Schema(Types.NestedField.optional(1, "g", Types.GeometryType.of(crs)));
      assertThatThrownBy(() -> IcebergSchemaConverter.toColumnInfos(geomSchema))
          .as("geometry CRS: %s", crs)
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("PROJJSON table-property CRS references are not supported");

      Schema geogSchema =
          new Schema(
              Types.NestedField.optional(
                  1, "g", Types.GeographyType.of(crs, EdgeAlgorithm.SPHERICAL)));
      assertThatThrownBy(() -> IcebergSchemaConverter.toColumnInfos(geogSchema))
          .as("geography CRS: %s", crs)
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("PROJJSON table-property CRS references are not supported");
    }

    String inlineProjjson = "{\"type\":\"ProjectedCRS\"}";
    assertThatThrownBy(
            () ->
                IcebergSchemaConverter.toColumnInfos(
                    new Schema(
                        Types.NestedField.optional(1, "g", Types.GeometryType.of(inlineProjjson)))))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("the CRS must be <authority>:<code>");
    assertThatThrownBy(
            () ->
                IcebergSchemaConverter.toColumnInfos(
                    new Schema(
                        Types.NestedField.optional(
                            1,
                            "g",
                            Types.GeographyType.of(inlineProjjson, EdgeAlgorithm.SPHERICAL)))))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("the CRS must be <authority>:<code>");
  }

  @Test
  public void convertsGeoTypesNestedInStructListAndMap() throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.required(
                1,
                "s",
                Types.StructType.of(
                    Types.NestedField.optional(2, "geom", Types.GeometryType.crs84()),
                    Types.NestedField.optional(
                        3, "geog", Types.GeographyType.of("EPSG:4326", EdgeAlgorithm.KARNEY)))),
            Types.NestedField.required(
                4, "arr", Types.ListType.ofOptional(5, Types.GeometryType.of("EPSG:4326"))),
            Types.NestedField.required(
                6,
                "mp",
                Types.MapType.ofRequired(
                    7, 8, Types.StringType.get(), Types.GeographyType.crs84())));

    List<ColumnInfo> columns = IcebergSchemaConverter.toColumnInfos(schema);

    assertThat(columns)
        .extracting(ColumnInfo::getName, ColumnInfo::getTypeName, ColumnInfo::getTypeText)
        .containsExactly(
            tuple(
                "s",
                ColumnTypeName.STRUCT,
                "struct<geom:geometry(OGC:CRS84),geog:geography(EPSG:4326, karney)>"),
            tuple("arr", ColumnTypeName.ARRAY, "array<geometry(EPSG:4326)>"),
            tuple("mp", ColumnTypeName.MAP, "map<string,geography(OGC:CRS84, spherical)>"));
    assertThat(
            MAPPER.readTree(columns.get(1).getTypeJson()).path("type").path("elementType").asText())
        .isEqualTo("geometry(EPSG:4326)");
    assertThat(
            MAPPER.readTree(columns.get(2).getTypeJson()).path("type").path("valueType").asText())
        .isEqualTo("geography(OGC:CRS84, spherical)");
  }

  @Test
  public void convertsNestedStructListAndMap() throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.required(
                1,
                "props",
                Types.StructType.of(
                    Types.NestedField.optional(2, "a", Types.IntegerType.get()),
                    Types.NestedField.required(3, "b", Types.StringType.get()))),
            Types.NestedField.required(
                4, "tags", Types.ListType.ofOptional(5, Types.StringType.get())),
            Types.NestedField.required(
                6,
                "scores",
                Types.MapType.ofRequired(7, 8, Types.StringType.get(), Types.DoubleType.get())));

    List<ColumnInfo> columns = IcebergSchemaConverter.toColumnInfos(schema);

    ColumnInfo props = columns.get(0);
    assertThat(props.getTypeName()).isEqualTo(ColumnTypeName.STRUCT);
    assertThat(props.getTypeText()).isEqualTo("struct<a:int,b:string>");

    ColumnInfo tags = columns.get(1);
    assertThat(tags.getTypeName()).isEqualTo(ColumnTypeName.ARRAY);
    assertThat(tags.getTypeText()).isEqualTo("array<string>");
    JsonNode tagsJson = MAPPER.readTree(tags.getTypeJson()).get("type");
    assertThat(tagsJson.get("type").asText()).isEqualTo("array");
    assertThat(tagsJson.get("elementType").asText()).isEqualTo("string");
    assertThat(tagsJson.get("containsNull").asBoolean()).isTrue();

    ColumnInfo scores = columns.get(2);
    assertThat(scores.getTypeName()).isEqualTo(ColumnTypeName.MAP);
    assertThat(scores.getTypeText()).isEqualTo("map<string,double>");
    JsonNode scoresJson = MAPPER.readTree(scores.getTypeJson()).get("type");
    assertThat(scoresJson.get("type").asText()).isEqualTo("map");
    assertThat(scoresJson.get("keyType").asText()).isEqualTo("string");
    assertThat(scoresJson.get("valueType").asText()).isEqualTo("double");
    assertThat(scoresJson.get("valueContainsNull").asBoolean()).isFalse();
  }

  @Test
  void rejectsCharVarcharMetadataAtEveryDepth() {
    String field =
        "{\"name\":\"v\",\"type\":\"string\",\"nullable\":false,"
            + "\"metadata\":{\"__CHAR_VARCHAR_TYPE_STRING\":\"char(10)\"}}";
    String nested =
        "{\"name\":\"v\",\"nullable\":false,\"metadata\":{},\"type\":{"
            + "\"type\":\"array\",\"containsNull\":true,"
            + "\"elementType\":{\"type\":\"struct\",\"fields\":["
            + field
            + "]}}}";
    for (String json : List.of(field, nested)) {
      assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(nativeColumn(json))))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("CHAR/VARCHAR");
    }
  }

  @Test
  void tableConversionKeepsExistingMultibyteComments() {
    String comment = "界".repeat(30000);
    var schema = new Schema(Types.NestedField.optional(1, "id", Types.LongType.get(), comment));
    assertThat(IcebergSchemaConverter.toColumnInfos(schema).get(0).getComment()).isEqualTo(comment);
    assertThatThrownBy(() -> IcebergSchemaConverter.toViewColumnInfos(schema))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("comments");
  }

  @Test
  void redundantNativeTypesMustAgreeWhileEquivalentDdlAliasesAreAccepted() {
    var column =
        nativeColumn("{\"name\":\"v\",\"type\":\"integer\",\"nullable\":false,\"metadata\":{}}");
    column.typeText("BIGINT");
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(column)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("type representations disagree");
    for (String text : List.of("INT", "integer", " int ")) {
      column.typeText(text);
      assertThat(IcebergSchemaConverter.toIcebergSchema(List.of(column)).findType("v"))
          .isEqualTo(Types.IntegerType.get());
    }
    column.typeText("int").typeName(ColumnTypeName.LONG);
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(column)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("type representations disagree");
    var decimal =
        nativeColumn(
            "{\"name\":\"v\",\"type\":\"decimal(8,2)\",\"nullable\":false,\"metadata\":{}}");
    for (var precisionScale : List.of(List.of(9, 2), List.of(8, 3))) {
      decimal.typePrecision(precisionScale.get(0)).typeScale(precisionScale.get(1));
      assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(decimal)))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("precision or scale");
    }
    column.typeText("int collate UTF8_BINARY").typeName(ColumnTypeName.INT);
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(column)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("type representations disagree");
    var nested =
        nativeColumn(
            """
            {"name":"v","type":{"type":"struct","fields":[{"name":"Long","type":"integer"}]},
             "nullable":false,"metadata":{}}
            """);
    nested.typeText("STRUCT<`Long`: INTEGER>");
    assertThat(IcebergSchemaConverter.toIcebergSchema(List.of(nested)).findType("v.Long"))
        .isEqualTo(Types.IntegerType.get());
    nested.typeText("struct<long: int>");
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(nested)))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("type representations disagree");
  }

  @Test
  void decimalAliasesAndDefaultArgumentsDescribeTheSameType() {
    for (var spelling :
        List.of(
            List.of("NUMERIC(8,2)", "decimal(8,2)"),
            List.of("DEC(8,2)", "decimal(8,2)"),
            List.of("DECIMAL(8)", "decimal(8,0)"),
            List.of("DECIMAL", "decimal(10,0)"))) {
      var column =
          nativeColumn(
                  "{\"name\":\"v\",\"type\":\""
                      + spelling.get(1)
                      + "\",\"nullable\":false,\"metadata\":{}}")
              .typeText(spelling.get(0))
              .typeName(ColumnTypeName.DECIMAL);
      assertThat(IcebergSchemaConverter.toIcebergSchema(List.of(column)).columns()).hasSize(1);
    }
  }

  @Test
  void malformedQuotedFieldNamesProduceARequestError() {
    var column =
        nativeColumn(
                """
                {"name":"v","type":{"type":"struct","fields":[{"name":"x","type":"integer"}]},
                 "nullable":false,"metadata":{}}
                """)
            .typeText("struct<`:int>");
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(column)))
        .isInstanceOf(BadRequestException.class);
  }

  @Test
  void acceptsNativeCatalogStringsWithoutReinterpretingFieldNames() {
    var column =
        nativeColumn(
                """
                {"name":"v","type":{"type":"struct","fields":[
                 {"name":"numeric field","type":"integer"}]},
                 "nullable":false,"metadata":{}}
                """)
            .typeText("struct<numeric field:int>");
    assertThat(IcebergSchemaConverter.toIcebergSchema(List.of(column)).findType("v.numeric field"))
        .isEqualTo(Types.IntegerType.get());
    column.typeText("struct<decimal field:int>");
    assertThatThrownBy(() -> IcebergSchemaConverter.toIcebergSchema(List.of(column)))
        .isInstanceOf(BadRequestException.class);
  }

  @Test
  void acceptsTheColumnCommentStorageBoundary() {
    String comment = "a".repeat(65535);
    assertThat(
            IcebergSchemaConverter.toViewColumnInfos(
                    new Schema(Types.NestedField.optional(1, "id", Types.LongType.get(), comment)))
                .get(0)
                .getComment())
        .isEqualTo(comment);
  }

  @Test
  void typeMetadataAcceptsItsExactStorageBoundaries() {
    for (String unit : List.of("x", "`")) {
      var small =
          new Schema(
              Types.NestedField.optional(
                  1,
                  "v",
                  Types.StructType.of(Types.NestedField.optional(2, unit, Types.LongType.get()))));
      var smallColumn = IcebergSchemaConverter.toColumnInfos(small).get(0);
      boolean jsonBoundary = unit.equals("x");
      int overhead =
          jsonBoundary
              ? smallColumn.getTypeJson().length() - 1
              : smallColumn.getTypeText().length() - 2;
      int nameLength = (16777215 - overhead) / (jsonBoundary ? 1 : 2);
      var schema =
          new Schema(
              Types.NestedField.optional(
                  1,
                  "v",
                  Types.StructType.of(
                      Types.NestedField.optional(
                          2, unit.repeat(nameLength), Types.LongType.get()))));
      var column = IcebergSchemaConverter.toViewColumnInfos(schema).get(0);
      assertThat((jsonBoundary ? column.getTypeJson() : column.getTypeText()).length())
          .isEqualTo(16777215);
    }
  }
}
