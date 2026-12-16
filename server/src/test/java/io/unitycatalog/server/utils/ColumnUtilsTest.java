package io.unitycatalog.server.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.delta.model.DeltaArrayType;
import io.unitycatalog.server.delta.model.DeltaDecimalType;
import io.unitycatalog.server.delta.model.DeltaMapType;
import io.unitycatalog.server.delta.model.DeltaPrimitiveType;
import io.unitycatalog.server.delta.model.DeltaStructField;
import io.unitycatalog.server.delta.model.DeltaStructFieldMetadata;
import io.unitycatalog.server.delta.model.DeltaStructType;
import io.unitycatalog.server.delta.serde.DeltaDataTypeModule;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.DataSourceFormat;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Tests for ColumnUtils.toStructField parsing typeJson into typed DeltaStructField. */
public class ColumnUtilsTest {

  private static ColumnInfo col(String name, String typeJson) {
    return new ColumnInfo().name(name).typeJson(typeJson);
  }

  // ---------- Primitives ----------

  @Test
  public void testPrimitive() {
    DeltaStructField f =
        ColumnUtils.toStructField(
            col("id", "{\"name\":\"id\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}}"));
    assertThat(f.getName()).isEqualTo("id");
    assertThat(f.getNullable()).isFalse();
    assertThat(f.getType()).isInstanceOf(DeltaPrimitiveType.class);
    assertThat(f.getType().getType()).isEqualTo("long");
    assertThat(f.getMetadata()).isEmpty();
  }

  @Test
  public void testDecimal() {
    DeltaStructField f =
        ColumnUtils.toStructField(
            col(
                "price",
                "{\"name\":\"price\",\"type\":\"decimal(10,2)\","
                    + "\"nullable\":true,\"metadata\":{}}"));
    assertThat(f.getType()).isInstanceOf(DeltaDecimalType.class);
    DeltaDecimalType dt = (DeltaDecimalType) f.getType();
    assertThat(dt.getPrecision()).isEqualTo(10);
    assertThat(dt.getScale()).isEqualTo(2);
  }

  // ---------- Complex types with Spark camelCase ----------

  @Test
  public void testArrayCamelCase() {
    DeltaStructField f =
        ColumnUtils.toStructField(
            col(
                "tags",
                "{\"name\":\"tags\",\"type\":{\"type\":\"array\","
                    + "\"elementType\":\"string\",\"containsNull\":true},"
                    + "\"nullable\":true,\"metadata\":{}}"));
    assertThat(f.getType()).isInstanceOf(DeltaArrayType.class);
    DeltaArrayType at = (DeltaArrayType) f.getType();
    assertThat(at.getElementType()).isInstanceOf(DeltaPrimitiveType.class);
    assertThat(at.getElementType().getType()).isEqualTo("string");
    assertThat(at.getContainsNull()).isTrue();
  }

  @Test
  public void testMapCamelCase() {
    DeltaStructField f =
        ColumnUtils.toStructField(
            col(
                "scores",
                "{\"name\":\"scores\",\"type\":{\"type\":\"map\","
                    + "\"keyType\":\"string\",\"valueType\":\"double\","
                    + "\"valueContainsNull\":false},"
                    + "\"nullable\":true,\"metadata\":{}}"));
    assertThat(f.getType()).isInstanceOf(DeltaMapType.class);
    DeltaMapType mt = (DeltaMapType) f.getType();
    assertThat(mt.getKeyType().getType()).isEqualTo("string");
    assertThat(mt.getValueType().getType()).isEqualTo("double");
    assertThat(mt.getValueContainsNull()).isFalse();
  }

  @Test
  public void testStructCamelCase() {
    DeltaStructField f =
        ColumnUtils.toStructField(
            col(
                "addr",
                "{\"name\":\"addr\",\"type\":{\"type\":\"struct\","
                    + "\"fields\":[{\"name\":\"zip\",\"type\":\"integer\","
                    + "\"nullable\":false,\"metadata\":{}}]},"
                    + "\"nullable\":true,\"metadata\":{}}"));
    assertThat(f.getType()).isInstanceOf(DeltaStructType.class);
    DeltaStructType st = (DeltaStructType) f.getType();
    assertThat(st.getFields()).hasSize(1);
    assertThat(st.getFields().get(0).getName()).isEqualTo("zip");
    assertThat(st.getFields().get(0).getType().getType()).isEqualTo("integer");
  }

  // ---------- Nested complex ----------

  @Test
  public void testNestedMapArrayStructCamelCase() {
    // map<string, array<struct<v:double>>>
    DeltaStructField f =
        ColumnUtils.toStructField(
            col(
                "data",
                "{\"name\":\"data\",\"type\":{\"type\":\"map\","
                    + "\"keyType\":\"string\","
                    + "\"valueType\":{\"type\":\"array\","
                    + "\"elementType\":{\"type\":\"struct\","
                    + "\"fields\":[{\"name\":\"v\",\"type\":\"double\","
                    + "\"nullable\":false,\"metadata\":{}}]},"
                    + "\"containsNull\":true},"
                    + "\"valueContainsNull\":true},"
                    + "\"nullable\":true,\"metadata\":{}}"));
    DeltaMapType mt = (DeltaMapType) f.getType();
    DeltaArrayType at = (DeltaArrayType) mt.getValueType();
    DeltaStructType st = (DeltaStructType) at.getElementType();
    assertThat(st.getFields().get(0).getType().getType()).isEqualTo("double");
  }

  // ---------- Metadata ----------

  @Test
  public void testMetadataPreserved() {
    DeltaStructField f =
        ColumnUtils.toStructField(
            col(
                "id",
                "{\"name\":\"id\",\"type\":\"long\",\"nullable\":false,"
                    + "\"metadata\":{\"delta.columnMapping.id\":1,"
                    + "\"comment\":\"primary key\"}}"));
    assertThat(f.getMetadata()).containsEntry("comment", "primary key");
    assertThat(f.getMetadata()).containsEntry("delta.columnMapping.id", 1);
  }

  // ---------- Roundtrip (read camelCase -> write camelCase) ----------

  /**
   * One nested round-trip covers all three composite shapes (map, array, struct) plus a primitive
   * leaf, the camelCase-not-kebab-case ser format, and structure preservation. Splitting per shape
   * tests the same property four times.
   */
  @Test
  public void testRoundtripNestedPreservesCamelCaseAndStructure() {
    String typeJson =
        "{\"name\":\"data\",\"type\":{\"type\":\"map\","
            + "\"keyType\":\"string\","
            + "\"valueType\":{\"type\":\"array\","
            + "\"elementType\":{\"type\":\"struct\","
            + "\"fields\":[{\"name\":\"v\",\"type\":\"double\","
            + "\"nullable\":false,\"metadata\":{}}]},"
            + "\"containsNull\":true},"
            + "\"valueContainsNull\":true},"
            + "\"nullable\":true,\"metadata\":{}}";
    DeltaStructField f = ColumnUtils.toStructField(col("data", typeJson));
    String written = ColumnUtils.toTypeJson(f);
    // Wire format is camelCase, not kebab-case.
    assertThat(written)
        .contains("\"keyType\"")
        .contains("\"valueType\"")
        .contains("\"valueContainsNull\"")
        .contains("\"elementType\"")
        .contains("\"containsNull\"")
        .doesNotContain("\"key-type\"")
        .doesNotContain("\"element-type\"")
        .doesNotContain("\"contains-null\"");
    // Re-read and verify structure end-to-end.
    DeltaStructField f2 = ColumnUtils.toStructField(col("data", written));
    DeltaMapType mt = (DeltaMapType) f2.getType();
    DeltaArrayType at = (DeltaArrayType) mt.getValueType();
    DeltaStructType st = (DeltaStructType) at.getElementType();
    assertThat(st.getFields().get(0).getName()).isEqualTo("v");
    assertThat(st.getFields().get(0).getType().getType()).isEqualTo("double");
  }

  // ---------- Error handling ----------

  @Test
  public void testNullTypeJson() {
    assertThatThrownBy(() -> ColumnUtils.toStructField(col("bad", null)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("null/empty typeJson");
  }

  @Test
  public void testJsonNullTypeJson() {
    for (String typeJson : List.of("null", "  null  ")) {
      assertThatThrownBy(() -> ColumnUtils.toStructField(col("bad", typeJson)))
          .as("toStructField(%s)", typeJson)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("bad")
          .hasMessageContaining("null typeJson");
      for (DataSourceFormat format : List.of(DataSourceFormat.DELTA, DataSourceFormat.PARQUET)) {
        assertThatThrownBy(() -> ColumnUtils.validateTypeJson(col("bad", typeJson), format))
            .as("validateTypeJson(%s, %s)", typeJson, format)
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> {
                  assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
                  assertThat(e.getMessage()).contains("bad");
                });
      }
    }
  }

  @Test
  public void testMalformedTypeJson() {
    assertThatThrownBy(() -> ColumnUtils.toStructField(col("bad", "not json")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Failed to parse");
  }

  // ---------- toColumnInfo (DeltaStructField -> UC ColumnInfo) ----------

  @Test
  public void testToColumnInfoPrimitive() {
    DeltaStructField field =
        new DeltaStructField()
            .name("id")
            .type(new DeltaPrimitiveType().type("long"))
            .nullable(false)
            .metadata(new DeltaStructFieldMetadata());
    ColumnInfo info = ColumnUtils.toColumnInfo(field, 0);
    assertThat(info.getName()).isEqualTo("id");
    assertThat(info.getNullable()).isFalse();
    assertThat(info.getPosition()).isEqualTo(0);
    assertThat(info.getTypeName()).isEqualTo(ColumnTypeName.LONG);
    // LONG -> "bigint" via the SQL-style alias map.
    assertThat(info.getTypeText()).isEqualTo("bigint");
    assertThat(info.getTypeJson()).contains("\"type\":\"long\"");
  }

  @Test
  public void testToColumnInfoDecimalPreservesPrecisionAndScale() {
    DeltaStructField field =
        new DeltaStructField()
            .name("amount")
            .type(new DeltaDecimalType().precision(10).scale(2))
            .nullable(true)
            .metadata(new DeltaStructFieldMetadata());
    ColumnInfo info = ColumnUtils.toColumnInfo(field, 1);
    assertThat(info.getTypeName()).isEqualTo(ColumnTypeName.DECIMAL);
    // Precision/scale must reach typeText so DESCRIBE TABLE renders the right SQL type.
    assertThat(info.getTypeText()).isEqualTo("decimal(10,2)");
  }

  @Test
  public void testToColumnInfoComplex() {
    DeltaStructField arr =
        new DeltaStructField()
            .name("tags")
            .type(
                new DeltaArrayType()
                    .type("array")
                    .elementType(new DeltaPrimitiveType().type("string")))
            .nullable(true)
            .metadata(new DeltaStructFieldMetadata());
    ColumnInfo arrInfo = ColumnUtils.toColumnInfo(arr, 0);
    assertThat(arrInfo.getTypeName()).isEqualTo(ColumnTypeName.ARRAY);
    // typeText is the Spark catalogString-equivalent, recursively parameterized.
    assertThat(arrInfo.getTypeText()).isEqualTo("array<string>");

    DeltaStructField map =
        new DeltaStructField()
            .name("attrs")
            .type(
                new DeltaMapType()
                    .type("map")
                    .keyType(new DeltaPrimitiveType().type("string"))
                    .valueType(new DeltaPrimitiveType().type("double")))
            .nullable(true)
            .metadata(new DeltaStructFieldMetadata());
    ColumnInfo mapInfo = ColumnUtils.toColumnInfo(map, 0);
    assertThat(mapInfo.getTypeName()).isEqualTo(ColumnTypeName.MAP);
    assertThat(mapInfo.getTypeText()).isEqualTo("map<string,double>");

    DeltaStructField struct =
        new DeltaStructField()
            .name("nested")
            .type(
                new DeltaStructType()
                    .type("struct")
                    .fields(
                        List.of(
                            new DeltaStructField()
                                .name("zip")
                                .type(new DeltaPrimitiveType().type("integer"))
                                .nullable(false)
                                .metadata(new DeltaStructFieldMetadata()),
                            new DeltaStructField()
                                .name("city")
                                .type(new DeltaPrimitiveType().type("string"))
                                .nullable(true)
                                .metadata(new DeltaStructFieldMetadata()))))
            .nullable(true)
            .metadata(new DeltaStructFieldMetadata());
    ColumnInfo structInfo = ColumnUtils.toColumnInfo(struct, 0);
    assertThat(structInfo.getTypeName()).isEqualTo(ColumnTypeName.STRUCT);
    assertThat(structInfo.getTypeText()).isEqualTo("struct<zip:int,city:string>");
  }

  @Test
  public void testToColumnInfoNestedCatalogString() {
    // map<string, array<struct<v:double>>> -- the recursion composes the right way down.
    DeltaStructField field =
        new DeltaStructField()
            .name("data")
            .type(
                new DeltaMapType()
                    .type("map")
                    .keyType(new DeltaPrimitiveType().type("string"))
                    .valueType(
                        new DeltaArrayType()
                            .type("array")
                            .elementType(
                                new DeltaStructType()
                                    .type("struct")
                                    .fields(
                                        List.of(
                                            new DeltaStructField()
                                                .name("v")
                                                .type(new DeltaPrimitiveType().type("double"))
                                                .nullable(false)
                                                .metadata(new DeltaStructFieldMetadata()))))))
            .nullable(true)
            .metadata(new DeltaStructFieldMetadata());
    assertThat(ColumnUtils.toColumnInfo(field, 0).getTypeText())
        .isEqualTo("map<string,array<struct<v:double>>>");
  }

  @Test
  public void testToColumnInfoLiftsCommentFromMetadata() {
    // Delta spec stores column comments at metadata.comment; UCSingleCatalog lifts them into
    // ColumnInfo.comment via field.getComment(), and this mapper does the same so DESCRIBE
    // renders the comment regardless of which client wrote the table. DeltaStructFieldMetadata is
    // schemed as a bare additionalProperties wrapper (no typed `comment` property), so callers
    // use map-put and the reader uses map-get -- one source of truth, no dual-write hazard.
    DeltaStructFieldMetadata metadata = new DeltaStructFieldMetadata();
    metadata.put("comment", "primary key");
    DeltaStructField field =
        new DeltaStructField()
            .name("id")
            .type(new DeltaPrimitiveType().type("long"))
            .nullable(false)
            .metadata(metadata);
    assertThat(ColumnUtils.toColumnInfo(field, 0).getComment()).isEqualTo("primary key");
  }

  @Test
  public void testCommentLiftedFromJsonWire() throws Exception {
    // Production flow: client sends JSON, server deserializes, ColumnUtils.toColumnInfo lifts
    // metadata.comment into ColumnInfo.comment. This pins that the typed-comment route still
    // resolves through extractComment when the DeltaStructField arrives over the wire (i.e. that
    // Jackson's HashMap-subclass handling correctly populates metadata.comment from the JSON
    // key "comment", not just the additional-properties map).
    String wire =
        "{\"name\":\"id\",\"type\":\"long\",\"nullable\":false,"
            + "\"metadata\":{\"comment\":\"primary key\"}}";
    ObjectMapper mapper = new ObjectMapper();
    mapper.registerModule(new DeltaDataTypeModule());
    DeltaStructField field = mapper.readValue(wire, DeltaStructField.class);

    assertThat(ColumnUtils.toColumnInfo(field, 0).getComment()).isEqualTo("primary key");
  }

  @Test
  public void testTypeJsonRoundTripPreservesComment() throws Exception {
    // Pin what the server-side DeltaStructFieldMetadata (a HashMap subclass) does with the typed
    // `comment` field across deser -> ser. A wire request with `{"comment": "foo"}` must
    // round-trip through toTypeJson so the value lands in ColumnInfo.typeJson stored in UC.
    String wire =
        "{\"name\":\"id\",\"type\":\"long\",\"nullable\":false,"
            + "\"metadata\":{\"comment\":\"primary key\",\"delta.columnMapping.id\":1}}";
    ObjectMapper mapper = new ObjectMapper();
    mapper.registerModule(new DeltaDataTypeModule());
    DeltaStructField field = mapper.readValue(wire, DeltaStructField.class);

    String roundTrip = ColumnUtils.toTypeJson(field);
    assertThat(roundTrip).contains("\"comment\":\"primary key\"");
    assertThat(roundTrip).contains("\"delta.columnMapping.id\":1");
  }

  @Test
  public void testToColumnInfoNoCommentWhenMetadataEmpty() {
    // The wire-side comment getter is now typed (String); a non-string comment fails at
    // Jackson deserialization, so the only "no comment" path that survives to the mapper is an
    // explicitly-empty DeltaStructFieldMetadata.
    DeltaStructField noMeta =
        new DeltaStructField()
            .name("x")
            .type(new DeltaPrimitiveType().type("long"))
            .nullable(true)
            .metadata(new DeltaStructFieldMetadata());
    assertThat(ColumnUtils.toColumnInfo(noMeta, 0).getComment()).isNull();
  }

  /**
   * A non-spec primitive must be rejected with a clean 400. The server-side {@code ColumnTypeName}
   * enum has no {@code UNKNOWN_DEFAULT_OPEN_API} sentinel (OpenAPI generator adds it client-only),
   * so the only safe answer is to reject.
   */
  @Test
  public void testToColumnInfoRejectsUnsupportedPrimitives() {
    for (String unsupported : List.of("interval", "hyperdecimal")) {
      DeltaStructField field =
          new DeltaStructField()
              .name("x")
              .type(new DeltaPrimitiveType().type(unsupported))
              .nullable(true)
              .metadata(new DeltaStructFieldMetadata());
      assertThatThrownBy(() -> ColumnUtils.toColumnInfo(field, 0))
          .as("unsupported primitive: %s", unsupported)
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("Unsupported Delta primitive type: " + unsupported);
    }
  }

  private static DeltaStructField geoField(String type) {
    return new DeltaStructField()
        .name("g")
        .type(new DeltaPrimitiveType().type(type))
        .nullable(true)
        .metadata(new DeltaStructFieldMetadata());
  }

  /**
   * Every form Delta Kernel parses; type_text is canonicalized and type_json keeps the raw type.
   */
  @Test
  public void testToColumnInfoAcceptsGeoTypes() {
    List<Object[]> valid =
        List.of(
            new Object[] {"geometry", ColumnTypeName.GEOMETRY, "geometry"},
            new Object[] {"geometry(OGC:CRS84)", ColumnTypeName.GEOMETRY, "geometry(OGC:CRS84)"},
            new Object[] {"geometry( EPSG:-1 )", ColumnTypeName.GEOMETRY, "geometry(EPSG:-1)"},
            new Object[] {"geography", ColumnTypeName.GEOGRAPHY, "geography"},
            new Object[] {"geography(OGC:CRS84)", ColumnTypeName.GEOGRAPHY, "geography(OGC:CRS84)"},
            new Object[] {
              "geography(OGC:CRS84, spherical)",
              ColumnTypeName.GEOGRAPHY,
              "geography(OGC:CRS84, spherical)"
            },
            new Object[] {
              "geography(EPSG:4326,karney)",
              ColumnTypeName.GEOGRAPHY,
              "geography(EPSG:4326, karney)"
            },
            new Object[] {"geography(vincenty)", ColumnTypeName.GEOGRAPHY, "geography(vincenty)"},
            new Object[] {
              "geography(OGC:CRS84, SPHERICAL)",
              ColumnTypeName.GEOGRAPHY,
              "geography(OGC:CRS84, spherical)"
            });
    for (Object[] row : valid) {
      String type = (String) row[0];
      ColumnTypeName typeName = (ColumnTypeName) row[1];
      String canonicalText = (String) row[2];
      ColumnInfo column = ColumnUtils.toColumnInfo(geoField(type), 0);
      assertThat(column.getTypeName()).as(type).isEqualTo(typeName);
      assertThat(column.getTypeText()).as(type).isEqualTo(canonicalText);
      assertThat(column.getTypeJson()).as(type).contains("\"type\":\"" + type + "\"");
      assertThat(ColumnUtils.toStructField(column).getType())
          .as(type)
          .isEqualTo(new DeltaPrimitiveType().type(type));
    }
  }

  @Test
  public void testToColumnInfoRejectsMalformedGeoTypes() {
    for (String malformed :
        List.of(
            "Geometry",
            "geometry()",
            "geometry(OGC)",
            "geometry(OGC:CRS84, spherical)",
            "geometry(OGC:CRS84",
            "geography()",
            "geography(OGC:CRS84,)",
            "geography(OGC:CRS84, spherical, x)",
            "geography(spherical, OGC:CRS84)",
            "geometry(OGC:CRS84) ")) {
      assertThatThrownBy(() -> ColumnUtils.toColumnInfo(geoField(malformed), 0))
          .as("malformed geo type: %s", malformed)
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("Unsupported Delta primitive type: " + malformed);
    }
  }

  @Test
  public void testToColumnInfoRejectsUnknownGeographyAlgorithm() {
    for (String type : List.of("geography(OGC:CRS84, planar)", "geography(planar)")) {
      assertThatThrownBy(() -> ColumnUtils.toColumnInfo(geoField(type), 0))
          .as(type)
          .isInstanceOf(BaseException.class)
          .hasMessageContaining(
              "Unsupported geography algorithm: planar. Expected one of"
                  + " [andoyer, karney, spherical, thomas, vincenty]");
    }
  }

  @Test
  public void testGeoTypeParsingMatchesDeltaKernel() {
    List<String> samples =
        List.of(
            "geometry",
            "geometry(OGC:CRS84)",
            "geometry( EPSG:-1 )",
            "geography",
            "geography(OGC:CRS84)",
            "geography(OGC:CRS84, spherical)",
            "geography(EPSG:4326,karney)",
            "geography(vincenty)",
            "geography(OGC:CRS84, SPHERICAL)",
            "Geometry",
            "geometry()",
            "geometry(OGC)",
            "geometry(OGC:CRS84, spherical)",
            "geometry(OGC:CRS84",
            "geography()",
            "geography(OGC:CRS84,)",
            "geography(OGC:CRS84, spherical, x)",
            "geography(spherical, OGC:CRS84)",
            "geography(OGC:CRS84, planar)",
            "geography(planar)",
            "geometry(OGC:CRS84) ");
    for (String sample : samples) {
      String fieldJson =
          "{\"type\":\"struct\",\"fields\":[{\"name\":\"g\",\"type\":\""
              + sample
              + "\",\"nullable\":true,\"metadata\":{}}]}";
      boolean kernelAccepted;
      try {
        io.delta.kernel.internal.types.DataTypeJsonSerDe.deserializeStructType(fieldJson);
        kernelAccepted = true;
      } catch (Exception e) {
        kernelAccepted = false;
      }
      boolean ucAccepted;
      try {
        ColumnUtils.toColumnInfo(geoField(sample), 0);
        ucAccepted = true;
      } catch (BaseException e) {
        ucAccepted = false;
      }
      assertThat(ucAccepted)
          .as("UC vs Delta Kernel parity for geo type: %s", sample)
          .isEqualTo(kernelAccepted);
    }
  }

  /** "void" (Spark's NullType wire form) is stored as NULL, rendered as "void" in text and JSON. */
  @Test
  public void testToColumnInfoAcceptsVoid() {
    DeltaStructField field =
        new DeltaStructField()
            .name("n")
            .type(new DeltaPrimitiveType().type("void"))
            .nullable(true)
            .metadata(new DeltaStructFieldMetadata());
    ColumnInfo column = ColumnUtils.toColumnInfo(field, 0);
    assertThat(column.getTypeName()).isEqualTo(ColumnTypeName.NULL);
    assertThat(column.getTypeText()).isEqualTo("void");
    assertThat(column.getTypeJson()).contains("\"type\":\"void\"");
    assertThat(ColumnUtils.getTypeText(ColumnTypeName.NULL)).isEqualTo("void");
    assertThat(ColumnUtils.getTypeJson(ColumnTypeName.NULL, "n", true, null))
        .isEqualTo("{\"name\":\"n\",\"type\":\"void\",\"nullable\":true,\"metadata\":{}}");
  }

  // ---------- applyPartitionColumns ----------

  @Test
  public void testApplyPartitionColumnsStampsIndicesByName() {
    List<ColumnInfo> columns =
        new ArrayList<>(
            List.of(
                new ColumnInfo().name("id").position(0),
                new ColumnInfo().name("region").position(1),
                new ColumnInfo().name("date").position(2)));
    // "DATE" intentionally differs in case from the schema column "date" to also pin the
    // case-insensitive lookup (Delta: column names match regardless of casing). Order of the
    // partition list is the partition-index order; not the column position.
    ColumnUtils.applyPartitionColumns(columns, List.of("DATE", "region"));
    assertThat(columns.get(0).getPartitionIndex()).isNull();
    assertThat(columns.get(1).getPartitionIndex()).isEqualTo(1); // region -> index 1
    assertThat(columns.get(2).getPartitionIndex()).isEqualTo(0); // DATE -> matches "date" -> 0
  }

  @Test
  public void testApplyPartitionColumnsNullAndEmptyAreNoOp() {
    List<ColumnInfo> columns = new ArrayList<>(List.of(new ColumnInfo().name("id").position(0)));
    ColumnUtils.applyPartitionColumns(columns, null);
    ColumnUtils.applyPartitionColumns(columns, List.of());
    assertThat(columns.get(0).getPartitionIndex()).isNull();
  }

  @Test
  public void testApplyPartitionColumnsUnknownColumnRejected() {
    List<ColumnInfo> columns = new ArrayList<>(List.of(new ColumnInfo().name("id").position(0)));
    assertThatThrownBy(() -> ColumnUtils.applyPartitionColumns(columns, List.of("nope")))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("partition-columns references unknown column: nope");
  }

  @Test
  public void testApplyPartitionColumnsDuplicateRejected() {
    // Uses ["a", "A"] to also pin the case-insensitive duplicate rule (Delta: column names must
    // be unique regardless of casing). Same assertion catches both ["a", "a"] and ["a", "A"]
    // since the helper reports the (case-insensitive) duplicate the same way.
    List<ColumnInfo> columns =
        new ArrayList<>(
            List.of(
                new ColumnInfo().name("a").position(0), new ColumnInfo().name("b").position(1)));
    assertThatThrownBy(() -> ColumnUtils.applyPartitionColumns(columns, List.of("a", "A")))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("partition-columns contains duplicate entry");
  }

  // ---------- validateStructType ----------
  // RawCreateTableTest covers the common malformed-shape cases via raw HTTP; these tests pin the
  // edge cases that don't have an obvious HTTP form (null inputs, decimal precision/scale bounds).

  @Test
  public void testValidateStructTypeRejectsNullStruct() {
    assertThatThrownBy(() -> ColumnUtils.validateStructType(null, "columns"))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("columns is required.");
  }

  @Test
  public void testValidateStructTypeRejectsEmptyFieldsList() {
    // The generator initialises DeltaStructType.fields to an empty ArrayList, so reaching the
    // `fields == null` branch from Java requires setFields(null) which the setter would
    // happily accept. We pin the more reachable "empty fields" case here; the null-fields
    // branch is covered indirectly by the JSON-wire path (RawCreateTableTest).
    DeltaStructType st = new DeltaStructType();
    assertThatThrownBy(() -> ColumnUtils.validateStructType(st, "columns"))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("columns.fields must contain at least one field.");
  }

  @Test
  public void testValidateStructTypeRejectsNullFieldElement() {
    List<DeltaStructField> fields = new ArrayList<>();
    fields.add(null);
    DeltaStructType st = new DeltaStructType().fields(fields);
    assertThatThrownBy(() -> ColumnUtils.validateStructType(st, "columns"))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("columns.fields[0] is required.");
  }

  @Test
  public void testValidateStructTypeAcceptsWellFormed() {
    DeltaStructType st =
        new DeltaStructType()
            .type("struct")
            .fields(
                List.of(
                    new DeltaStructField()
                        .name("id")
                        .type(new DeltaPrimitiveType().type("long"))
                        .nullable(false)
                        .metadata(new DeltaStructFieldMetadata())));
    ColumnUtils.validateStructType(st, "columns"); // does not throw
  }

  @Test
  public void testValidateStructTypeRejectsDecimalPrecisionOutOfRange() {
    // precision must be in [0, 38]; 39 and -1 both fail. The bounds match Kernel's DecimalType.
    for (int bad : new int[] {-1, 39, 100}) {
      DeltaStructType st = decimalColumn(bad, 0);
      assertThatThrownBy(() -> ColumnUtils.validateStructType(st, "columns"))
          .as("precision=%d", bad)
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("precision must be in [0, 38]");
    }
  }

  @Test
  public void testValidateStructTypeRejectsDecimalScaleOutOfRange() {
    // scale must be in [0, precision]; scale=5 with precision=3 and scale=-1 both fail.
    for (int[] ps : new int[][] {{3, 5}, {10, -1}, {10, 11}}) {
      DeltaStructType st = decimalColumn(ps[0], ps[1]);
      assertThatThrownBy(() -> ColumnUtils.validateStructType(st, "columns"))
          .as("precision=%d scale=%d", ps[0], ps[1])
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("scale must be in [0, precision");
    }
  }

  @Test
  public void testValidateStructTypeAcceptsDecimalBoundary() {
    // precision=0, precision=38, scale=precision are all valid per Kernel's DecimalType.
    for (int[] ps : new int[][] {{0, 0}, {38, 0}, {38, 38}, {10, 10}}) {
      DeltaStructType st = decimalColumn(ps[0], ps[1]);
      ColumnUtils.validateStructType(st, "columns"); // does not throw
    }
  }

  @Test
  public void testValidatePrimitiveTypeWrapsUnsupportedWithPath() {
    DeltaStructType st =
        new DeltaStructType()
            .type("struct")
            .fields(
                List.of(
                    new DeltaStructField()
                        .name("x")
                        .type(new DeltaPrimitiveType().type("hyperdecimal"))
                        .nullable(true)
                        .metadata(new DeltaStructFieldMetadata())));
    assertThatThrownBy(() -> ColumnUtils.validateStructType(st, "columns"))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining(
            "columns.fields[0].type: Unsupported Delta primitive type: hyperdecimal");
  }

  private static DeltaStructType decimalColumn(int precision, int scale) {
    return new DeltaStructType()
        .type("struct")
        .fields(
            List.of(
                new DeltaStructField()
                    .name("amount")
                    .type(new DeltaDecimalType().type("decimal").precision(precision).scale(scale))
                    .nullable(true)
                    .metadata(new DeltaStructFieldMetadata())));
  }
}
