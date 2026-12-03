package io.unitycatalog.spark;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.internal.Preconditions;
import io.unitycatalog.client.model.ColumnInfo;
import java.util.ArrayList;
import java.util.List;
import org.apache.spark.SparkRuntimeException;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.CharType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.VarcharType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared helpers for converting Spark schema/partitioning into the wire shapes Unity Catalog
 * expects when creating a table. Extracted from {@code UCSingleCatalog}/{@code UCProxy} so the
 * single table-create path has one implementation (and so the view-create path can reuse the same
 * serialization instead of duplicating it).
 */
public final class UCColumnConversions {

  private UCColumnConversions() {}

  private static final Logger LOG = LoggerFactory.getLogger(UCColumnConversions.class);

  private static final ObjectMapper MAPPER = new ObjectMapper();

  // Field names of the canonical "StructField-shape" JSON stored in ColumnInfo.type_json.
  private static final String FIELD_NAME = "name";
  private static final String FIELD_TYPE = "type";
  private static final String FIELD_NULLABLE = "nullable";
  private static final String FIELD_METADATA = "metadata";
  private static final String FIELD_COMMENT = "comment";

  // Delta owns these per-column physical-layout keys through its log. They are not user schema
  // metadata, so loading must not hand them to Spark, which would copy them into tables created
  // from this schema (CTAS, CREATE TABLE LIKE).
  private static final String DELTA_COLUMN_MAPPING_PREFIX = "delta.columnMapping.";

  /**
   * Serialize a Spark {@link StructField} to the canonical "StructField-shape" JSON that Unity
   * Catalog stores in {@code ColumnInfo.type_json}: {@code {name, type, nullable, metadata}}.
   * Matches the shape produced by {@code StructField.toJson}. The field's {@code metadata} (which
   * on a {@code StructField} already carries the column comment under the {@code "comment"} key) is
   * emitted verbatim.
   */
  public static String toStructFieldJson(StructField field) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put(FIELD_NAME, field.name());
    // dataType().json() / metadata().json() are already JSON documents; embed them as parsed nodes
    // so they are not re-escaped as strings.
    node.set(FIELD_TYPE, readTree(field.dataType().json()));
    node.put(FIELD_NULLABLE, field.nullable());
    node.set(FIELD_METADATA, readTree(field.metadata().json()));
    return writeValueAsString(node);
  }

  /**
   * Spark V2 {@link Column} -&gt; wire: build the same {@code {name, type, nullable, metadata}}
   * JSON as {@link #toStructFieldJson} but from a V2 catalog {@code Column}. Unlike a {@code
   * StructField} (whose {@code metadata} already contains any comment), a V2 {@code Column} exposes
   * its comment via the dedicated {@code Column.comment()} accessor, so the comment is merged back
   * under the {@code "comment"} metadata key here to keep the wire shape identical.
   */
  public static String buildColumnJson(Column col) {
    // metadataInJSON() is nullable for fields without analyzer-attached metadata.
    String metaJson = col.metadataInJSON();
    ObjectNode metadataNode =
        (metaJson == null) ? MAPPER.createObjectNode() : (ObjectNode) readTree(metaJson);
    // Column.comment() is nullable; when present, merge it under "comment".
    if (col.comment() != null) {
      metadataNode.put(FIELD_COMMENT, col.comment());
    }
    ObjectNode node = MAPPER.createObjectNode();
    node.put(FIELD_NAME, col.name());
    node.set(FIELD_TYPE, readTree(col.dataType().json()));
    node.put(FIELD_NULLABLE, col.nullable());
    node.set(FIELD_METADATA, metadataNode);
    return writeValueAsString(node);
  }

  /**
   * Wire -&gt; Spark V2 {@link Column}: parse a {@code StructField}-shape JSON string back into a
   * {@code Column}. The {@code "comment"} key (if present in the wire metadata) is lifted out and
   * passed to {@code Column.create} as the dedicated {@code comment} arg, NOT left in {@code
   * metadataInJSON} -- matches what {@code CatalogV2Util.structFieldToV2Column} does on the v1
   * path.
   */
  public static Column parseColumnJson(String jsonStr) {
    // `ColumnInfo.type_json` is nullable on the wire (e.g. a view-like row created by an older
    // writer or a non-Spark client that did not round-trip the field). Fail with a clear,
    // actionable message rather than an opaque NPE deeper in the view-load path.
    Preconditions.checkNotNull(
        jsonStr, "Column type_json is missing; cannot reconstruct the Spark column for this view");
    JsonNode parsed = readTree(jsonStr);
    JsonNode nameNode = parsed.get(FIELD_NAME);
    Preconditions.checkArgument(
        nameNode != null && nameNode.isTextual(),
        "Expected string `name` in StructField JSON, got: %s",
        nameNode);
    String name = nameNode.asText();

    JsonNode nullableNode = parsed.get(FIELD_NULLABLE);
    Preconditions.checkArgument(
        nullableNode != null && nullableNode.isBoolean(),
        "Expected boolean `nullable` in StructField JSON, got: %s",
        nullableNode);
    boolean nullable = nullableNode.asBoolean();

    // Parse the complete field so Spark also sees its top-level collation metadata.
    ObjectNode schema = MAPPER.createObjectNode().put("type", "struct");
    schema.putArray("fields").add(parsed);
    DataType dataType =
        ((StructType) DataType.fromJson(writeValueAsString(schema))).fields()[0].dataType();

    JsonNode metadataNode = parsed.get(FIELD_METADATA);
    ObjectNode metadataObj =
        (metadataNode != null && metadataNode.isObject())
            ? (ObjectNode) metadataNode.deepCopy()
            : MAPPER.createObjectNode();
    // Lift "comment" out of metadata and pass it as the dedicated Column.create arg.
    JsonNode commentNode = metadataObj.remove(FIELD_COMMENT);
    String comment = (commentNode != null && commentNode.isTextual()) ? commentNode.asText() : null;
    // Empty leftover metadata maps back to null (not "{}"), matching the StructField wire form.
    String metadataInJSON = metadataObj.isEmpty() ? null : writeValueAsString(metadataObj);

    return Column.create(name, dataType, nullable, comment, metadataInJSON);
  }

  /** Reconciles SQL collation with JSON nullability and field metadata for a view column. */
  public static Column parseViewColumn(ColumnInfo column) {
    Column parsed = parseColumnJson(column.getTypeJson());
    if (column.getTypeText() == null
        || column.getTypeText().isEmpty()
        || column.getTypeText().equals(parsed.dataType().catalogString())
        || column.getTypeText().equals(catalogStringWithoutCollation(parsed.dataType()))) {
      return parsed;
    }
    // Stored "timestamp" means LTZ regardless of the reader's timestamp default.
    SQLConf conf = new SQLConf();
    conf.setConfString("spark.sql.timestampType", "TIMESTAMP_LTZ");
    DataType sqlType = SQLConf.withExistingConf(conf, () -> DataType.fromDDL(column.getTypeText()));
    DataType type = mergeViewTypes(sqlType, parsed.dataType());
    return Column.create(
        parsed.name(), type, parsed.nullable(), parsed.comment(), parsed.metadataInJSON());
  }

  // Some writers retain string collation only in JSON and leave catalog field names unquoted.
  private static String catalogStringWithoutCollation(DataType type) {
    if (isString(type)) return "string";
    if (type instanceof ArrayType) {
      return "array<" + catalogStringWithoutCollation(((ArrayType) type).elementType()) + ">";
    }
    if (type instanceof MapType) {
      MapType map = (MapType) type;
      return "map<"
          + catalogStringWithoutCollation(map.keyType())
          + ","
          + catalogStringWithoutCollation(map.valueType())
          + ">";
    }
    if (type instanceof StructType) {
      return java.util.Arrays.stream(((StructType) type).fields())
          .map(f -> f.name() + ":" + catalogStringWithoutCollation(f.dataType()))
          .collect(java.util.stream.Collectors.joining(",", "struct<", ">"));
    }
    return type.catalogString();
  }

  private static boolean isString(DataType type) {
    return type instanceof StringType
        && !(type instanceof CharType)
        && !(type instanceof VarcharType);
  }

  private static DataType mergeViewTypes(DataType sql, DataType json) {
    if (isString(sql) && isString(json)) {
      if (sql.equals(DataTypes.StringType)) return json;
      Preconditions.checkArgument(
          json.equals(DataTypes.StringType) || sql.equals(json),
          "View column SQL and JSON collations disagree: %s and %s",
          sql.catalogString(),
          json.catalogString());
      return sql;
    }
    if (sql instanceof ArrayType && json instanceof ArrayType) {
      ArrayType sqlArray = (ArrayType) sql;
      ArrayType jsonArray = (ArrayType) json;
      return new ArrayType(
          mergeViewTypes(sqlArray.elementType(), jsonArray.elementType()),
          jsonArray.containsNull());
    }
    if (sql instanceof MapType && json instanceof MapType) {
      MapType sqlMap = (MapType) sql;
      MapType jsonMap = (MapType) json;
      return new MapType(
          mergeViewTypes(sqlMap.keyType(), jsonMap.keyType()),
          mergeViewTypes(sqlMap.valueType(), jsonMap.valueType()),
          jsonMap.valueContainsNull());
    }
    if (sql instanceof StructType && json instanceof StructType) {
      StructField[] sqlFields = ((StructType) sql).fields();
      StructField[] jsonFields = ((StructType) json).fields();
      Preconditions.checkArgument(
          sqlFields.length == jsonFields.length, "View column SQL and JSON field counts disagree");
      StructField[] fields = new StructField[jsonFields.length];
      for (int i = 0; i < fields.length; i++) {
        Preconditions.checkArgument(
            sqlFields[i].name().equals(jsonFields[i].name()),
            "View column SQL and JSON field names disagree: %s and %s",
            sqlFields[i].name(),
            jsonFields[i].name());
        fields[i] =
            new StructField(
                jsonFields[i].name(),
                mergeViewTypes(sqlFields[i].dataType(), jsonFields[i].dataType()),
                jsonFields[i].nullable(),
                jsonFields[i].metadata());
      }
      return new StructType(fields);
    }
    Preconditions.checkArgument(
        sql.equals(json),
        "View column SQL and JSON types disagree: %s and %s",
        sql.catalogString(),
        json.catalogString());
    return json;
  }

  /**
   * Wire -&gt; Spark field metadata: read the {@code metadata} object of a column's {@code
   * type_json}. It carries what {@code type_text} cannot, such as the {@code CURRENT_DEFAULT} and
   * {@code EXISTS_DEFAULT} keys of a column {@code DEFAULT}. Returns empty metadata when {@code
   * type_json} or its {@code metadata} object is absent. Delta's {@code delta.columnMapping.*} keys
   * are dropped: they describe the physical layout recorded in the Delta log.
   *
   * <p>The column type always comes from {@code type_text}, so this metadata is best effort. If
   * {@code type_json} is malformed, or its {@code metadata} holds values Spark cannot represent
   * (such as a mixed-type array), this logs a warning and returns empty metadata instead of failing
   * the table load.
   *
   * @param columnName the column name, used only in the warning log
   * @param typeJson the column's {@code type_json}, possibly null or empty
   * @return the Spark field metadata, or empty metadata when absent or unreadable
   */
  static Metadata metadataOf(String columnName, String typeJson) {
    if (typeJson == null || typeJson.isEmpty()) {
      return Metadata.empty();
    }
    try {
      JsonNode metadataNode = readTree(typeJson).get(FIELD_METADATA);
      if (metadataNode == null || !metadataNode.isObject()) {
        return Metadata.empty();
      }
      ObjectNode userMetadata = (ObjectNode) metadataNode.deepCopy();
      userMetadata
          .properties()
          .removeIf(entry -> entry.getKey().startsWith(DELTA_COLUMN_MAPPING_PREFIX));
      return Metadata.fromJson(writeValueAsString(userMetadata));
    } catch (IllegalArgumentException | ClassCastException | SparkRuntimeException e) {
      // readTree wraps Jackson errors in IllegalArgumentException; Metadata.fromJson throws
      // ClassCastException or SparkRuntimeException for values Spark metadata cannot hold.
      LOG.warn("Ignoring unreadable metadata in type_json of column {}", columnName, e);
      return Metadata.empty();
    }
  }

  /**
   * Recursively drops {@code delta.columnMapping.*} keys from nested {@link StructField} metadata
   * inside a {@link DataType} parsed from {@code type_json}, while preserving other metadata (such
   * as collations).
   */
  static DataType stripDeltaColumnMappingMetadata(DataType dataType) {
    if (dataType instanceof StructType) {
      StructType structType = (StructType) dataType;
      StructField[] fields = structType.fields();
      StructField[] updated = new StructField[fields.length];
      boolean changed = false;
      for (int i = 0; i < fields.length; i++) {
        StructField field = fields[i];
        DataType cleanType = stripDeltaColumnMappingMetadata(field.dataType());
        Metadata cleanMetadata = stripDeltaColumnMappingMetadata(field.metadata());
        if (cleanType != field.dataType() || cleanMetadata != field.metadata()) {
          changed = true;
          updated[i] = new StructField(field.name(), cleanType, field.nullable(), cleanMetadata);
        } else {
          updated[i] = field;
        }
      }
      return changed ? new StructType(updated) : structType;
    }
    if (dataType instanceof ArrayType) {
      ArrayType arrayType = (ArrayType) dataType;
      DataType cleanElement = stripDeltaColumnMappingMetadata(arrayType.elementType());
      return cleanElement == arrayType.elementType()
          ? arrayType
          : new ArrayType(cleanElement, arrayType.containsNull());
    }
    if (dataType instanceof MapType) {
      MapType mapType = (MapType) dataType;
      DataType cleanKey = stripDeltaColumnMappingMetadata(mapType.keyType());
      DataType cleanValue = stripDeltaColumnMappingMetadata(mapType.valueType());
      return (cleanKey == mapType.keyType() && cleanValue == mapType.valueType())
          ? mapType
          : new MapType(cleanKey, cleanValue, mapType.valueContainsNull());
    }
    return dataType;
  }

  private static Metadata stripDeltaColumnMappingMetadata(Metadata metadata) {
    if (metadata == null || metadata.equals(Metadata.empty())) {
      return metadata;
    }
    ObjectNode node = (ObjectNode) readTree(metadata.json());
    boolean removed =
        node.properties().removeIf(entry -> entry.getKey().startsWith(DELTA_COLUMN_MAPPING_PREFIX));
    return removed ? Metadata.fromJson(writeValueAsString(node)) : metadata;
  }

  /**
   * Resolve the partition column names from Spark's V2 partition {@link Transform}s.
   *
   * <ul>
   *   <li>{@code identity(col)} is a real partition column; UC's wire model records partition
   *       columns by name, so we take the referenced field name. An identity transform references
   *       exactly one field, hence the single-field check.
   *   <li>{@code cluster_by(...)} is liquid clustering, not partitioning. UC's create-table wire
   *       model has no clustering concept, so these transforms contribute no partition columns
   *       (dropped).
   *   <li>Anything else is not representable and is rejected.
   * </ul>
   */
  public static List<String> partitionColumnNames(Transform[] partitions) throws ApiException {
    List<String> names = new ArrayList<>();
    if (partitions == null) {
      return names;
    }
    for (Transform t : partitions) {
      switch (t.name()) {
        case "identity":
          List<String> fieldNames = new ArrayList<>();
          for (NamedReference ref : t.references()) {
            for (String part : ref.fieldNames()) {
              fieldNames.add(part);
            }
          }
          if (fieldNames.size() != 1) {
            throw new IllegalArgumentException(
                "Expected single-field partition reference but got: "
                    + String.join(".", fieldNames));
          }
          names.add(fieldNames.get(0));
          break;
        case "cluster_by":
          break;
        default:
          throw new ApiException("Unsupported partition transform: " + t.name());
      }
    }
    return names;
  }

  /** {@link ObjectMapper#readTree(String)} with the checked exception rethrown as unchecked. */
  private static JsonNode readTree(String json) {
    try {
      return MAPPER.readTree(json);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Malformed column JSON: " + e.getMessage(), e);
    }
  }

  /** {@link ObjectMapper#writeValueAsString} with the checked exception rethrown as unchecked. */
  private static String writeValueAsString(JsonNode node) {
    try {
      return MAPPER.writeValueAsString(node);
    } catch (JsonProcessingException e) {
      // Serializing an in-memory node should never fail.
      throw new IllegalStateException("Failed to serialize column JSON", e);
    }
  }
}
