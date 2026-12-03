package io.unitycatalog.server.service.iceberg;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.server.delta.model.DeltaArrayType;
import io.unitycatalog.server.delta.model.DeltaDataType;
import io.unitycatalog.server.delta.model.DeltaDecimalType;
import io.unitycatalog.server.delta.model.DeltaMapType;
import io.unitycatalog.server.delta.model.DeltaStructField;
import io.unitycatalog.server.delta.model.DeltaStructType;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.persist.dao.ColumnInfoDAO;
import io.unitycatalog.server.persist.dao.IdentifiableDAO;
import io.unitycatalog.server.utils.ColumnUtils;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

/**
 * Converts between Iceberg schemas and Unity Catalog {@link ColumnInfo}s. Iceberg table metadata
 * remains authoritative for table clients; its conversion feeds UC's column listing. Native view
 * snapshots derive their schemas from the canonical UC columns.
 *
 * <p>{@code type_json} is rendered in the Spark StructField JSON shape that UC stores for all other
 * formats (see {@code ColumnUtils.validateTypeJson}).
 */
public final class IcebergSchemaConverter {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Pattern DDL_TOKEN = Pattern.compile("`(?:``|[^`])*+`|[\\p{L}\\p{N}_]+|\\S");
  private static final Pattern UNQUOTED_IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

  // UC's Spark connector can preserve a collation only in type_text. Skip quoted field names.
  private static final Pattern STRING_COLLATION =
      Pattern.compile(
          "`(?:``|[^`])*+`|\\bstring\\s+collate\\s+([\\w.]+)(?=\\s*[,>]|\\s*$)",
          Pattern.CASE_INSENSITIVE);

  private IcebergSchemaConverter() {}

  public static List<ColumnInfo> toColumnInfos(Schema schema) {
    List<ColumnInfo> columns = new ArrayList<>();
    List<Types.NestedField> fields = schema.columns();
    for (int i = 0; i < fields.size(); i++) {
      Types.NestedField field = fields.get(i);
      ColumnInfo column =
          new ColumnInfo()
              .name(field.name())
              .typeText(typeText(field.type()))
              .typeJson(structFieldJson(field).toString())
              .typeName(typeName(field.type()))
              .position(i)
              .nullable(field.isOptional())
              .comment(field.doc());
      if (field.type().typeId() == Type.TypeID.DECIMAL) {
        Types.DecimalType decimal = (Types.DecimalType) field.type();
        column.typePrecision(decimal.precision()).typeScale(decimal.scale());
      }
      columns.add(column);
    }
    return columns;
  }

  /** Convert a view schema only when its types survive storage in UC's Spark representation. */
  public static List<ColumnInfo> toViewColumnInfos(Schema schema) {
    if (schema.columns().size() > Short.MAX_VALUE + 1) {
      throw new BadRequestException(
          "UC view schemas support at most %s columns", Short.MAX_VALUE + 1);
    }
    List<ColumnInfo> columns = toColumnInfos(schema);
    for (ColumnInfo column : columns) {
      // H2 VARCHAR counts UTF-16 units. This bound is portable to all supported databases.
      if (column.getName().length() > IdentifiableDAO.MAX_NAME_LENGTH
          || column.getName().indexOf('\0') >= 0) {
        throw new BadRequestException(
            "Column names must fit in %s UTF-16 units without NUL",
            IdentifiableDAO.MAX_NAME_LENGTH);
      }
      validateViewText("Column comments", column.getComment(), ColumnInfoDAO.MAX_COMMENT_LENGTH);
      validateViewText("Column type metadata", column.getTypeText(), ColumnInfoDAO.MAX_TYPE_LENGTH);
      validateViewText("Column type metadata", column.getTypeJson(), ColumnInfoDAO.MAX_TYPE_LENGTH);
    }
    if (!TypeUtil.assignIncreasingFreshIds(schema)
        .sameSchema(TypeUtil.assignIncreasingFreshIds(toIcebergSchema(columns)))) {
      throw new BadRequestException("View schema cannot be represented by native UC column types");
    }
    return columns;
  }

  private static void validateViewText(String field, String text, int maxBytes) {
    if (text != null
        && (text.indexOf('\0') >= 0 || text.getBytes(StandardCharsets.UTF_8).length > maxBytes)) {
      throw new BadRequestException("%s must fit in %s UTF-8 bytes without NUL", field, maxBytes);
    }
  }

  /** Native views have no stored Iceberg field IDs; assign stable IDs in column order. */
  static Schema toIcebergSchema(List<ColumnInfo> columns) {
    AtomicInteger ids = new AtomicInteger();
    List<Types.NestedField> fields = new ArrayList<>();
    var ordered = columns.stream().sorted(Comparator.comparing(ColumnInfo::getPosition)).toList();
    var names = new HashSet<String>();
    for (int position = 0; position < ordered.size(); position++) {
      ColumnInfo column = ordered.get(position);
      if (column.getPosition() != position || !names.add(column.getName())) {
        throw new BadRequestException(
            "Native view column order or name is invalid: %s", column.getName());
      }
      try {
        DeltaStructField field = ColumnUtils.toStructField(column);
        validateNativeField(field);
        if (column.getTypeText() != null
            && !column.getTypeText().equals(ColumnUtils.toCatalogString(field.getType()))
            && STRING_COLLATION
                .matcher(column.getTypeText())
                .results()
                .anyMatch(m -> m.group(1) != null && !"UTF8_BINARY".equalsIgnoreCase(m.group(1)))) {
          throw new BadRequestException(
              "Unsupported native view string collation in column: %s", column.getName());
        }
        int id = ids.incrementAndGet();
        Type type = toIcebergType(field.getType(), ids);
        validateTypeRepresentations(column, field.getType(), type);
        fields.add(
            Types.NestedField.of(
                id,
                !Boolean.FALSE.equals(field.getNullable()),
                field.getName(),
                type,
                column.getComment()));
      } catch (IllegalStateException | IllegalArgumentException | ValidationException e) {
        throw new BadRequestException(
            e, "Native view column cannot be represented in Iceberg: %s", column.getName());
      }
    }
    try {
      return new Schema(fields);
    } catch (ValidationException | IllegalArgumentException e) {
      throw new BadRequestException(
          e, "Native view schema cannot be represented in Iceberg: %s", e.getMessage());
    }
  }

  private static void validateTypeRepresentations(
      ColumnInfo column, DeltaDataType storedType, Type type) {
    if ((column.getTypeText() != null
            && !column.getTypeText().equals(ColumnUtils.toCatalogString(storedType))
            && !ddlTokens(column.getTypeText()).equals(ddlTokens(typeText(type))))
        || (column.getTypeName() != null && column.getTypeName() != typeName(type))) {
      throw new BadRequestException(
          "Native view type representations disagree in column: %s", column.getName());
    }
    if (type instanceof Types.DecimalType decimal
        && ((column.getTypePrecision() != null && column.getTypePrecision() != decimal.precision())
            || (column.getTypeScale() != null && column.getTypeScale() != decimal.scale()))) {
      throw new BadRequestException(
          "Native view decimal precision or scale disagrees in column: %s", column.getName());
    }
  }

  // Compare catalog strings without changing quoted field names or parsing SQL in the server.
  private static List<String> ddlTokens(String ddl) {
    var tokens = DDL_TOKEN.matcher(ddl).results().map(m -> m.group()).toList();
    List<String> result = new ArrayList<>();
    for (int i = 0; i < tokens.size(); i++) {
      String token = tokens.get(i);
      if (token.startsWith("`") && (token.length() < 2 || !token.endsWith("`"))) {
        throw new BadRequestException(
            "Malformed native view type text: unmatched quoted field name");
      }
      if (i + 1 < tokens.size() && ":".equals(tokens.get(i + 1))) {
        result.add(
            token.startsWith("`")
                ? token.substring(1, token.length() - 1).replace("``", "`")
                : token);
        continue;
      }
      String lower = token.toLowerCase(Locale.ROOT);
      if (List.of("decimal", "numeric", "dec").contains(lower)) {
        int precision = 10;
        int scale = 0;
        try {
          if (i + 1 < tokens.size() && "(".equals(tokens.get(i + 1))) {
            precision = Integer.parseInt(tokens.get(i + 2));
            i += 3;
            if (",".equals(tokens.get(i))) {
              scale = Integer.parseInt(tokens.get(i + 1));
              i += 2;
            }
            if (!")".equals(tokens.get(i))) {
              throw new BadRequestException("Malformed native view decimal type text");
            }
          }
        } catch (NumberFormatException | IndexOutOfBoundsException e) {
          throw new BadRequestException(e, "Malformed native view decimal type text");
        }
        result.addAll(
            List.of(
                "decimal", "(", Integer.toString(precision), ",", Integer.toString(scale), ")"));
        continue;
      }
      if (i > 0
          && "string".equalsIgnoreCase(tokens.get(i - 1))
          && "collate".equals(lower)
          && i + 1 < tokens.size()
          && "utf8_binary".equalsIgnoreCase(tokens.get(i + 1))) {
        i++;
        continue;
      }
      result.add(
          switch (lower) {
            case "integer" -> "int";
            case "long" -> "bigint";
            case "bool" -> "boolean";
            case "real" -> "float";
            case "timestamp_ltz" -> "timestamp";
            default -> lower;
          });
    }
    return result;
  }

  private static void validateNativeField(DeltaStructField field) {
    if (field == null || field.getName() == null) {
      throw new BadRequestException("Native view fields require a name");
    }
    if (field.getMetadata() != null
        && field.getMetadata().containsKey("__CHAR_VARCHAR_TYPE_STRING")) {
      throw new BadRequestException(
          "Unsupported native view CHAR/VARCHAR metadata in field: %s", field.getName());
    }
    if (field.getMetadata() != null && field.getMetadata().containsKey("__COLLATIONS")) {
      Object collations = field.getMetadata().get("__COLLATIONS");
      if (!(collations instanceof Map<?, ?> paths)
          || !paths.values().stream().allMatch("spark.UTF8_BINARY"::equals)) {
        throw new BadRequestException(
            "Unsupported native view string collation in field: %s", field.getName());
      }
    }
  }

  private static Type toIcebergType(DeltaDataType type, AtomicInteger ids) {
    if (type instanceof DeltaDecimalType decimal) {
      Integer precision = decimal.getPrecision();
      Integer scale = decimal.getScale();
      if (precision == null
          || scale == null
          || precision < 1
          || precision > 38
          || scale < 0
          || scale > precision) {
        throw new BadRequestException(
            "Native view decimal has invalid precision or scale: %s, %s", precision, scale);
      }
      return Types.DecimalType.of(precision, scale);
    }
    if (type instanceof DeltaStructType struct) {
      if (struct.getFields() == null) {
        throw new BadRequestException("Native view structs require a list of fields");
      }
      List<Types.NestedField> fields = new ArrayList<>();
      for (DeltaStructField field : struct.getFields()) {
        validateNativeField(field);
        int id = ids.incrementAndGet();
        Object comment = field.getMetadata() == null ? null : field.getMetadata().get("comment");
        fields.add(
            Types.NestedField.of(
                id,
                !Boolean.FALSE.equals(field.getNullable()),
                field.getName(),
                toIcebergType(field.getType(), ids),
                comment instanceof String text ? text : null));
      }
      return Types.StructType.of(fields);
    }
    if (type instanceof DeltaArrayType array) {
      int id = ids.incrementAndGet();
      Type element = toIcebergType(array.getElementType(), ids);
      return Boolean.FALSE.equals(array.getContainsNull())
          ? Types.ListType.ofRequired(id, element)
          : Types.ListType.ofOptional(id, element);
    }
    if (type instanceof DeltaMapType map) {
      int keyId = ids.incrementAndGet();
      int valueId = ids.incrementAndGet();
      Type key = toIcebergType(map.getKeyType(), ids);
      Type value = toIcebergType(map.getValueType(), ids);
      return Boolean.FALSE.equals(map.getValueContainsNull())
          ? Types.MapType.ofRequired(keyId, valueId, key, value)
          : Types.MapType.ofOptional(keyId, valueId, key, value);
    }
    if (type == null) {
      throw new BadRequestException("Missing native view column type");
    }
    return switch (type.getType()) {
      case "boolean" -> Types.BooleanType.get();
      case "integer", "int" -> Types.IntegerType.get();
      case "long" -> Types.LongType.get();
      case "float" -> Types.FloatType.get();
      case "double" -> Types.DoubleType.get();
      case "date" -> Types.DateType.get();
      case "timestamp" -> Types.TimestampType.withZone();
      case "timestamp_ntz" -> Types.TimestampType.withoutZone();
      case "string" -> Types.StringType.get();
      case "binary" -> Types.BinaryType.get();
      case "variant" -> Types.VariantType.get();
      default -> throw new BadRequestException("Unsupported native view type: %s", type.getType());
    };
  }

  private static ObjectNode structFieldJson(Types.NestedField field) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("name", field.name());
    node.set("type", typeJson(field.type()));
    node.put("nullable", field.isOptional());
    ObjectNode metadata = MAPPER.createObjectNode();
    if (field.doc() != null) {
      metadata.put("comment", field.doc());
    }
    node.set("metadata", metadata);
    return node;
  }

  private static JsonNode typeJson(Type type) {
    return switch (type.typeId()) {
      case STRUCT -> {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("type", "struct");
        ArrayNode fields = node.putArray("fields");
        ((Types.StructType) type).fields().forEach(f -> fields.add(structFieldJson(f)));
        yield node;
      }
      case LIST -> {
        Types.ListType list = (Types.ListType) type;
        ObjectNode node = MAPPER.createObjectNode();
        node.put("type", "array");
        node.set("elementType", typeJson(list.elementType()));
        node.put("containsNull", list.isElementOptional());
        yield node;
      }
      case MAP -> {
        Types.MapType map = (Types.MapType) type;
        ObjectNode node = MAPPER.createObjectNode();
        node.put("type", "map");
        node.set("keyType", typeJson(map.keyType()));
        node.set("valueType", typeJson(map.valueType()));
        node.put("valueContainsNull", map.isValueOptional());
        yield node;
      }
      default -> MAPPER.getNodeFactory().textNode(primitiveTypeName(type));
    };
  }

  static String typeText(Type type) {
    return switch (type.typeId()) {
      case STRUCT ->
          ((Types.StructType) type)
              .fields().stream()
                  .map(f -> quoteFieldNameIfNeeded(f.name()) + ":" + typeText(f.type()))
                  .collect(Collectors.joining(",", "struct<", ">"));
      case LIST -> "array<" + typeText(((Types.ListType) type).elementType()) + ">";
      case MAP -> {
        Types.MapType map = (Types.MapType) type;
        yield "map<" + typeText(map.keyType()) + "," + typeText(map.valueType()) + ">";
      }
      case INTEGER -> "int";
      case LONG -> "bigint";
      default -> primitiveTypeName(type);
    };
  }

  // Spark's StructField.toDDL leaves regular identifiers unquoted and doubles embedded backticks.
  private static String quoteFieldNameIfNeeded(String name) {
    return UNQUOTED_IDENTIFIER.matcher(name).matches() ? name : "`" + name.replace("`", "``") + "`";
  }

  private static String primitiveTypeName(Type type) {
    return switch (type.typeId()) {
      case BOOLEAN -> "boolean";
      case INTEGER -> "integer";
      case LONG -> "long";
      case FLOAT -> "float";
      case DOUBLE -> "double";
      case DATE -> "date";
      case TIMESTAMP ->
          ((Types.TimestampType) type).shouldAdjustToUTC() ? "timestamp" : "timestamp_ntz";
      case STRING, UUID -> "string";
      case FIXED, BINARY -> "binary";
      case DECIMAL -> {
        Types.DecimalType decimal = (Types.DecimalType) type;
        yield String.format("decimal(%d,%d)", decimal.precision(), decimal.scale());
      }
      case VARIANT -> "variant";
      case GEOMETRY -> {
        String crs = ((Types.GeometryType) type).crs();
        yield geoTypeString("geometry(" + crs + ")", crs);
      }
      case GEOGRAPHY -> {
        Types.GeographyType geography = (Types.GeographyType) type;
        String algorithm = geography.algorithm().name().toLowerCase(Locale.ROOT);
        yield geoTypeString(
            "geography(" + geography.crs() + ", " + algorithm + ")", geography.crs());
      }
      default ->
          throw new BadRequestException(
              "Iceberg type %s is not supported by Unity Catalog",
              type.toString().toUpperCase(Locale.ROOT));
    };
  }

  /**
   * Returns {@code geoType}, the Delta form of an Iceberg geo type, if Delta Kernel can parse it.
   *
   * <p>Validation targets the Delta protocol / Kernel grammar ({@code <authority>:<code>} CRS and
   * Delta's geography algorithms), not a specific Spark release's narrower reader subset. Iceberg
   * table-property CRS references ({@code projjson:<property-name>}) are rejected because they
   * cannot be resolved here.
   */
  private static String geoTypeString(String geoType, String crs) {
    if (crs.toLowerCase(Locale.ROOT).startsWith("projjson:")) {
      throw new BadRequestException(
          "Iceberg type %s is not supported by Unity Catalog: "
              + "PROJJSON table-property CRS references are not supported",
          geoType);
    }
    if (ColumnUtils.resolveGeoTypeName(geoType) == null) {
      throw new BadRequestException(
          "Iceberg type %s is not supported by Unity Catalog: the CRS must be <authority>:<code>",
          geoType);
    }
    return geoType;
  }

  private static ColumnTypeName typeName(Type type) {
    return switch (type.typeId()) {
      case BOOLEAN -> ColumnTypeName.BOOLEAN;
      case INTEGER -> ColumnTypeName.INT;
      case LONG -> ColumnTypeName.LONG;
      case FLOAT -> ColumnTypeName.FLOAT;
      case DOUBLE -> ColumnTypeName.DOUBLE;
      case DATE -> ColumnTypeName.DATE;
      case TIMESTAMP ->
          ((Types.TimestampType) type).shouldAdjustToUTC()
              ? ColumnTypeName.TIMESTAMP
              : ColumnTypeName.TIMESTAMP_NTZ;
      case STRING, UUID -> ColumnTypeName.STRING;
      case FIXED, BINARY -> ColumnTypeName.BINARY;
      case DECIMAL -> ColumnTypeName.DECIMAL;
      case VARIANT -> ColumnTypeName.VARIANT;
      case GEOMETRY -> ColumnTypeName.GEOMETRY;
      case GEOGRAPHY -> ColumnTypeName.GEOGRAPHY;
      case STRUCT -> ColumnTypeName.STRUCT;
      case LIST -> ColumnTypeName.ARRAY;
      case MAP -> ColumnTypeName.MAP;
      default ->
          throw new BadRequestException(
              "Iceberg type %s is not supported by Unity Catalog",
              type.toString().toUpperCase(Locale.ROOT));
    };
  }
}
