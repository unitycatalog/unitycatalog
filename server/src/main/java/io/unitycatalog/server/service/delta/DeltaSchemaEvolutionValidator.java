package io.unitycatalog.server.service.delta;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.TableConfig;
import io.delta.kernel.internal.types.DataTypeJsonSerDe;
import io.delta.kernel.internal.util.ColumnMapping;
import io.delta.kernel.internal.util.SchemaUtils;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.unitycatalog.server.delta.model.DeltaArrayType;
import io.unitycatalog.server.delta.model.DeltaDataType;
import io.unitycatalog.server.delta.model.DeltaMapType;
import io.unitycatalog.server.delta.model.DeltaStructField;
import io.unitycatalog.server.delta.model.DeltaStructFieldMetadata;
import io.unitycatalog.server.delta.model.DeltaStructType;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.utils.ColumnUtils;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Checks a set-columns on a MANAGED table that renames a top-level column, or keeps a
 * column-mapping id under a new name or physical name, against Delta's schema evolution rules with
 * Delta Kernel. Kernel pairs fields by column-mapping id and rejects what Delta rejects: a new
 * physical name under the same id, a new field reusing an id at or below {@code
 * delta.columnMapping.maxColumnId}, a field moved to another struct, a type change that type
 * widening does not allow, tightened nullability, a new non-nullable field, and a field without an
 * id.
 *
 * <p>A dropped clustering column is checked here, by its full physical path. Kernel compares only
 * the last physical name of a path, so it would take an unclustered field for a clustered one when
 * both end in the same physical name.
 *
 * <p>This is the only server class that uses Kernel. The Kernel methods it calls are internal APIs
 * with no compatibility guarantee; {@code DeltaSchemaEvolutionValidatorTest} pins each behavior
 * used.
 */
final class DeltaSchemaEvolutionValidator {

  private static final ObjectMapper JSON = new ObjectMapper();

  private DeltaSchemaEvolutionValidator() {}

  /** A field's name and physical name: what a rename or a new physical name changes under an id. */
  private record Identity(String name, Object physicalName) {}

  /**
   * Runs the check when the request renames a top-level column, or keeps some field's id while
   * changing its name or physical name at any depth. Other requests skip it: Kernel rejects a
   * {@code delta.typeChanges} entry that differs from the stored one, which Delta writes on ALTER
   * COLUMN TYPE, while a rename commit carries the stored entries unchanged.
   *
   * @param currentProperties the table properties before this request is applied
   * @throws BaseException {@link ErrorCode#INVALID_ARGUMENT} when Delta would reject the change,
   *     when Kernel cannot read a schema the check has to run on, or when the stored {@code
   *     maxColumnId} or {@code clusteringColumns} property cannot be read
   */
  static void validate(
      List<ColumnInfo> currentColumns,
      List<ColumnInfo> incomingColumns,
      Map<String, String> currentProperties,
      boolean renamesTopLevelColumn) {
    if (!renamesTopLevelColumn && !keepsAnIdUnderANewIdentity(currentColumns, incomingColumns)) {
      return;
    }
    StructType currentSchema = toKernelSchema(currentColumns, "the table schema");
    StructType incomingSchema = toKernelSchema(incomingColumns, "the requested schema");
    // Clustering columns are checked below by full path. Kernel compares only the last physical
    // name of a path, so it takes an unclustered field for a clustered one when both end in the
    // same physical name.
    // TODO: pass the paths to Kernel once it compares full paths (delta-io/delta#7976).
    List<List<String>> clusteringPaths = clusteringPaths(currentProperties);
    // The returned schema is deliberately unused: the catalog stores the schema the client commits.
    try {
      SchemaUtils.validateSchemaEvolutionById(
          currentSchema,
          incomingSchema,
          /* clusteringColumnPhysicalNames= */ Set.of(),
          maxColumnId(currentProperties),
          /* allowNewRequiredFields= */ false,
          TableConfig.ICEBERG_WRITER_COMPAT_V1_ENABLED.fromMetadata(currentProperties),
          TableConfig.TYPE_WIDENING_ENABLED.fromMetadata(currentProperties));
      rejectDroppedClusteringColumns(currentSchema, incomingSchema, clusteringPaths);
    } catch (KernelException | IllegalArgumentException e) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "set-columns: " + e.getMessage(), e);
    }
  }

  /**
   * The stored {@code maxColumnId}, 0 when absent. Kernel rejects a negative value; a value above
   * the int range is rejected here, not truncated.
   */
  private static int maxColumnId(Map<String, String> properties) {
    long max;
    try {
      max = TableConfig.COLUMN_MAPPING_MAX_COLUMN_ID.fromMetadata(properties);
    } catch (IllegalArgumentException e) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "set-columns: the stored property "
              + DeltaConsts.TableProperties.COLUMN_MAPPING_MAX_COLUMN_ID
              + " is not a valid number: "
              + e.getMessage(),
          e);
    }
    if (max > Integer.MAX_VALUE) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "set-columns: the stored property "
              + DeltaConsts.TableProperties.COLUMN_MAPPING_MAX_COLUMN_ID
              + " is out of range: "
              + max);
    }
    return (int) max;
  }

  /**
   * Each column's {@code type_json} is a full Delta struct field, so the list is a struct.
   *
   * @param schemaName names the schema in the error when Kernel cannot read it
   */
  private static StructType toKernelSchema(List<ColumnInfo> columns, String schemaName) {
    String fields = columns.stream().map(ColumnInfo::getTypeJson).collect(Collectors.joining(","));
    try {
      // TODO: Kernel 4.4.1 rejects "void", so set-columns renames and id-identity changes on a
      // managed table with a void column fail here until UC upgrades to Delta 4.5.0.
      StructType parsed =
          DataTypeJsonSerDe.deserializeStructType(
              "{\"type\":\"struct\",\"fields\":[" + fields + "]}");
      return (StructType) normalizeGeoAlgorithms(parsed);
    } catch (RuntimeException e) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "set-columns: " + schemaName + " cannot be read: " + e.getMessage(),
          e);
    }
  }

  /**
   * Delta Kernel validates geography algorithms case-insensitively on parse but compares them
   * case-sensitively in {@link GeographyType#equals}. Lowercase algorithm names before evolution
   * checks so a rename between e.g. {@code SPHERICAL} and {@code spherical} is not rejected.
   */
  private static DataType normalizeGeoAlgorithms(DataType type) {
    if (type instanceof GeographyType g) {
      String lower = g.getAlgorithm().toLowerCase(Locale.ROOT);
      return lower.equals(g.getAlgorithm()) ? g : new GeographyType(g.getCRS(), lower);
    }
    if (type instanceof StructType s) {
      boolean changed = false;
      List<StructField> fields = new ArrayList<>(s.fields().size());
      for (StructField f : s.fields()) {
        DataType normalized = normalizeGeoAlgorithms(f.getDataType());
        if (normalized != f.getDataType()) {
          changed = true;
          fields.add(f.withDataType(normalized));
        } else {
          fields.add(f);
        }
      }
      return changed ? new StructType(fields) : s;
    }
    if (type instanceof ArrayType a) {
      DataType elem = normalizeGeoAlgorithms(a.getElementType());
      return elem == a.getElementType() ? a : new ArrayType(elem, a.containsNull());
    }
    if (type instanceof MapType m) {
      DataType key = normalizeGeoAlgorithms(m.getKeyType());
      DataType val = normalizeGeoAlgorithms(m.getValueType());
      return (key == m.getKeyType() && val == m.getValueType())
          ? m
          : new MapType(key, val, m.isValueContainsNull());
    }
    return type;
  }

  /**
   * Paths of the clustering columns, from the stored {@code clusteringColumns} property only. A
   * path lists the physical name of each field from the top level down. A path that is null, empty
   * or has a null segment names no field and is skipped.
   */
  private static List<List<String>> clusteringPaths(Map<String, String> properties) {
    String json = properties.get(DeltaConsts.TableProperties.CLUSTERING_COLUMNS);
    if (json == null) {
      return List.of();
    }
    List<List<String>> paths;
    try {
      paths = JSON.readValue(json, new TypeReference<List<List<String>>>() {});
    } catch (JsonProcessingException e) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "set-columns: the stored property "
              + DeltaConsts.TableProperties.CLUSTERING_COLUMNS
              + " is not a JSON array of column paths",
          e);
    }
    if (paths == null) {
      return List.of();
    }
    return paths.stream()
        .filter(path -> path != null && !path.isEmpty() && !path.contains(null))
        .collect(Collectors.toList());
  }

  /**
   * Rejects the change when the field of a clustering column is gone from the incoming schema.
   * Fields are paired by column-mapping id, as Kernel pairs them. A path is resolved by physical
   * name from the top level, so a field that only shares the last physical name of a clustering
   * path is not taken for it. A path that names no field is ignored.
   */
  private static void rejectDroppedClusteringColumns(
      StructType currentSchema, StructType incomingSchema, List<List<String>> clusteringPaths) {
    Set<Integer> incomingIds = new HashSet<>();
    collectIds(incomingSchema, incomingIds);
    for (List<String> path : clusteringPaths) {
      StructField field = fieldAt(currentSchema, path);
      if (field != null && !incomingIds.contains(ColumnMapping.getColumnId(field))) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT,
            "set-columns: Cannot drop clustering column " + field.getName());
      }
    }
  }

  /** The field at a path of physical names from the top level, or null when there is none. */
  private static StructField fieldAt(StructType schema, List<String> path) {
    StructType level = schema;
    StructField field = null;
    for (String physicalName : path) {
      if (level == null) {
        return null;
      }
      field =
          level.fields().stream()
              .filter(f -> ColumnMapping.getPhysicalName(f).equalsIgnoreCase(physicalName))
              .findFirst()
              .orElse(null);
      if (field == null) {
        return null;
      }
      level = field.getDataType() instanceof StructType struct ? struct : null;
    }
    return field;
  }

  /** The column-mapping id of every struct field under {@code type}, at any depth. */
  private static void collectIds(DataType type, Set<Integer> ids) {
    if (type instanceof StructType struct) {
      for (StructField field : struct.fields()) {
        ids.add(ColumnMapping.getColumnId(field));
        collectIds(field.getDataType(), ids);
      }
    } else if (type instanceof ArrayType array) {
      collectIds(array.getElementType(), ids);
    } else if (type instanceof MapType map) {
      collectIds(map.getKeyType(), ids);
      collectIds(map.getValueType(), ids);
    }
  }

  private static boolean keepsAnIdUnderANewIdentity(
      List<ColumnInfo> currentColumns, List<ColumnInfo> incomingColumns) {
    Map<Integer, Identity> current = identitiesById(currentColumns);
    return identitiesById(incomingColumns).entrySet().stream()
        .anyMatch(
            e -> current.containsKey(e.getKey()) && !current.get(e.getKey()).equals(e.getValue()));
  }

  /** The identity of every field with an integer column-mapping id, at any depth. */
  private static Map<Integer, Identity> identitiesById(List<ColumnInfo> columns) {
    Map<Integer, Identity> byId = new HashMap<>();
    for (ColumnInfo column : columns) {
      try {
        collect(ColumnUtils.toStructField(column), byId);
      } catch (RuntimeException e) {
        // An unreadable stored column has no identity to compare. If the request still needs the
        // check, reading the whole schema fails closed in validate().
      }
    }
    return byId;
  }

  private static void collect(DeltaStructField field, Map<Integer, Identity> byId) {
    DeltaStructFieldMetadata meta = field.getMetadata();
    if (meta != null
        && meta.get(DeltaConsts.TableProperties.COLUMN_MAPPING_ID) instanceof Integer id) {
      byId.put(
          id,
          new Identity(
              field.getName(), meta.get(DeltaConsts.TableProperties.COLUMN_MAPPING_PHYSICAL_NAME)));
    }
    collectIn(field.getType(), byId);
  }

  private static void collectIn(DeltaDataType type, Map<Integer, Identity> byId) {
    if (type instanceof DeltaStructType struct && struct.getFields() != null) {
      struct.getFields().forEach(f -> collect(f, byId));
    } else if (type instanceof DeltaArrayType array) {
      collectIn(array.getElementType(), byId);
    } else if (type instanceof DeltaMapType map) {
      collectIn(map.getKeyType(), byId);
      collectIn(map.getValueType(), byId);
    }
  }
}
