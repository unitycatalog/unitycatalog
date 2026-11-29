package io.unitycatalog.server.service.iceberg;

import com.google.common.hash.Hashing;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.utils.Constants;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewMetadataParser;
import org.apache.iceberg.view.ViewProperties;
import org.apache.iceberg.view.ViewVersion;

/** Projects Spark view metadata from the canonical UC row and its columns and properties. */
public final class ViewMetadataService {
  private static final String CONTEXT_COUNT = "view.catalogAndNamespace.numParts";
  private static final String CONTEXT_PART = "view.catalogAndNamespace.part.";

  private ViewMetadataService() {}

  public static String sparkSql(ViewVersion version) {
    if (version.representations().size() != 1
        || !(version.representations().get(0) instanceof SQLViewRepresentation sql)
        || !"spark".equals(sql.dialect())
        || sql.sql().isBlank()) {
      throw new BadRequestException(
          "Views require exactly one nonempty SQL representation with dialect spark");
    }
    validateText("View SQL", sql.sql(), 16777215);
    return sql.sql();
  }

  public static Map<String, String> nativeProperties(CreateViewRequest request) {
    if (request.properties().keySet().stream().anyMatch(k -> k.startsWith("view."))) {
      throw new BadRequestException(
          "Spark view.* properties are server-owned on the Iceberg view API");
    }
    if (request.viewVersion().defaultNamespace().length() > 1) {
      throw new BadRequestException("Only single-level view namespaces are supported");
    }
    if (request.schema().columns().isEmpty()) {
      throw new BadRequestException("Views require at least one output column");
    }
    if (request.location() != null) {
      throw new BadRequestException("View locations are assigned by the catalog");
    }
    Map<String, String> properties = new HashMap<>(request.properties());
    properties.put(Constants.ICEBERG_VIEW_PROPERTY, "true");
    ViewVersion version = request.viewVersion();
    properties.put(CONTEXT_COUNT, Integer.toString(1 + version.defaultNamespace().length()));
    // An absent catalog resolves in the reader's catalog, which may have a different name.
    if (version.defaultCatalog() != null) {
      properties.put(CONTEXT_PART + "0", version.defaultCatalog());
    }
    for (int i = 0; i < version.defaultNamespace().length(); i++) {
      properties.put(CONTEXT_PART + (i + 1), version.defaultNamespace().level(i));
    }
    // Spark sends SELECT output names separately from the (possibly aliased) view schema.
    String queryNames = request.properties().get("spark.query-column-names");
    List<String> names =
        queryNames == null
            ? request.schema().columns().stream().map(Types.NestedField::name).toList()
            : List.of(queryNames.split(",", -1));
    if (names.size() != request.schema().columns().size()
        || names.stream().anyMatch(String::isEmpty)) {
      throw new BadRequestException(
          "spark.query-column-names must contain one nonempty name per view column. Use a SELECT"
              + " alias for output names containing commas.");
    }
    properties.put("view.query.out.numCols", Integer.toString(names.size()));
    for (int i = 0; i < names.size(); i++) {
      properties.put("view.query.out.col." + i, names.get(i));
    }
    properties.forEach(
        (key, value) -> {
          if (key.codePointCount(0, key.length()) > PropertyDAO.MAX_KEY_LENGTH
              || key.indexOf('\0') >= 0) {
            throw new BadRequestException(
                "View property keys must contain at most %s characters and no NUL characters",
                PropertyDAO.MAX_KEY_LENGTH);
          }
          validateText("View property value", value, 16777215);
        });
    validateText("View comment", properties.get("comment"), 65535);
    try {
      if (PropertyUtil.propertyAsInt(
              properties,
              ViewProperties.VERSION_HISTORY_SIZE,
              ViewProperties.VERSION_HISTORY_SIZE_DEFAULT)
          > 0) {
        return properties;
      }
    } catch (NumberFormatException ignored) {
      // Malformed and nonpositive sizes share the same actionable request error.
    }
    throw new BadRequestException(
        "%s must be a positive integer", ViewProperties.VERSION_HISTORY_SIZE);
  }

  private static void validateText(String field, String value, int maxBytes) {
    if (value != null
        && (value.indexOf('\0') >= 0 || value.getBytes(StandardCharsets.UTF_8).length > maxBytes)) {
      throw new BadRequestException(
          "%s must contain at most %s UTF-8 bytes and no NUL characters", field, maxBytes);
    }
  }

  /** CREATE assigns version 1 and LOAD rebuilds that version from UC. */
  public static ViewMetadata from(TableInfo view) {
    if (!"true".equals(view.getProperties().get(Constants.ICEBERG_VIEW_PROPERTY))) {
      return NativeViewMetadata.from(view, location(view.getTableId()));
    }
    Map<String, String> properties = new TreeMap<>(view.getProperties());
    String catalog = properties.get(CONTEXT_PART + "0");
    Namespace namespace =
        "2".equals(properties.get(CONTEXT_COUNT))
            ? Namespace.of(properties.get(CONTEXT_PART + "1"))
            : Namespace.empty();
    properties.keySet().removeIf(key -> key.startsWith("view."));
    if (view.getComment() != null) {
      properties.put("comment", view.getComment());
    }
    var version =
        ImmutableViewVersion.builder()
            .versionId(1)
            .schemaId(0)
            .timestampMillis(view.getCreatedAt())
            .defaultCatalog(catalog)
            .defaultNamespace(namespace)
            .addRepresentations(
                ImmutableSQLViewRepresentation.builder()
                    .dialect("spark")
                    .sql(view.getViewDefinition())
                    .build())
            .build();
    return withMetadataLocation(
        ViewMetadata.builder()
            .assignUUID(view.getTableId())
            .setLocation(location(view.getTableId()))
            .setCurrentVersion(version, IcebergSchemaConverter.toIcebergSchema(view.getColumns()))
            .setProperties(properties)
            .build(),
        view.getUpdatedAt());
  }

  static String location(String uuid) {
    return "uc://views/" + uuid;
  }

  static ViewMetadata withMetadataLocation(ViewMetadata metadata, Long revision) {
    // REST readers compare this identifier to detect changes. Metadata travels inline.
    String digest =
        Hashing.sha256()
            .hashString(
                ViewMetadataParser.toJson(metadata) + "\n" + revision, StandardCharsets.UTF_8)
            .toString();
    return ViewMetadata.buildFrom(metadata)
        .setMetadataLocation(location(metadata.uuid()) + "/" + digest)
        .build();
  }
}
