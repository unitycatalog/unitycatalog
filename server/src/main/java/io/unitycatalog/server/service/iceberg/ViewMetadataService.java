package io.unitycatalog.server.service.iceberg;

import com.google.common.hash.Hashing;
import io.unitycatalog.server.model.IcebergViewContext;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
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
    validateText("View SQL", sql.sql(), TableInfoDAO.MAX_VIEW_DEFINITION_LENGTH);
    return sql.sql();
  }

  public static Map<String, String> nativeProperties(CreateViewRequest request) {
    if (request.properties().keySet().stream().anyMatch(k -> k.startsWith("view."))) {
      throw new BadRequestException(
          "Spark view.* properties are server-owned on the Iceberg view API");
    }
    context(request.viewVersion());
    if (request.schema().columns().isEmpty()) {
      throw new BadRequestException("Views require at least one output column");
    }
    if (request.location() != null) {
      throw new BadRequestException("View locations are assigned by the catalog");
    }
    Map<String, String> properties = new HashMap<>(request.properties());
    ViewVersion version = request.viewVersion();
    // Complete Spark context also supports older connectors when a catalog was supplied.
    if (version.defaultCatalog() != null) {
      properties.put(CONTEXT_COUNT, Integer.toString(1 + version.defaultNamespace().length()));
      properties.put(CONTEXT_PART + "0", version.defaultCatalog());
      for (int i = 0; i < version.defaultNamespace().length(); i++) {
        properties.put(CONTEXT_PART + (i + 1), version.defaultNamespace().level(i));
      }
    }
    // Match Iceberg's safe schema binding when the UC connector reads an IRC-created view.
    properties.put("view.schemaMode", "BINDING");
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
    var keys = new HashSet<String>();
    properties.forEach(
        (key, value) -> {
          if (key.length() > PropertyDAO.MAX_KEY_LENGTH || key.indexOf('\0') >= 0) {
            throw new BadRequestException(
                "View property keys must fit in %s UTF-16 units without NUL",
                PropertyDAO.MAX_KEY_LENGTH);
          }
          if (!keys.add(key.toLowerCase(Locale.ROOT))) {
            throw new BadRequestException(
                "View property keys must be distinct ignoring case: %s", key);
          }
          validateText("View property value", value, PropertyDAO.MAX_VALUE_LENGTH);
        });
    validateText("View comment", properties.remove("comment"), TableInfoDAO.MAX_COMMENT_LENGTH);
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

  /** Server-owned context; it is not part of the native create request's property map. */
  public static IcebergViewContext context(ViewVersion version) {
    if (version.defaultNamespace().length() > 1) {
      throw new BadRequestException("Only single-level view namespaces are supported");
    }
    if ((!version.defaultNamespace().isEmpty() && version.defaultNamespace().level(0).isEmpty())
        || (version.defaultCatalog() != null && version.defaultCatalog().isBlank())) {
      throw new BadRequestException("View catalog and namespace components cannot be empty");
    }
    validateText("View default catalog", version.defaultCatalog(), PropertyDAO.MAX_VALUE_LENGTH);
    for (String part : version.defaultNamespace().levels()) {
      validateText("View default namespace", part, PropertyDAO.MAX_VALUE_LENGTH);
    }
    return new IcebergViewContext()
        .defaultCatalog(version.defaultCatalog())
        .defaultNamespace(List.of(version.defaultNamespace().levels()));
  }

  private static void validateText(String field, String value, int maxBytes) {
    if (value != null
        && (value.indexOf('\0') >= 0 || value.getBytes(StandardCharsets.UTF_8).length > maxBytes)) {
      throw new BadRequestException(
          "%s must contain at most %s UTF-8 bytes and no NUL characters", field, maxBytes);
    }
  }

  /** CREATE assigns version 1 and LOAD rebuilds that version from UC. */
  public static ViewMetadata from(TableInfo view, boolean isIcebergCreated) {
    if (!isIcebergCreated) {
      return NativeViewMetadata.from(view, location(view.getTableId()));
    }
    Map<String, String> properties = new TreeMap<>(view.getProperties());
    IcebergViewContext context = view.getIcebergViewContext();
    if (context == null) {
      throw new BadRequestException("IRC view creation context is missing; recreate the view");
    }
    String catalog = context.getDefaultCatalog();
    Namespace namespace = Namespace.of(context.getDefaultNamespace().toArray(String[]::new));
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
