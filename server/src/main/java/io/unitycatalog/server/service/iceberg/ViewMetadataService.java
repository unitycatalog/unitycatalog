package io.unitycatalog.server.service.iceberg;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.hash.Hashing;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.ViewCreationContext;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.utils.JsonUtils;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.iceberg.SchemaParser;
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
import org.apache.iceberg.view.ViewVersionParser;

/** Projects Spark view metadata from the canonical UC row and its columns and properties. */
public final class ViewMetadataService {
  private static final String CONTEXT_COUNT = "view.catalogAndNamespace.numParts";
  private static final String CONTEXT_PART = "view.catalogAndNamespace.part.";

  public static final String NATIVE_SIGNATURE = "native_projection_signature";
  public static final String NATIVE_VERSION = "native_projection_version";
  public static final String NATIVE_TIMESTAMP = "native_projection_timestamp";

  private ViewMetadataService() {}

  /** Private IRC version fields retained independently of user properties. */
  public static Map<String, String> versionState(ViewVersion version) {
    try {
      String summary = JsonUtils.getInstance().writeValueAsString(version.summary());
      validateText("View version summary", summary, PropertyDAO.MAX_VALUE_LENGTH);
      return Map.of(
          "version_summary",
          summary,
          "version_timestamp",
          Long.toString(version.timestampMillis()));
    } catch (JsonProcessingException e) {
      throw new BadRequestException("Cannot encode view version summary");
    }
  }

  /** Fingerprints immutable version content and schema, excluding mutable table properties. */
  public static String nativeProjectionFingerprint(ViewMetadata metadata) {
    return Hashing.sha256()
        .hashString(
            ViewVersionParser.toJson(metadata.currentVersion())
                + "\n"
                + SchemaParser.toJson(metadata.schema()),
            StandardCharsets.UTF_8)
        .toString();
  }

  private static long versionTimestamp(Map<String, String> state, String key, long fallback) {
    try {
      return Long.parseLong(state.getOrDefault(key, Long.toString(fallback)));
    } catch (NumberFormatException e) {
      throw new BadRequestException("Invalid private view version timestamp; recreate the view");
    }
  }

  private static Map<String, String> versionSummary(Map<String, String> state) {
    try {
      Map<String, String> summary =
          JsonUtils.getInstance()
              .readValue(
                  state.getOrDefault("version_summary", "{}"),
                  new TypeReference<Map<String, String>>() {});
      if (summary == null || summary.values().stream().anyMatch(java.util.Objects::isNull)) {
        throw new BadRequestException("Invalid private view version summary; recreate the view");
      }
      return summary;
    } catch (JsonProcessingException e) {
      throw new BadRequestException("Invalid private view version summary; recreate the view");
    }
  }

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
    queryOutputNames(request.schema(), properties, new HashSet<>());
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
  public static ViewCreationContext context(ViewVersion version) {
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
    return new ViewCreationContext()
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

  /**
   * Builds an initial IRC version or a native generator template for fingerprinting. Native LOAD
   * renders the private-state overload after the repository allocates its version ID.
   */
  public static ViewMetadata from(TableInfo view, boolean isIcebergCreated) {
    return from(view, isIcebergCreated, Map.of());
  }

  public static ViewMetadata from(
      TableInfo view, boolean isIcebergCreated, Map<String, String> state) {
    if (!isIcebergCreated) {
      var projected = NativeViewMetadata.from(view, location(view.getTableId()));
      if (!state.containsKey(NATIVE_VERSION)) return projected;
      try {
        int id = Integer.parseInt(state.get(NATIVE_VERSION));
        if (id < 1) throw new NumberFormatException();
        return NativeViewMetadata.from(
            view,
            location(view.getTableId()),
            id,
            versionTimestamp(state, NATIVE_TIMESTAMP, view.getCreatedAt()));
      } catch (NumberFormatException e) {
        throw new BadRequestException("Invalid private view version; recreate the view");
      }
    }
    Map<String, String> properties = new TreeMap<>(view.getProperties());
    ViewCreationContext context = view.getViewCreationContext();
    String catalog = context.getDefaultCatalog();
    Namespace namespace = Namespace.of(context.getDefaultNamespace().toArray(String[]::new));
    if (view.getComment() != null) {
      properties.put("comment", view.getComment());
    }
    var schema = IcebergSchemaConverter.toIcebergSchema(view.getColumns());
    String projection =
        queryOutputNames(schema, properties, new HashSet<>()).stream()
            .map(name -> "struct(*).`" + name.replace("`", "``") + "`")
            .collect(java.util.stream.Collectors.joining(", "));
    properties.keySet().removeIf(key -> key.startsWith("view."));
    var version =
        ImmutableViewVersion.builder()
            .versionId(1)
            .schemaId(0)
            .timestampMillis(versionTimestamp(state, "version_timestamp", view.getCreatedAt()))
            .summary(versionSummary(state))
            .defaultCatalog(catalog)
            .defaultNamespace(namespace)
            .addRepresentations(
                ImmutableSQLViewRepresentation.builder()
                    .dialect("spark")
                    .sql(projectQuery(view.getViewDefinition(), projection))
                    .build())
            .build();
    return withMetadataLocation(
        ViewMetadata.builder()
            .assignUUID(view.getTableId())
            .setLocation(location(view.getTableId()))
            .setCurrentVersion(version, schema)
            .setProperties(properties)
            .build(),
        view.getUpdatedAt());
  }

  static List<String> queryOutputNames(
      org.apache.iceberg.Schema schema, Map<String, String> properties, Set<String> supported) {
    String countKey = "view.query.out.numCols";
    boolean saved = properties.containsKey(countKey);
    if (saved) {
      try {
        if (Integer.parseInt(properties.get(countKey)) != schema.columns().size()) {
          throw new BadRequestException("View output count does not match its columns");
        }
      } catch (NumberFormatException e) {
        throw new BadRequestException("Invalid view query output count");
      }
      supported.add(countKey);
    }
    var distinct = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
    var names = new ArrayList<String>();
    for (int i = 0; i < schema.columns().size(); i++) {
      String key = "view.query.out.col." + i;
      String name = saved ? properties.get(key) : schema.columns().get(i).name();
      if (name == null || name.isEmpty()) {
        throw new BadRequestException("Missing view query output name: %s", key);
      }
      if (!distinct.add(name)) {
        throw new BadRequestException("Ambiguous view query output: %s", name);
      }
      if (saved) {
        supported.add(key);
      }
      names.add(name);
    }
    return names;
  }

  static String projectQuery(String sql, String projection) {
    String query = withoutTerminator(sql);
    // Keep a trailing line comment, including one ending in a backslash, inside the subquery.
    return "SELECT " + projection + " FROM (\n" + query + "\n\n) AS view_source";
  }

  // Remove a final statement terminator, including before comments, without editing literals.
  private static String withoutTerminator(String sql) {
    int terminator = -1;
    for (int i = 0; i < sql.length(); i++) {
      char c = sql.charAt(i);
      if (Character.isWhitespace(c)) {
        continue;
      }
      if (sql.startsWith("--", i)) {
        i += 2;
        while (i < sql.length() && sql.charAt(i) != '\r' && sql.charAt(i) != '\n') {
          if (sql.charAt(i) == '\\' && i + 1 < sql.length() && sql.charAt(i + 1) == '\n') {
            i++;
          }
          i++;
        }
      } else if (sql.startsWith("/*", i)) {
        int depth = 1;
        i += 2;
        while (i < sql.length() && depth > 0) {
          if (sql.startsWith("/*", i)) {
            depth++;
            i += 2;
          } else if (sql.startsWith("*/", i)) {
            depth--;
            i += 2;
          } else {
            i++;
          }
        }
        i--;
      } else if (c == '\'' || c == '"' || c == '`') {
        terminator = -1;
        boolean raw =
            i > 0
                && (sql.charAt(i - 1) == 'r' || sql.charAt(i - 1) == 'R')
                && (i == 1 || !Character.isJavaIdentifierPart(sql.charAt(i - 2)));
        while (++i < sql.length()) {
          char quoted = sql.charAt(i);
          if (quoted == '\\' && c != '`' && !raw) {
            i++;
          } else if (quoted == c) {
            if (i + 1 < sql.length() && sql.charAt(i + 1) == c) {
              i++;
            } else {
              break;
            }
          }
        }
      } else {
        terminator = c == ';' ? i : -1;
      }
    }
    return terminator < 0 ? sql : sql.substring(0, terminator) + sql.substring(terminator + 1);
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
