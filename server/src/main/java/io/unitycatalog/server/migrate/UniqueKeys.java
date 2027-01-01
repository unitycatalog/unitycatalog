package io.unitycatalog.server.migrate;

import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.migrate.UniqueKeyMigration.Key;
import io.unitycatalog.server.utils.ValidationUtils;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The unique keys that schema steps add, found from each step's effect file, and the SQL that
 * checks and repairs rows that break them. Nothing here names a table or a column: a key's columns
 * come from the effect file (or the declared step), and what to repair from its declaration.
 */
final class UniqueKeys {

  private UniqueKeys() {}

  /** How many rows a streamed read fetches at a time. */
  private static final int FETCH_SIZE = 1000;

  /** A key that a running step adds, with the primary key of its table (empty if it has none). */
  record Target(String step, Key key, List<String> primaryKey) {}

  /** What {@link #count} found for a key. */
  record Duplicates(Target target, long groups, long rows, List<List<Row>> examples) {}

  /** How many groups of a key the check lists. */
  static final int EXAMPLE_GROUPS = 10;

  /** One row of a group: its primary key, as the database returns it, and its fix column. */
  record Row(Object id, String fixValue) {}

  /** A column that names a user by email, and the column that labels its rows in a preview. */
  record Reference(String table, String column) {
    String label() {
      return table.equals("uc_model_versions") ? "version" : "name";
    }

    @Override
    public String toString() {
      return table + "." + column;
    }
  }

  /**
   * The columns that name a user by email, which a rename of {@code uc_users.email} carries over,
   * so the renamed user's objects stay theirs and the user who keeps the address gains none. All of
   * them exist from the baseline on, and the fixer runs only on a known schema.
   */
  static final List<Reference> EMAIL_REFERENCES =
      Stream.concat(
              Stream.of(
                      "uc_catalogs",
                      "uc_schemas",
                      "uc_tables",
                      "uc_volumes",
                      "uc_functions",
                      "uc_registered_models",
                      "uc_model_versions",
                      "uc_credentials",
                      "uc_external_locations")
                  .flatMap(
                      t ->
                          Stream.of(
                              new Reference(t, "owner"),
                              new Reference(t, "created_by"),
                              new Reference(t, "updated_by"))),
              Stream.of(new Reference("uc_staging_tables", "created_by")))
          .toList();

  /** The columns that a rename of {@code key}'s fix column carries over to. */
  static List<Reference> references(Key key) {
    return key.table().equals("uc_users") && key.fix().equals("email")
        ? EMAIL_REFERENCES
        : List.of();
  }

  /**
   * The rules a new value of a fix column can be checked with, by name. A declaration names one.
   */
  private static final Map<String, Consumer<String>> VALIDATORS =
      Map.of(
          "object-name", ValidationUtils::validateSqlObjectName,
          "shared-object-name", UniqueKeys::validateSharedObjectName,
          "email", ValidationUtils::validateEmail);

  private static final Pattern UNIQUE_INDEX =
      Pattern.compile("index (\\S+)\\.(\\S+) unique=true column=(\\S+)#(\\d+).*");

  /**
   * A shared object's name is a Unity Catalog full name, catalog.schema.table, which the column
   * holds up to 512 characters; the sharing server can't resolve any other value.
   */
  private static void validateSharedObjectName(String value) {
    if (value.isBlank() || value.length() > 512) {
      throw new IllegalArgumentException("A shared object's name has 1 to 512 characters");
    }
    for (String part : ValidationUtils.splitFullName(value, 3, "Expected catalog.schema.table")) {
      ValidationUtils.validateSqlObjectName(part);
    }
  }

  /**
   * Why {@code value} is no valid value for {@code validator}, or null when it is valid.
   *
   * @throws IllegalStateException for a validator that is not registered
   */
  static String validate(String validator, String value) {
    Consumer<String> rule = VALIDATORS.get(validator);
    if (rule == null) {
      throw new IllegalStateException("Unknown validator " + validator + " in a unique key");
    }
    try {
      rule.accept(value);
      return null;
    } catch (RuntimeException e) {
      return e.getMessage();
    }
  }

  /** A table's columns that a step makes unique together, in key order. */
  record Added(String table, List<String> columns) {}

  /**
   * The unique indexes that a step adds, going from schema {@code before} to {@code after}, except
   * the primary key's.
   */
  static List<Added> uniqueIndexesAdded(SchemaSnapshot before, SchemaSnapshot after) {
    Set<String> added = new HashSet<>(after.entries());
    added.removeAll(before.entries());
    return List.copyOf(new LinkedHashSet<>(uniqueIndexes(added, after).values()));
  }

  /** The unique indexes of {@code schema}, except the primary keys', by {@code table.index}. */
  static Map<String, Added> uniqueIndexes(SchemaSnapshot schema) {
    return uniqueIndexes(new HashSet<>(schema.entries()), schema);
  }

  private static Map<String, Added> uniqueIndexes(Set<String> entries, SchemaSnapshot schema) {
    // table.index -> column order -> column
    Map<String, Map<Integer, String>> indexes = new TreeMap<>();
    for (String entry : entries) {
      Matcher m = UNIQUE_INDEX.matcher(entry);
      if (m.matches()) {
        indexes
            .computeIfAbsent(m.group(1) + "." + m.group(2), k -> new TreeMap<>())
            .put(Integer.parseInt(m.group(4)), m.group(3));
      }
    }
    Map<String, Added> unique = new LinkedHashMap<>();
    for (Map.Entry<String, Map<Integer, String>> index : indexes.entrySet()) {
      String table = index.getKey().substring(0, index.getKey().indexOf('.'));
      List<String> columns = List.copyOf(index.getValue().values());
      if (!columns.equals(schema.primaryKey(table))) {
        unique.put(index.getKey(), new Added(table, columns));
      }
    }
    return unique;
  }

  /**
   * The keys of {@code added}, which a SQL step of {@code track} adds, each with its declaration
   * from {@code declarations}, the step's side file (keyed {@code table(col1,col2).fix}, {@code
   * .validator}, {@code .describe}).
   *
   * @throws IllegalStateException when a key has no declaration
   */
  static List<Key> declared(
      List<Added> added, Properties declarations, SchemaTrack track, String step) {
    List<Key> keys = new ArrayList<>();
    for (Added each : added) {
      String table = each.table();
      List<String> columns = each.columns();
      String prefix = table + "(" + String.join(",", columns) + ").";
      String fix = declarations.getProperty(prefix + "fix");
      String validator = declarations.getProperty(prefix + "validator");
      if (fix == null || validator == null) {
        throw new IllegalStateException(
            "Schema step "
                + step
                + " adds a unique key on "
                + table
                + " ("
                + String.join(", ", columns)
                + ") without a declaration of its fix column and validator in "
                + sideFile(track, step)
                + ".");
      }
      try {
        Key key =
            new Key(
                table,
                columns,
                List.of(),
                fix,
                validator,
                declarations.getProperty(prefix + "describe"));
        keys.add(key);
      } catch (IllegalArgumentException e) {
        throw new IllegalStateException(
            "Schema step "
                + step
                + " declares an invalid unique key on "
                + table
                + " ("
                + String.join(", ", columns)
                + ") in "
                + sideFile(track, step)
                + ": "
                + e.getMessage(),
            e);
      }
    }
    return keys;
  }

  private static String sideFile(SchemaTrack track, String step) {
    return track.uniqueKeysFolder() + "/V" + step + ".properties";
  }

  /** The step's side file, empty when a step has none. */
  static Properties declarationsOf(SchemaTrack track, String step) {
    Properties declarations = new Properties();
    try (InputStream in =
        UniqueKeys.class.getClassLoader().getResourceAsStream(sideFile(track, step))) {
      if (in != null) {
        declarations.load(new InputStreamReader(in, StandardCharsets.UTF_8));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return declarations;
  }

  /**
   * How many groups of rows share a key value, and how many rows are in them. A key without
   * lowercased columns is grouped by the database, one with them in Java by {@link
   * UniqueKeyMigration#lowercase}. NULLs never collide.
   */
  static Duplicates count(Connection connection, Target target) throws SQLException {
    Key key = target.key();
    if (!key.lowercase().isEmpty()) {
      List<List<Row>> groups = groups(connection, target);
      return new Duplicates(
          target,
          groups.size(),
          groups.stream().mapToLong(List::size).sum(),
          groups.subList(0, Math.min(groups.size(), EXAMPLE_GROUPS)));
    }
    try (Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(countSql(key))) {
      rs.next();
      long groups = rs.getLong(1);
      long rows = rs.getLong(2);
      return new Duplicates(
          target,
          groups,
          rows,
          groups == 0 ? List.of() : sqlGroups(connection, target, EXAMPLE_GROUPS));
    }
  }

  /**
   * The first {@code limit} groups, grouped by the database. Streamed, so the driver does not
   * buffer every duplicate row before the limit applies.
   */
  private static List<List<Row>> sqlGroups(Connection connection, Target target, int limit)
      throws SQLException {
    List<List<Row>> groups = new ArrayList<>();
    long[] current = {-1};
    stream(
        connection,
        rowsSql(target.key(), singlePrimaryKey(target)),
        null,
        rs -> {
          long group = rs.getLong(1);
          if (group != current[0]) {
            current[0] = group;
            if (groups.size() == limit) {
              return false;
            }
            groups.add(new ArrayList<>());
          }
          groups.get(groups.size() - 1).add(new Row(rs.getObject(2), rs.getString(3)));
          return true;
        });
    return groups;
  }

  /** The groups of rows that share a key value, each with its rows ordered by primary key. */
  static List<List<Row>> groups(Connection connection, Target target) throws SQLException {
    Key key = target.key();
    String pk = singlePrimaryKey(target);
    List<List<Row>> groups = new ArrayList<>();
    if (key.lowercase().isEmpty()) {
      return sqlGroups(connection, target, Integer.MAX_VALUE);
    }
    // Pass 1 counts the rows per hash of the key value; pass 2 keeps only the rows whose hash is
    // shared, grouped by exact value so that two values with one hash do not merge.
    Map<Long, Integer> perHash = new HashMap<>();
    stream(
        connection,
        "SELECT %s FROM %s WHERE %s"
            .formatted(String.join(", ", key.columns()), key.table(), notNull(key, "")),
        null,
        rs -> {
          perHash.merge(hash(keyValue(key, rs, 1)), 1, Integer::sum);
          return true;
        });
    Map<List<Object>, List<Row>> byValue = new LinkedHashMap<>();
    int fix = key.columns().indexOf(key.fix()) + 2;
    stream(
        connection,
        "SELECT %s, %s FROM %s WHERE %s ORDER BY %s"
            .formatted(pk, String.join(", ", key.columns()), key.table(), notNull(key, ""), pk),
        null,
        rs -> {
          List<Object> value = keyValue(key, rs);
          if (perHash.getOrDefault(hash(value), 0) > 1) {
            byValue
                .computeIfAbsent(value, v -> new ArrayList<>())
                .add(new Row(rs.getObject(1), rs.getString(fix)));
          }
          return true;
        });
    byValue.values().stream().filter(rows -> rows.size() > 1).forEach(groups::add);
    return groups;
  }

  /**
   * Whether another row than {@code id}'s would share its key value if its fix column had {@code
   * value}. A lowercased column compares by {@link UniqueKeyMigration#lowercase}.
   */
  static boolean isTaken(Connection connection, Target target, Object id, String value)
      throws SQLException {
    return isTaken(connection, target, id, value, target.key().fix());
  }

  /** As {@link #isTaken(Connection, Target, Object, String)}, for a change of {@code column}. */
  static boolean isTaken(
      Connection connection, Target target, Object id, String value, String column)
      throws SQLException {
    Key key = target.key().fixing(column);
    String pk = singlePrimaryKey(target);
    if (key.lowercase().isEmpty()) {
      try (PreparedStatement statement = connection.prepareStatement(takenSql(key, pk))) {
        bindId(statement, 1, id);
        statement.setString(2, value);
        try (ResultSet rs = statement.executeQuery()) {
          rs.next();
          return rs.getLong(1) > 0;
        }
      }
    }
    String columns = String.join(", ", key.columns());
    List<Object> mine;
    try (PreparedStatement statement =
        connection.prepareStatement(
            "SELECT %s FROM %s WHERE %s = ?".formatted(columns, key.table(), pk))) {
      bindId(statement, 1, id);
      try (ResultSet rs = statement.executeQuery()) {
        rs.next();
        mine = new ArrayList<>(keyValue(key, rs, 1));
      }
    }
    mine.set(key.columns().indexOf(key.fix()), normalized(key, key.fix(), value));
    if (mine.contains(null)) {
      return false;
    }
    boolean[] taken = {false};
    stream(
        connection,
        "SELECT %s FROM %s WHERE %s <> ?".formatted(columns, key.table(), pk),
        id,
        rs -> {
          taken[0] = keyValue(key, rs, 1).equals(mine);
          return !taken[0];
        });
    return taken[0];
  }

  /** The values of one column that are too long once lower-cased: how many, and the first. */
  record Expansion(String table, String column, int width, long values, String example) {}

  /**
   * The values of {@code table.column} that are longer than {@code width} characters once {@link
   * UniqueKeyMigration#lowercase lower-cased}, or null when there are none. A step writes the
   * lower-cased value in place, so one that no longer fits would fail the step. A character is what
   * the database counts as one: a UTF-16 unit on H2, a code point on PostgreSQL and MySQL.
   */
  static Expansion expansion(
      Connection connection, DatabaseKind kind, String table, String column, int width)
      throws SQLException {
    long[] count = {0};
    String[] first = {null};
    stream(
        connection,
        "SELECT %s FROM %s".formatted(column, table),
        null,
        rs -> {
          String value = rs.getString(1);
          String lowered = UniqueKeyMigration.lowercase(table, column, value);
          if (lowered != null && length(kind, lowered) > width) {
            if (count[0]++ == 0) {
              first[0] = value;
            }
          }
          return true;
        });
    return count[0] == 0 ? null : new Expansion(table, column, width, count[0], first[0]);
  }

  /** The length of {@code value} as {@code kind} counts it against a column's width. */
  private static int length(DatabaseKind kind, String value) {
    return kind == DatabaseKind.H2 ? value.length() : value.codePointCount(0, value.length());
  }

  /** What a row of a streamed query is handed to; returns false to stop reading. */
  @FunctionalInterface
  private interface RowHandler {
    boolean next(ResultSet rs) throws SQLException;
  }

  /**
   * Reads the rows of {@code sql} (with {@code id} bound to its one {@code ?}, when not null) one
   * at a time instead of all into memory: PostgreSQL's driver streams only with a fetch size and
   * auto-commit off, MySQL's only with a fetch size of {@link Integer#MIN_VALUE}, and while it
   * does, no other statement may run on the connection.
   */
  private static void stream(Connection connection, String sql, Object id, RowHandler handler)
      throws SQLException {
    DatabaseKind kind = DatabaseKind.of(connection);
    boolean autoCommit = connection.getAutoCommit();
    boolean transaction = kind == DatabaseKind.POSTGRESQL && autoCommit;
    if (transaction) {
      connection.setAutoCommit(false);
    }
    try {
      try (PreparedStatement statement =
          connection.prepareStatement(
              sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
        statement.setFetchSize(kind == DatabaseKind.MYSQL ? Integer.MIN_VALUE : FETCH_SIZE);
        if (id != null) {
          bindId(statement, 1, id);
        }
        try (ResultSet rs = statement.executeQuery()) {
          while (rs.next() && handler.next(rs)) {
            // each row is handled
          }
        }
      }
    } finally {
      if (transaction) {
        connection.setAutoCommit(true);
      }
    }
  }

  /** A 64-bit hash of a key value: the first 8 bytes of its SHA-256. */
  private static long hash(List<Object> value) {
    MessageDigest digest = sha256();
    for (Object each : value) {
      byte[] bytes =
          each instanceof ByteBuffer buffer
              ? buffer.array()
              : String.valueOf(each).getBytes(StandardCharsets.UTF_8);
      // The length first, so that ("ab", "c") and ("a", "bc") hash differently.
      digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
      digest.update(bytes);
    }
    return ByteBuffer.wrap(digest.digest()).getLong();
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String singlePrimaryKey(Target target) {
    if (target.primaryKey().size() != 1) {
      throw new IllegalStateException(
          "The table "
              + target.key().table()
              + " has no single-column primary key to repair rows by.");
    }
    return target.primaryKey().get(0);
  }

  /** The key columns of the row {@code rs} is on, which follow the primary key. */
  private static List<Object> keyValue(Key key, ResultSet rs) throws SQLException {
    return keyValue(key, rs, 2);
  }

  private static List<Object> keyValue(Key key, ResultSet rs, int first) throws SQLException {
    List<Object> value = new ArrayList<>();
    for (int i = 0; i < key.columns().size(); i++) {
      value.add(normalized(key, key.columns().get(i), rs.getObject(first + i)));
    }
    return value;
  }

  /**
   * What the key compares for a value of {@code column}: the lower-cased text for a lowercased
   * column; an id as bytes, which MySQL returns as {@code byte[]}, compared by content.
   */
  private static Object normalized(Key key, String column, Object value) {
    if (key.isLowercased(column)) {
      return UniqueKeyMigration.lowercase(key.table(), column, (String) value);
    }
    return value instanceof byte[] bytes ? ByteBuffer.wrap(bytes) : value;
  }

  /**
   * MySQL's {@code binary(16)} ids need {@code setBytes}: {@code setString} and {@code setObject}
   * of a UUID run and match no row.
   */
  static void bindId(PreparedStatement statement, int index, Object id) throws SQLException {
    if (id instanceof byte[] bytes) {
      statement.setBytes(index, bytes);
    } else {
      statement.setObject(index, id);
    }
  }

  /** The rows that share a key value, as {@code groups} and {@code rows}; NULLs never collide. */
  private static String countSql(Key key) {
    return "SELECT COUNT(*), COALESCE(SUM(n), 0) FROM (SELECT COUNT(*) AS n FROM %s WHERE %s"
            .formatted(key.table(), notNull(key, ""))
        + " GROUP BY %s HAVING COUNT(*) > 1) d".formatted(String.join(", ", key.columns()));
  }

  /**
   * The rows of every group, one query: the group's number, then the row's primary key and its fix
   * column. A row is in a group when another row has the same key value. One pass with window
   * functions: a self-join per row would be quadratic on a key without an index.
   */
  private static String rowsSql(Key key, String pk) {
    String columns = String.join(", ", key.columns());
    return ("SELECT g, %s, %s FROM (SELECT DENSE_RANK() OVER (ORDER BY %s) AS g,"
            + " COUNT(*) OVER (PARTITION BY %s) AS n, %s, %s FROM %s WHERE %s) x"
            + " WHERE n > 1 ORDER BY g, %s")
        .formatted(
            pk, key.fix(), columns, columns, pk, key.fix(), key.table(), notNull(key, ""), pk);
  }

  /**
   * How many rows other than the row {@code ?} (a primary key) would share its key value if its fix
   * column had the value {@code ?}: not 0 when the value is taken.
   */
  private static String takenSql(Key key, String pk) {
    String others =
        key.columns().stream()
            .filter(c -> !c.equals(key.fix()))
            .map(c -> "o." + c + " = r." + c)
            .collect(Collectors.joining(" AND "));
    return "SELECT COUNT(*) FROM %s o, %s r WHERE r.%s = ? AND o.%s <> r.%s AND %so.%s = ?"
        .formatted(
            key.table(),
            key.table(),
            pk,
            pk,
            pk,
            others.isEmpty() ? "" : others + " AND ",
            key.fix());
  }

  private static String notNull(Key key, String alias) {
    return key.columns().stream()
        .map(c -> alias + c + " IS NOT NULL")
        .collect(Collectors.joining(" AND "));
  }
}
