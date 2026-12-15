package io.unitycatalog.server.migrate;

import io.unitycatalog.server.migrate.UniqueKeyMigration.Key;
import io.unitycatalog.server.utils.ValidationUtils;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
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

/**
 * The unique keys that schema steps add, found from each step's effect file, and the SQL that
 * checks and repairs rows that break them. Nothing here names a table or a column: a key's columns
 * come from the effect file (or the declared step), and what to repair from its declaration.
 */
final class UniqueKeys {

  private UniqueKeys() {}

  /** A key that a running step adds, with the primary key of its table (empty if it has none). */
  record Target(String step, Key key, List<String> primaryKey) {}

  /** What {@link #count} found for a key. */
  record Duplicates(Target target, long groups, long rows) {}

  /** One row of a group: its primary key, as the database returns it, and its fix column. */
  record Row(Object id, String fixValue) {}

  /**
   * The rules a new value of a fix column can be checked with, by name. A declaration names one.
   */
  private static final Map<String, Consumer<String>> VALIDATORS =
      Map.of(
          "object-name", ValidationUtils::validateSqlObjectName,
          "email", ValidationUtils::validateEmail);

  private static final Pattern UNIQUE_INDEX =
      Pattern.compile("index (\\S+)\\.(\\S+) unique=true column=(\\S+)#(\\d+).*");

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
        keys.add(
            new Key(
                table,
                columns,
                List.of(),
                fix,
                validator,
                declarations.getProperty(prefix + "describe")));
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
      return new Duplicates(target, groups.size(), groups.stream().mapToLong(List::size).sum());
    }
    try (Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(countSql(key))) {
      rs.next();
      return new Duplicates(target, rs.getLong(1), rs.getLong(2));
    }
  }

  /** The groups of rows that share a key value, each with its rows ordered by primary key. */
  static List<List<Row>> groups(Connection connection, Target target) throws SQLException {
    Key key = target.key();
    String pk = singlePrimaryKey(target);
    List<List<Row>> groups = new ArrayList<>();
    if (key.lowercase().isEmpty()) {
      try (Statement statement = connection.createStatement();
          ResultSet rs = statement.executeQuery(rowsSql(key, pk))) {
        long current = -1;
        while (rs.next()) {
          if (rs.getLong(1) != current) {
            current = rs.getLong(1);
            groups.add(new ArrayList<>());
          }
          groups.get(groups.size() - 1).add(new Row(rs.getObject(2), rs.getString(3)));
        }
      }
      return groups;
    }
    Map<List<Object>, List<Row>> byValue = new LinkedHashMap<>();
    String sql =
        "SELECT %s, %s FROM %s WHERE %s ORDER BY %s"
            .formatted(pk, String.join(", ", key.columns()), key.table(), notNull(key, ""), pk);
    try (PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet rs = statement.executeQuery()) {
      int fix = key.columns().indexOf(key.fix()) + 2;
      while (rs.next()) {
        byValue
            .computeIfAbsent(keyValue(key, rs), v -> new ArrayList<>())
            .add(new Row(rs.getObject(1), rs.getString(fix)));
      }
    }
    byValue.values().stream().filter(rows -> rows.size() > 1).forEach(groups::add);
    return groups;
  }

  /**
   * Whether another row than {@code id}'s would share its key value if its fix column had {@code
   * value}. A lowercased column compares by {@link UniqueKeyMigration#lowercase}.
   */
  static boolean isTaken(Connection connection, Target target, Object id, String value)
      throws SQLException {
    Key key = target.key();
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
    try (PreparedStatement statement =
        connection.prepareStatement(
            "SELECT %s FROM %s WHERE %s <> ?".formatted(columns, key.table(), pk))) {
      bindId(statement, 1, id);
      try (ResultSet rs = statement.executeQuery()) {
        while (rs.next()) {
          if (keyValue(key, rs, 1).equals(mine)) {
            return true;
          }
        }
      }
    }
    return false;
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
      return UniqueKeyMigration.lowercase((String) value);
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
   * column. A row is in a group when another row has the same key value.
   */
  private static String rowsSql(Key key, String pk) {
    String same =
        key.columns().stream()
            .map(c -> "o." + c + " = r." + c)
            .collect(Collectors.joining(" AND "));
    return ("SELECT DENSE_RANK() OVER (ORDER BY %s) AS g, r.%s, r.%s FROM %s r WHERE %s AND EXISTS"
            + " (SELECT 1 FROM %s o WHERE o.%s <> r.%s AND %s) ORDER BY g, r.%s")
        .formatted(
            key.columns().stream().map(c -> "r." + c).collect(Collectors.joining(", ")),
            pk,
            key.fix(),
            key.table(),
            notNull(key, "r."),
            key.table(),
            pk,
            pk,
            same,
            pk);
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
