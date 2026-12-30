package io.unitycatalog.server.migrate;

import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/**
 * A step that makes columns unique together, and optionally lower-cases some of them first. A step
 * declares its {@link Key}s, and this class generates everything from them: the pre-check that
 * refuses existing duplicates, the lower-casing (in Java, by {@link #lowercase}, writing back the
 * rows that change by primary key), and the {@code ADD CONSTRAINT ... UNIQUE}. The only statements
 * such a step sends as plain SQL are the generated {@code ALTER TABLE}s, so they can be checked
 * against the declaration instead of read.
 */
public abstract class UniqueKeyMigration extends BaseJavaMigration {

  /** Identifiers come from code and are emitted unquoted, so only plain ones are accepted. */
  private static final Pattern IDENTIFIER = Pattern.compile("[a-z][a-z0-9_]*");

  /** PostgreSQL cuts a longer identifier (MySQL allows 64), and would then name it wrongly. */
  private static final int MAX_CONSTRAINT_NAME = 63;

  /** The columns that hold a dotted full name, as {@code table.column}. */
  private static final Set<String> FULL_NAME_COLUMNS = Set.of("os_shared_data_objects.full_name");

  /** How many rows one page of the lower-casing reads, and one batch of its UPDATE writes. */
  private static final int PAGE_SIZE = 1000;

  /**
   * A unique key and what {@code --fix-duplicates} needs to repair rows that break it.
   *
   * @param table the key's table
   * @param columns the key's columns, in key order
   * @param lowercase the key columns that are stored lower-case, a subset of {@code columns}
   * @param fix the key column that {@code --fix-duplicates} renames
   * @param validator the name of the rule a new value of {@code fix} must satisfy, see {@link
   *     UniqueKeys#validate}
   * @param describe optional query that shows a row to the operator, with one {@code ?} for the
   *     row's primary key: its first column labels the group, the others describe the row; or null
   * @param unique whether the columns are also made unique; if not, the declaration only
   *     lower-cases them and adds no key. A unique index that covers a lower-cased column
   *     (existing, or added by a step before or after) is still checked, under this declaration's
   *     fix column and validator, and refused when it has none
   */
  record Key(
      String table,
      List<String> columns,
      List<String> lowercase,
      String fix,
      String validator,
      String describe,
      boolean unique) {

    Key {
      columns = List.copyOf(columns);
      lowercase = List.copyOf(lowercase);
      if (unique ? fix == null || validator == null : (fix == null) != (validator == null)) {
        throw new IllegalArgumentException(
            "A fix column and a validator go together, and a unique key of " + table + " has both");
      }
      List<String> identifiers = new ArrayList<>(columns);
      identifiers.add(table);
      for (String identifier : identifiers) {
        if (!IDENTIFIER.matcher(identifier).matches()) {
          throw new IllegalArgumentException("Not a plain identifier: " + identifier);
        }
      }
      if (columns.isEmpty()
          || !columns.containsAll(lowercase)
          || (fix != null && !columns.contains(fix))
          || (!unique && !lowercase.equals(columns))) {
        throw new IllegalArgumentException(
            "The lowercase and fix columns must be key columns of " + table + ": " + columns);
      }
    }

    /**
     * Refuses a key whose constraint name PostgreSQL would cut. Only a key that a Java step creates
     * has to pass: a key that stands for an existing index, or that a SQL step declares (it names
     * its own index), never has its name used.
     */
    void requireNameThatFits() {
      String name = constraintName();
      if (name.length() > MAX_CONSTRAINT_NAME) {
        throw new IllegalArgumentException(
            "The constraint name " + name + " is over " + MAX_CONSTRAINT_NAME + " characters");
      }
    }

    /** A unique key, as most declarations are. */
    Key(
        String table,
        List<String> columns,
        List<String> lowercase,
        String fix,
        String validator,
        String describe) {
      this(table, columns, lowercase, fix, validator, describe, true);
    }

    /** A declaration that only lower-cases {@code columns}, with no key. */
    static Key lowercaseOnly(String table, String... columns) {
      return new Key(
          table, List.of(columns), List.of(columns), null, null, null, /* unique= */ false);
    }

    /** This key with {@code lowercase} as its lower-cased columns. */
    Key lowercasing(List<String> lowercase) {
      return new Key(table, columns, lowercase, fix, validator, describe, unique);
    }

    /** This key with {@code fix} as the column that is changed, for checking a value of it. */
    Key fixing(String fix) {
      return new Key(table, columns, lowercase, fix, validator, describe, unique);
    }

    /** The constraint's name; PostgreSQL and H2 share constraint names across tables. */
    String constraintName() {
      return constraintName(table, columns);
    }

    private static String constraintName(String table, List<String> columns) {
      return table + "_" + String.join("_", columns) + "_key";
    }

    boolean isLowercased(String column) {
      return lowercase.contains(column);
    }

    /** The key as the operator reads it: {@code table (a, b)}. */
    String label() {
      return table + " (" + String.join(", ", columns) + ")";
    }
  }

  private final List<Key> keys;

  UniqueKeyMigration(Key... keys) {
    this.keys = List.of(keys);
    uniqueKeys().forEach(Key::requireNameThatFits);
  }

  List<Key> keys() {
    return keys;
  }

  /** The keys that the step adds: those that are unique. */
  List<Key> uniqueKeys() {
    return keys.stream().filter(Key::unique).toList();
  }

  /**
   * Only what the step does: each key's table, columns, lowercased columns and whether it is
   * unique.
   */
  @Override
  public Integer getChecksum() {
    return Objects.hash(
        keys.stream()
            .map(k -> Objects.hash(k.table(), k.columns(), k.lowercase(), k.unique()))
            .toList());
  }

  @Override
  public void migrate(Context context) throws SQLException {
    Connection connection = context.getConnection();
    for (Key key : keys) {
      lowercase(connection, key);
      if (key.unique()) {
        try (Statement statement = connection.createStatement()) {
          statement.execute(alter(key));
        }
      }
    }
  }

  /** The statements that the step sends as they are: the keys as {@code ALTER TABLE}. */
  List<String> statements() {
    return uniqueKeys().stream().map(UniqueKeyMigration::alter).toList();
  }

  /** The key as {@code ALTER TABLE}, the only form of a unique key that steps send. */
  static String alter(Key key) {
    return "ALTER TABLE %s ADD CONSTRAINT %s UNIQUE (%s)"
        .formatted(key.table(), key.constraintName(), String.join(", ", key.columns()));
  }

  /**
   * The one lower-casing of a name or an email: the server's own function, and the one the steps
   * and the checks use, so that all agree on what two values that differ only in case are.
   * Locale.ROOT keeps a Turkish default locale from turning {@code I} into a dotless {@code ı}; it
   * lower-cases non-ASCII letters too ({@code JOSÉ} to {@code josé}).
   */
  public static String lowercase(String value) {
    return value == null ? null : value.toLowerCase(Locale.ROOT);
  }

  /**
   * A dotted name ({@code catalog.schema.table}) with each part lowercased on its own, as the steps
   * lowercased each stored name. Lowercasing the whole string differs for a capital sigma that ends
   * a part: alone it becomes {@code ς}, but before a {@code .} and a letter it becomes {@code σ}.
   */
  public static String lowercaseFullName(String value) {
    if (value == null) {
      return null;
    }
    return Arrays.stream(value.split("\\.", -1))
        .map(UniqueKeyMigration::lowercase)
        .collect(Collectors.joining("."));
  }

  /**
   * The lower-cased {@code value} of {@code table.column}: part by part for a column that holds a
   * full name, as {@link #lowercase} otherwise. Every step, check and repair that lower-cases a
   * column goes through here, so that all agree on what two values that differ only in case are.
   */
  static String lowercase(String table, String column, String value) {
    return FULL_NAME_COLUMNS.contains(table + "." + column)
        ? lowercaseFullName(value)
        : lowercase(value);
  }

  /**
   * Lower-cases the key's lowercased columns in Java, writing back the rows that change by primary
   * key. The database's own {@code LOWER} differs between databases and follows the locale.
   */
  private static void lowercase(Connection connection, Key key) throws SQLException {
    if (key.lowercase().isEmpty()) {
      return;
    }
    // A lower-cased value can be longer than the one stored ("İ" becomes two characters). Without a
    // strict mode MySQL would cut it, and the step would still be recorded as applied.
    String sqlMode = strictSessionSqlMode(connection, DatabaseKind.of(connection));
    Exception failure = null;
    try {
      lowercaseRows(connection, key);
    } catch (SQLException | RuntimeException e) {
      failure = e;
      throw e;
    } finally {
      try {
        restoreSessionSqlMode(connection, sqlMode);
      } catch (SQLException | RuntimeException restoreFailure) {
        if (failure == null) {
          throw restoreFailure;
        }
        // The lower-casing's own failure is the one to report.
        failure.addSuppressed(restoreFailure);
      }
    }
  }

  /**
   * On MySQL, which cuts a too long value silently unless the session is strict, makes the session
   * strict and returns the mode it had, for {@link #restoreSessionSqlMode}. Null, and nothing
   * changed, on the databases that have no such mode.
   */
  static String strictSessionSqlMode(Connection connection, DatabaseKind kind) throws SQLException {
    if (kind != DatabaseKind.MYSQL) {
      return null;
    }
    // Prepared, like the restore: a step's only plain SQL is its ALTER TABLEs.
    String sqlMode;
    try (PreparedStatement read = connection.prepareStatement("SELECT @@SESSION.sql_mode");
        ResultSet rs = read.executeQuery()) {
      rs.next();
      sqlMode = rs.getString(1);
    }
    try (PreparedStatement strict =
        connection.prepareStatement(
            "SET SESSION sql_mode = CONCAT(@@SESSION.sql_mode, ',STRICT_ALL_TABLES')")) {
      strict.execute();
    }
    return sqlMode;
  }

  /** Puts back the mode that {@link #strictSessionSqlMode} returned, where it returned one. */
  static void restoreSessionSqlMode(Connection connection, String sqlMode) throws SQLException {
    if (sqlMode == null) {
      return;
    }
    try (PreparedStatement restore = connection.prepareStatement("SET SESSION sql_mode = ?")) {
      restore.setString(1, sqlMode);
      restore.execute();
    }
  }

  private static void lowercaseRows(Connection connection, Key key) throws SQLException {
    List<String> pk = SchemaSnapshot.primaryKeyOf(connection, key.table());
    if (pk.size() != 1) {
      throw new IllegalStateException(
          "The table " + key.table() + " has no single-column primary key to lower-case rows by.");
    }
    String columns = String.join(", ", key.lowercase());
    String select =
        "SELECT %s, %s FROM %s %%s ORDER BY %s LIMIT %d"
            .formatted(pk.get(0), columns, key.table(), pk.get(0), PAGE_SIZE);
    String set = key.lowercase().stream().map(c -> c + " = ?").collect(Collectors.joining(", "));
    try (PreparedStatement update =
        connection.prepareStatement(
            "UPDATE %s SET %s WHERE %s = ?".formatted(key.table(), set, pk.get(0)))) {
      // Page by primary key, and write each page's changes before reading the next.
      Object last = null;
      int rows;
      do {
        rows = 0;
        String where = last == null ? "" : "WHERE " + pk.get(0) + " > ?";
        try (PreparedStatement page = connection.prepareStatement(select.formatted(where))) {
          if (last != null) {
            UniqueKeys.bindId(page, 1, last);
          }
          try (ResultSet rs = page.executeQuery()) {
            while (rs.next()) {
              rows++;
              last = rs.getObject(1);
              addIfChanged(update, key, rs);
            }
          }
        }
        update.executeBatch();
      } while (rows == PAGE_SIZE);
    }
  }

  /** Adds the update of the row {@code rs} is on to {@code update}, when a column changes. */
  private static void addIfChanged(PreparedStatement update, Key key, ResultSet rs)
      throws SQLException {
    boolean changed = false;
    int count = key.lowercase().size();
    for (int i = 0; i < count; i++) {
      String value = rs.getString(i + 2);
      String lowered = lowercase(key.table(), key.lowercase().get(i), value);
      changed |= !Objects.equals(value, lowered);
      update.setString(i + 1, lowered);
    }
    if (changed) {
      UniqueKeys.bindId(update, count + 1, rs.getObject(1));
      update.addBatch();
    }
  }
}
