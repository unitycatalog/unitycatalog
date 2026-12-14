package io.unitycatalog.server.migrate;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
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
abstract class UniqueKeyMigration extends BaseJavaMigration {

  /** Identifiers come from code and are emitted unquoted, so only plain ones are accepted. */
  private static final Pattern IDENTIFIER = Pattern.compile("[a-z][a-z0-9_]*");

  /** PostgreSQL cuts a longer identifier (MySQL allows 64), and would then name it wrongly. */
  private static final int MAX_CONSTRAINT_NAME = 63;

  /** How many rows one batch of the lower-casing UPDATE holds. */
  private static final int BATCH_SIZE = 1000;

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
   * @param unique whether the columns are also made unique. Without it the declaration only
   *     lower-cases its columns and adds no key, so it has no check of its own. Lower-casing can
   *     still make rows collide in a unique index that covers a lower-cased column (one that
   *     exists, or one a step adds before or after), and those are checked and repaired by this
   *     declaration's fix column and validator, which {@link #fixing} sets; without them such an
   *     index is refused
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
      String name = constraintName(table, columns);
      if (unique && name.length() > MAX_CONSTRAINT_NAME) {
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

    /** This declaration with its fix column and validator, which a lowercase-only one may need. */
    Key fixing(String fix, String validator) {
      return new Key(table, columns, lowercase, fix, validator, describe, unique);
    }

    /** This key with {@code lowercase} as its lower-cased columns. */
    Key lowercasing(List<String> lowercase) {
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
   * lower-cases non-ASCII letters too ({@code JOSÉ} to {@code josé}), as Databricks Unity Catalog
   * does.
   */
  static String lowercase(String value) {
    return value == null ? null : value.toLowerCase(Locale.ROOT);
  }

  /**
   * Lower-cases the key's lowercased columns in Java, writing back the rows that change by primary
   * key. The database's own {@code LOWER} differs between databases and follows the locale.
   */
  private static void lowercase(Connection connection, Key key) throws SQLException {
    if (key.lowercase().isEmpty()) {
      return;
    }
    List<String> pk = SchemaSnapshot.primaryKeyOf(connection, key.table());
    if (pk.size() != 1) {
      throw new IllegalStateException(
          "The table " + key.table() + " has no single-column primary key to lower-case rows by.");
    }
    List<Object> ids = new ArrayList<>();
    List<List<String>> lowered = new ArrayList<>();
    try (PreparedStatement select =
            connection.prepareStatement(
                "SELECT %s, %s FROM %s"
                    .formatted(pk.get(0), String.join(", ", key.lowercase()), key.table()));
        ResultSet rs = select.executeQuery()) {
      while (rs.next()) {
        boolean changed = false;
        List<String> values = new ArrayList<>();
        for (int i = 0; i < key.lowercase().size(); i++) {
          String value = rs.getString(i + 2);
          values.add(lowercase(value));
          changed |= !Objects.equals(value, values.get(i));
        }
        if (changed) {
          ids.add(rs.getObject(1));
          lowered.add(values);
        }
      }
    }
    String set = key.lowercase().stream().map(c -> c + " = ?").collect(Collectors.joining(", "));
    try (PreparedStatement update =
        connection.prepareStatement(
            "UPDATE %s SET %s WHERE %s = ?".formatted(key.table(), set, pk.get(0)))) {
      for (int row = 0; row < ids.size(); row++) {
        for (int i = 0; i < key.lowercase().size(); i++) {
          update.setString(i + 1, lowered.get(row).get(i));
        }
        UniqueKeys.bindId(update, key.lowercase().size() + 1, ids.get(row));
        update.addBatch();
        if ((row + 1) % BATCH_SIZE == 0) {
          update.executeBatch();
        }
      }
      update.executeBatch();
    }
  }
}
