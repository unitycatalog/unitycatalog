package io.unitycatalog.server.migrate;

import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.migrate.UniqueKeyMigration.Key;
import io.unitycatalog.server.migrate.UniqueKeys.Row;
import io.unitycatalog.server.migrate.UniqueKeys.Target;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.sql.DataSource;

/**
 * {@code bin/start-uc-server --fix-duplicates}: walks the groups of rows that break a pending
 * unique key, one group at a time, and renames the row the operator picks. It changes one row's fix
 * column per update, to a value its validator accepts and that no other row of the group's key
 * holds. The caller holds the run lock.
 */
final class DuplicateFixer {

  private final DataSource dataSource;
  private final DatabaseKind kind;
  private final BufferedReader in;
  private final PrintStream out;

  DuplicateFixer(DataSource dataSource, DatabaseKind kind, BufferedReader in, PrintStream out) {
    this.dataSource = dataSource;
    this.kind = kind;
    this.in = in;
    this.out = out;
  }

  private record Group(Target target, List<Row> rows) {}

  /** Walks the groups of {@code targets}; returns how many groups it left unfixed. */
  int run(List<Target> targets) {
    List<Group> groups = new ArrayList<>();
    try (Connection connection = dataSource.getConnection()) {
      for (Target target : targets) {
        groups.addAll(groupsOf(connection, target));
      }
      int skipped = 0;
      for (int i = 0; i < groups.size(); i++) {
        Group group = groups.get(i);
        if (group.target() != groups.get(0).target()) {
          // An earlier key's renames may have fixed this group, or changed its rows.
          group = current(connection, group);
        }
        if (group != null && !fixGroup(connection, group, i + 1, groups.size())) {
          skipped++;
        }
      }
      return skipped;
    } catch (SQLException e) {
      throw new IllegalStateException("Could not fix the duplicates: " + e.getMessage(), e);
    }
  }

  /** The group that now holds the rows of {@code group}, or null when it has no duplicates left. */
  private Group current(Connection connection, Group group) throws SQLException {
    Set<String> ids = group.rows().stream().map(row -> show(row.id())).collect(Collectors.toSet());
    return groupsOf(connection, group.target()).stream()
        .filter(each -> each.rows().stream().anyMatch(row -> ids.contains(show(row.id()))))
        .findFirst()
        .orElse(null);
  }

  private List<Group> groupsOf(Connection connection, Target target) throws SQLException {
    List<Group> groups = new ArrayList<>();
    for (List<Row> rows : UniqueKeys.groups(connection, target)) {
      groups.add(new Group(target, rows));
    }
    return groups;
  }

  /** Returns whether the group has no duplicates left. */
  private boolean fixGroup(Connection connection, Group group, int number, int total)
      throws SQLException {
    Key key = group.target().key();
    List<Row> rows = new ArrayList<>(group.rows());
    out.println("Group " + number + " of " + total + ": " + describe(connection, group, rows));
    while (rows.size() > 1) {
      out.print("Change " + key.fix() + " of which row (1-" + rows.size() + "), or s to skip: ");
      String answer = readLine();
      if (answer.equals("s")) {
        return false;
      }
      int picked = pick(answer, rows.size());
      if (picked == 0) {
        out.println("Enter a number from 1 to " + rows.size() + ", or s.");
        continue;
      }
      Row row = rows.get(picked - 1);
      update(connection, group.target(), row, newValue(connection, group.target(), row));
      rows.remove(row);
      if (rows.size() > 1) {
        out.println(describe(connection, group, rows));
      }
    }
    return true;
  }

  /**
   * The row number {@code answer} names in a group of {@code size} rows, or 0 when it is not a
   * number from 1 to {@code size}: also for digits too many to fit an int.
   */
  private static int pick(String answer, int size) {
    try {
      int picked = Integer.parseInt(answer);
      return picked >= 1 && picked <= size ? picked : 0;
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  /** Asks for a new value until it is valid and free. */
  private String newValue(Connection connection, Target target, Row row) throws SQLException {
    Key key = target.key();
    while (true) {
      out.print("New " + key.fix() + ": ");
      String value = readLine();
      String problem = UniqueKeys.validate(key.validator(), value);
      if (problem != null) {
        out.println("Not valid: " + problem);
        continue;
      }
      // The stored value of a lower-cased column is the lower-case one.
      String stored = key.isLowercased(key.fix()) ? UniqueKeyMigration.lowercase(value) : value;
      if (UniqueKeys.isTaken(connection, target, row.id(), stored)) {
        out.println(stored + " is taken: another row of " + key.label() + " has it.");
        continue;
      }
      return stored;
    }
  }

  /**
   * Sets the row's fix column and requires that exactly that row changed to exactly that value, in
   * one transaction: any mismatch or error rolls the update back.
   */
  private void update(Connection connection, Target target, Row row, String value)
      throws SQLException {
    Key key = target.key();
    String pk = target.primaryKey().get(0);
    String sqlMode = null;
    boolean autoCommit = connection.getAutoCommit();
    Exception failure = null;
    connection.setAutoCommit(false);
    try (Statement statement = connection.createStatement()) {
      if (kind == DatabaseKind.MYSQL) {
        // Without a strict mode MySQL cuts a too long value silently.
        try (ResultSet rs = statement.executeQuery("SELECT @@SESSION.sql_mode")) {
          rs.next();
          sqlMode = rs.getString(1);
        }
        statement.execute(
            "SET SESSION sql_mode = CONCAT(@@SESSION.sql_mode, ',STRICT_ALL_TABLES')");
      }
      try (PreparedStatement update =
          connection.prepareStatement(
              "UPDATE %s SET %s = ? WHERE %s = ?".formatted(key.table(), key.fix(), pk))) {
        update.setString(1, value);
        UniqueKeys.bindId(update, 2, row.id());
        if (update.executeUpdate() != 1) {
          throw new IllegalStateException(
              "The update of " + key.label() + " did not change exactly one row.");
        }
      }
      try (PreparedStatement read =
          connection.prepareStatement(
              "SELECT %s FROM %s WHERE %s = ?".formatted(key.fix(), key.table(), pk))) {
        UniqueKeys.bindId(read, 1, row.id());
        try (ResultSet rs = read.executeQuery()) {
          if (!rs.next() || !value.equals(rs.getString(1))) {
            throw new IllegalStateException(
                "The database stored " + key.fix() + " differently from " + value + ".");
          }
        }
      }
      connection.commit();
    } catch (SQLException | RuntimeException e) {
      try {
        connection.rollback();
      } catch (SQLException rollback) {
        e.addSuppressed(rollback);
      }
      failure = e;
      throw e;
    } finally {
      try {
        restore(connection, sqlMode, autoCommit);
      } catch (SQLException | RuntimeException restoreFailure) {
        if (failure == null) {
          throw restoreFailure;
        }
        // The update's own failure is the one to report.
        failure.addSuppressed(restoreFailure);
      }
    }
  }

  /** Puts back the session's SQL mode, where {@code update} changed it, and its auto-commit. */
  private static void restore(Connection connection, String sqlMode, boolean autoCommit)
      throws SQLException {
    try {
      if (sqlMode != null) {
        try (PreparedStatement restore = connection.prepareStatement("SET SESSION sql_mode = ?")) {
          restore.setString(1, sqlMode);
          restore.execute();
        }
      }
    } finally {
      connection.setAutoCommit(autoCommit);
    }
  }

  /**
   * The group's label, then each row of {@code rows}. With a describe query the label is its first
   * column and a row shows the other columns; otherwise the label is the key and a row shows its
   * primary key and fix column. Empty values are left out.
   */
  private String describe(Connection connection, Group group, List<Row> rows) throws SQLException {
    Key key = group.target().key();
    StringBuilder text = new StringBuilder();
    String label = key.label();
    for (int i = 0; i < rows.size(); i++) {
      Row row = rows.get(i);
      StringBuilder line = new StringBuilder("  " + (i + 1) + "  ");
      if (key.describe() == null) {
        line.append("id ").append(show(row.id())).append("  ").append(key.fix());
        line.append(' ').append(row.fixValue());
      } else {
        try (PreparedStatement statement = connection.prepareStatement(key.describe())) {
          UniqueKeys.bindId(statement, 1, row.id());
          try (ResultSet rs = statement.executeQuery()) {
            if (rs.next()) {
              ResultSetMetaData columns = rs.getMetaData();
              label = show(rs.getObject(1));
              for (int c = 2; c <= columns.getColumnCount(); c++) {
                Object value = rs.getObject(c);
                if (value != null && !show(value).isEmpty()) {
                  line.append(columns.getColumnLabel(c))
                      .append(' ')
                      .append(show(value))
                      .append("  ");
                }
              }
            }
          }
        }
      }
      text.append('\n').append(line.toString().stripTrailing());
    }
    return label + text;
  }

  /** MySQL returns binary ids as bytes. */
  private static String show(Object value) {
    return value instanceof byte[] bytes ? HexFormat.of().formatHex(bytes) : String.valueOf(value);
  }

  private String readLine() {
    try {
      String line = in.readLine();
      if (line == null) {
        throw new IllegalStateException(
            "The input ended before every group was fixed or skipped. Renames already made are"
                + " kept.");
      }
      return line.trim();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
