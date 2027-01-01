package io.unitycatalog.server.migrate;

import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.migrate.UniqueKeyMigration.Key;
import io.unitycatalog.server.migrate.UniqueKeys.Reference;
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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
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
  private final ConsoleTable style;

  DuplicateFixer(
      DataSource dataSource,
      DatabaseKind kind,
      BufferedReader in,
      PrintStream out,
      ConsoleTable style) {
    this.dataSource = dataSource;
    this.kind = kind;
    this.in = in;
    this.out = out;
    this.style = style;
  }

  private record Group(Target target, List<Row> rows) {}

  /**
   * Walks the groups of the {@code walk} keys; returns how many groups it left unfixed. A new value
   * is checked against every key of {@code pending}, not only the keys that are broken.
   */
  int run(List<Target> walk, List<Target> pending) {
    try (Connection connection = dataSource.getConnection()) {
      // The pool's connections may start with auto-commit off, and the reads would then keep a
      // transaction open while the fixer waits for the operator. Each update is its own
      // transaction.
      boolean autoCommit = connection.getAutoCommit();
      connection.setAutoCommit(true);
      try {
        return walk(connection, walk, pending);
      } finally {
        // Discards a connection it cannot restore, which covers one that an update discarded.
        SchemaMigrator.RunLock.restoreAutoCommit(dataSource, connection, autoCommit);
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Could not fix the duplicates: " + e.getMessage(), e);
    }
  }

  private int walk(Connection connection, List<Target> walk, List<Target> pending)
      throws SQLException {
    List<Group> groups = new ArrayList<>();
    for (Target target : walk) {
      groups.addAll(groupsOf(connection, target));
    }
    int skipped = 0;
    for (int i = 0; i < groups.size(); i++) {
      Group group = groups.get(i);
      if (group.target() != groups.get(0).target()) {
        // An earlier key's renames may have fixed this group, or changed its rows.
        group = current(connection, group);
      }
      if (group != null && !fixGroup(connection, group, i + 1, groups.size(), pending)) {
        skipped++;
      }
    }
    return skipped;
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
  private boolean fixGroup(
      Connection connection, Group group, int number, int total, List<Target> pending)
      throws SQLException {
    Key key = group.target().key();
    List<Row> rows = new ArrayList<>(group.rows());
    // The numbers of the rows that still share a key value, as shown.
    List<Integer> open = new ArrayList<>();
    for (int i = 1; i <= rows.size(); i++) {
      open.add(i);
    }
    View view = view(connection, key, rows);
    if (number > 1) {
      out.println();
    }
    out.println(
        "Group "
            + number
            + " of "
            + total
            + style.dim(
                " "
                    + style.dot()
                    + " "
                    + key.label()
                    + (view.label() == null ? "" : " " + style.dot() + " " + view.label())));
    out.println();
    out.print(view.table());
    out.println();
    while (open.size() > 1) {
      String range = range(open);
      out.print("Change " + key.fix() + " of which row (" + range + "), or s to skip: ");
      String answer = readLine();
      if (answer.equals("s")) {
        out.println();
        out.println("  Group " + number + " skipped: left as it is.");
        return false;
      }
      int picked = pick(answer, open);
      if (picked == 0) {
        out.println(
            "  "
                + style.error()
                + (open.size() == rows.size()
                    ? " Enter a number from 1 to " + rows.size() + ", or s."
                    : " Enter one of " + range + ", or s."));
        out.println();
        continue;
      }
      Row row = rows.get(picked - 1);
      warnDependentViews(connection, key, row);
      NewValue value = newValue(connection, group.target(), row, pending);
      if (value == null) {
        // The operator declined the rename: pick a row again, or skip the group.
        out.println();
        continue;
      }
      rows.set(picked - 1, new Row(row.id(), value.stored()));
      open.remove(Integer.valueOf(picked));
      String id = ids(rows).get(picked - 1);
      out.println(
          "  "
              + style.ok()
              + " Renamed row "
              + picked
              + " (id "
              + id
              + "): "
              + row.fixValue()
              + " "
              + style.arrow()
              + " "
              + value.stored());
      if (!value.stored().equals(value.typed())) {
        out.println("    (stored lowercase: this key lowercases " + key.fix() + ")");
      }
      out.println();
      out.print(view(connection, key, rows).table());
      out.println();
    }
    out.println("  " + style.ok() + " Group " + number + " has no duplicates left.");
    return true;
  }

  /** The numbers as {@code 1-3} when they run on, else {@code 1, 3}. */
  private static String range(List<Integer> open) {
    int first = open.get(0);
    int last = open.get(open.size() - 1);
    return last - first + 1 == open.size()
        ? first + "-" + last
        : open.stream().map(String::valueOf).collect(Collectors.joining(", "));
  }

  /**
   * The row number {@code answer} names among {@code open}, or 0 when it is not one of them: also
   * for digits too many to fit an int.
   */
  private static int pick(String answer, List<Integer> open) {
    try {
      int picked = Integer.parseInt(answer);
      return open.contains(picked) ? picked : 0;
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  /** What the operator typed, and the value the column stores for it. */
  private record NewValue(String typed, String stored) {}

  /**
   * Asks for a new value until it is valid, free in the group's key and in every other pending key
   * of the table that covers the fix column (a rename could break such a key, whose groups this run
   * does not walk again), and stored. Null when the operator declines the rows it would move.
   */
  private NewValue newValue(Connection connection, Target target, Row row, List<Target> pending)
      throws SQLException {
    Key key = target.key();
    while (true) {
      out.println();
      out.print("New " + key.fix() + ": ");
      String value = readLine();
      String problem = UniqueKeys.validate(key.validator(), value);
      if (problem != null) {
        out.println("  " + style.error() + " Not valid: " + problem);
        continue;
      }
      // The stored value of a lower-cased column is the lower-case one.
      String stored =
          key.isLowercased(key.fix())
              ? UniqueKeyMigration.lowercase(key.table(), key.fix(), value)
              : value;
      // Lower-casing can lengthen the value past the column, so the stored value is validated too.
      problem = stored.equals(value) ? null : UniqueKeys.validate(key.validator(), stored);
      if (problem != null) {
        out.println("  " + style.error() + " Not valid: " + problem);
        continue;
      }
      if (UniqueKeys.isTaken(connection, target, row.id(), stored)) {
        out.println("  " + style.error() + " " + stored + " is taken in this group's key");
        continue;
      }
      Key takenIn = takenInAnotherKey(connection, target, row, pending, stored);
      if (takenIn != null) {
        out.println("  " + style.error() + " " + stored + " is taken in key " + takenIn.label());
        continue;
      }
      if (!confirmCarryOver(connection, target, row, stored)) {
        out.println("  " + style.dot() + " Not renamed.");
        return null;
      }
      try {
        update(connection, target, row, stored);
      } catch (SQLException e) {
        if (!isUniqueViolation(e)) {
          throw e;
        }
        // A unique constraint that no pending key knows; the update was rolled back.
        out.println(
            "  " + style.error() + " " + stored + " breaks a unique constraint: " + e.getMessage());
        continue;
      }
      return new NewValue(value, stored);
    }
  }

  /** PostgreSQL and H2 report 23505, MySQL 1062 (state 23000, shared with foreign keys). */
  private static boolean isUniqueViolation(SQLException e) {
    return "23505".equals(e.getSQLState()) || e.getErrorCode() == 1062;
  }

  /** The first other pending key that {@code value} would break for {@code row}, or null. */
  private static Key takenInAnotherKey(
      Connection connection, Target target, Row row, List<Target> pending, String value)
      throws SQLException {
    Key key = target.key();
    for (Target other : pending) {
      Key otherKey = other.key();
      if (other != target
          && otherKey.table().equals(key.table())
          && otherKey.columns().contains(key.fix())
          && UniqueKeys.isTaken(connection, other, row.id(), value, key.fix())) {
        return otherKey;
      }
    }
    return null;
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
    boolean discard = false;
    Exception failure = null;
    connection.setAutoCommit(false);
    try {
      // Without a strict mode MySQL cuts a too long value silently.
      sqlMode = UniqueKeyMigration.strictSessionSqlMode(connection, kind);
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
      carryOver(connection, target, row, value);
      connection.commit();
    } catch (SQLException | RuntimeException e) {
      failure = e;
      try {
        connection.rollback();
      } catch (SQLException rollback) {
        // The open transaction would be committed by restoring the auto-commit below, so the
        // connection is discarded instead of returned to the pool. A new failure is thrown, not the
        // original, which may be a unique violation that newValue answers by asking again, on a
        // connection that is gone.
        discard = true;
        SchemaMigrator.RunLock.closeUnderlying(dataSource, connection);
        SQLException discarded =
            new SQLException(
                "The rollback failed, so the connection was discarded; the update failed with: "
                    + e.getMessage(),
                e);
        discarded.addSuppressed(rollback);
        throw discarded;
      }
      throw e;
    } finally {
      try {
        if (!discard) {
          restore(connection, sqlMode, autoCommit);
        }
      } catch (SQLException | RuntimeException restoreFailure) {
        if (failure == null) {
          throw restoreFailure;
        }
        // The update's own failure is the one to report.
        failure.addSuppressed(restoreFailure);
      }
    }
  }

  /** How many dependent views a warning lists before it counts the rest. */
  private static final int DEPENDENT_VIEWS = 20;

  /**
   * Before a row of a table, view, function, schema or catalog is renamed, lists the views whose
   * recorded dependencies name it by its current name. A view is stored as its SQL text, which
   * names objects, so after the upgrade those names mean the object that keeps the name; the fixer
   * can't rewrite SQL, so it tells the operator to recreate the views. A schema or catalog match
   * also covers views that named objects in it without qualifying them, since dependencies are
   * recorded with their full names (the Spark connector qualifies a view's names with the catalog
   * and schema it was created in). It only prints: the operator answers the same questions.
   */
  private void warnDependentViews(Connection connection, Key key, Row row) throws SQLException {
    String names;
    String match;
    // The dependency columns that the match compares, in the order of the row's names.
    String dependency;
    switch (key.table()) {
      case "uc_tables", "uc_functions" -> {
        names =
            "SELECT c.name, s.name, t.name FROM %s t JOIN uc_schemas s ON s.id = t.schema_id"
                    .formatted(key.table())
                + " JOIN uc_catalogs c ON c.id = s.catalog_id WHERE t.id = ?";
        dependency = "d.dependency_catalog, d.dependency_schema, d.dependency_name";
        match =
            "d.dependency_catalog = ? AND d.dependency_schema = ? AND d.dependency_name = ?"
                + " AND d.dependency_type = '"
                + (key.table().equals("uc_tables") ? "TABLE" : "FUNCTION")
                + "'";
      }
      case "uc_schemas" -> {
        names =
            "SELECT c.name, s.name FROM uc_schemas s JOIN uc_catalogs c ON c.id = s.catalog_id"
                + " WHERE s.id = ?";
        dependency = "d.dependency_catalog, d.dependency_schema";
        match = "d.dependency_catalog = ? AND d.dependency_schema = ?";
      }
      case "uc_catalogs" -> {
        names = "SELECT c.name FROM uc_catalogs c WHERE c.id = ?";
        dependency = "d.dependency_catalog";
        match = "d.dependency_catalog = ?";
      }
      default -> {
        return;
      }
    }
    List<String> current = new ArrayList<>();
    try (PreparedStatement read = connection.prepareStatement(names)) {
      UniqueKeys.bindId(read, 1, row.id());
      try (ResultSet rs = read.executeQuery()) {
        if (!rs.next()) {
          return;
        }
        for (int c = 1; c <= rs.getMetaData().getColumnCount(); c++) {
          current.add(rs.getString(c));
        }
      }
    }
    // The SQL only narrows the candidates: on a MySQL database with a case-insensitive default
    // collation `=` also matches the row that keeps the name in another case, so the dependency
    // components are compared exactly here, and the views are collected once each.
    Set<String> views = new LinkedHashSet<>();
    try (PreparedStatement select =
        connection.prepareStatement(
            "SELECT c.name, s.name, v.name, "
                + dependency
                + " FROM uc_dependencies d"
                + " JOIN uc_tables v ON v.id = d.dependent_id"
                + " JOIN uc_schemas s ON s.id = v.schema_id"
                + " JOIN uc_catalogs c ON c.id = s.catalog_id WHERE "
                + match
                + " ORDER BY c.name, s.name, v.name")) {
      for (int i = 0; i < current.size(); i++) {
        select.setString(i + 1, current.get(i));
      }
      try (ResultSet rs = select.executeQuery()) {
        while (rs.next()) {
          boolean exact = true;
          for (int i = 0; i < current.size(); i++) {
            exact &= current.get(i).equals(rs.getString(4 + i));
          }
          if (exact) {
            views.add(rs.getString(1) + "." + rs.getString(2) + "." + rs.getString(3));
          }
        }
      }
    }
    if (views.isEmpty()) {
      return;
    }
    List<List<String>> cells = new ArrayList<>();
    for (String view : views.stream().limit(DEPENDENT_VIEWS).toList()) {
      cells.add(List.of(view));
    }
    if (views.size() > DEPENDENT_VIEWS) {
      cells.add(List.of("... and " + (views.size() - DEPENDENT_VIEWS) + " more"));
    }
    out.println();
    out.println(
        "  "
            + style.bullet()
            + " These views name "
            + String.join(".", current)
            + ". After the upgrade that name means the row that keeps it, so recreate them with the"
            + " new name:");
    out.print(style.table(List.of("view"), cells, List.of()));
    out.println();
  }

  /** How many rows a rename's preview lists per table before it counts the rest. */
  private static final int PREVIEW_ROWS = 20;

  /** A row of a rename's preview: its id and label, and the columns that move. */
  private record Moved(String id, String label, List<String> columns) {}

  /** A row that names the renamed user: its id as the database returns it, and its label. */
  private record Named(Object id, String label) {}

  /**
   * Shows the rows whose owner, created_by or updated_by a rename moves to {@code value}, one table
   * per table, and asks the operator to confirm. It runs outside a transaction, so it never waits
   * for the operator with one open: the servers are stopped and the run lock is held, so the rows
   * can't change before the update. True when nothing moves or the operator confirms.
   */
  private boolean confirmCarryOver(Connection connection, Target target, Row row, String value)
      throws SQLException {
    // Keyed by id: neither a name nor a version is unique across its table.
    Map<String, Map<String, Moved>> moved = new LinkedHashMap<>();
    for (Reference reference : carried(connection, target, row, /* announce= */ true)) {
      for (Named named : named(connection, reference, row.fixValue())) {
        String id = show(named.id());
        moved
            .computeIfAbsent(reference.table(), t -> new LinkedHashMap<>())
            .computeIfAbsent(id, i -> new Moved(i, named.label(), new ArrayList<>()))
            .columns()
            .add(reference.column());
      }
    }
    if (moved.isEmpty()) {
      return true;
    }
    out.println();
    out.println("The rename moves " + row.fixValue() + " to " + value + " in these rows:");
    for (Map.Entry<String, Map<String, Moved>> table : moved.entrySet()) {
      List<Moved> rows = List.copyOf(table.getValue().values());
      List<List<String>> cells = new ArrayList<>();
      for (Moved each : rows.subList(0, Math.min(rows.size(), PREVIEW_ROWS))) {
        cells.add(List.of(each.id(), each.label(), String.join(", ", each.columns())));
      }
      if (rows.size() > PREVIEW_ROWS) {
        cells.add(List.of("", "... and " + (rows.size() - PREVIEW_ROWS) + " more", ""));
      }
      String label = new Reference(table.getKey(), "").label();
      out.println();
      out.println("  " + table.getKey());
      out.print(style.table(List.of("id", label, "moved"), cells, List.of()));
    }
    out.println();
    out.print("Rename and move these rows? [y/N]: ");
    return readLine().equalsIgnoreCase("y");
  }

  /**
   * The rows of {@code reference}'s table whose column is exactly {@code value}. The database's
   * equality only narrows the rows: the values are compared here, so a case-ignoring collation
   * can't match a row that holds the address in another case.
   */
  private static List<Named> named(Connection connection, Reference reference, String value)
      throws SQLException {
    List<Named> named = new ArrayList<>();
    try (PreparedStatement select =
        connection.prepareStatement(
            "SELECT id, %s, %s FROM %s WHERE %s = ? ORDER BY %s, id"
                .formatted(
                    reference.label(),
                    reference.column(),
                    reference.table(),
                    reference.column(),
                    reference.label()))) {
      select.setString(1, value);
      try (ResultSet rs = select.executeQuery()) {
        while (rs.next()) {
          if (value.equals(rs.getString(3))) {
            named.add(new Named(rs.getObject(1), String.valueOf(rs.getObject(2))));
          }
        }
      }
    }
    return named;
  }

  /**
   * Carries a rename over to the columns that hold the old value ({@link UniqueKeys#references}),
   * in the rename's transaction. Only the rows that {@link #named} finds change, each by id, so a
   * user who keeps the address in another case keeps their own rows.
   */
  private void carryOver(Connection connection, Target target, Row row, String value)
      throws SQLException {
    for (Reference reference : carried(connection, target, row, /* announce= */ false)) {
      try (PreparedStatement update =
          connection.prepareStatement(
              "UPDATE %s SET %s = ? WHERE id = ?"
                  .formatted(reference.table(), reference.column()))) {
        for (Named named : named(connection, reference, row.fixValue())) {
          update.setString(1, value);
          UniqueKeys.bindId(update, 2, named.id());
          update.addBatch();
        }
        update.executeBatch();
      }
    }
  }

  /**
   * The columns a rename of {@code row} carries over to, or none. When another row of the table has
   * the very same old value, the server could never tell the two apart, so every value that names
   * it already acted for both: it stays with the address while another row still has it, and the
   * operator is told when {@code announce} is set. The values are compared here, as in {@link
   * #named}, so a row that differs only in case is not such a row.
   */
  private List<Reference> carried(Connection connection, Target target, Row row, boolean announce)
      throws SQLException {
    Key key = target.key();
    List<Reference> references = UniqueKeys.references(key);
    String old = row.fixValue();
    if (references.isEmpty() || old == null) {
      return List.of();
    }
    boolean isShared = false;
    try (PreparedStatement shared =
        connection.prepareStatement(
            "SELECT %s FROM %s WHERE %s = ? AND %s <> ?"
                .formatted(key.fix(), key.table(), key.fix(), target.primaryKey().get(0)))) {
      shared.setString(1, old);
      UniqueKeys.bindId(shared, 2, row.id());
      try (ResultSet rs = shared.executeQuery()) {
        while (rs.next() && !isShared) {
          isShared = old.equals(rs.getString(1));
        }
      }
    }
    if (!isShared) {
      return references;
    }
    if (announce) {
      out.println(
          "  "
              + style.bullet()
              + " "
              + old
              + " is also the address of another user, so the owner, created_by and updated_by"
              + " values that name it stay with the address.");
    }
    return List.of();
  }

  /** Puts back the session's SQL mode, where {@code update} changed it, and its auto-commit. */
  private static void restore(Connection connection, String sqlMode, boolean autoCommit)
      throws SQLException {
    try {
      UniqueKeyMigration.restoreSessionSqlMode(connection, sqlMode);
    } finally {
      connection.setAutoCommit(autoCommit);
    }
  }

  /**
   * The group's table, and the first column of the describe query as its label, when there is one.
   */
  private record View(String label, String table) {}

  /**
   * The rows as a table: their number, id, the fix column, and then the describe query's columns
   * after its first, which is the group's label. Empty values are blank.
   */
  private View view(Connection connection, Key key, List<Row> rows) throws SQLException {
    List<String> ids = ids(rows);
    List<String> headers = new ArrayList<>(List.of("#", "id", key.fix()));
    List<List<String>> cells = new ArrayList<>();
    String label = null;
    boolean described = false;
    for (int i = 0; i < rows.size(); i++) {
      Row row = rows.get(i);
      List<String> cell =
          new ArrayList<>(
              List.of(
                  String.valueOf(i + 1), ids.get(i), row.fixValue() == null ? "" : row.fixValue()));
      if (key.describe() != null) {
        try (PreparedStatement statement = connection.prepareStatement(key.describe())) {
          UniqueKeys.bindId(statement, 1, row.id());
          try (ResultSet rs = statement.executeQuery()) {
            if (rs.next()) {
              ResultSetMetaData columns = rs.getMetaData();
              label = rs.getObject(1) == null ? label : show(rs.getObject(1));
              for (int c = 2; c <= columns.getColumnCount(); c++) {
                // H2 returns an unquoted alias in upper case.
                if (!described) {
                  headers.add(columns.getColumnLabel(c).toLowerCase(Locale.ROOT));
                }
                cell.add(rs.getObject(c) == null ? "" : show(rs.getObject(c)));
              }
              described = true;
            }
          }
        }
      }
      cells.add(cell);
    }
    // A row whose describe query returned nothing has blank cells.
    for (List<String> cell : cells) {
      while (cell.size() < headers.size()) {
        cell.add("");
      }
    }
    return new View(label, style.table(headers, cells, List.of()));
  }

  /**
   * The ids as shown: the first 8 characters of a hex or UUID key, or the whole value of a short
   * other one; the whole value of every row when two rows would show the same.
   */
  private static List<String> ids(List<Row> rows) {
    List<String> full = rows.stream().map(row -> show(row.id())).toList();
    List<String> shortened =
        full.stream()
            .map(
                id ->
                    id.length() > 8 && (HEX.matcher(id).matches() || id.length() > 12)
                        ? id.substring(0, 8)
                        : id)
            .toList();
    return new HashSet<>(shortened).size() == shortened.size() ? shortened : full;
  }

  private static final Pattern HEX = Pattern.compile("[0-9a-fA-F-]+");

  /** MySQL returns binary ids as bytes. */
  static String show(Object value) {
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
