package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.migrate.UniqueKeyMigration.Key;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Unique-key steps end to end, on the test-only steps of {@code db/test-steps/unique}: V1001 makes
 * a table, V1002 adds a key by SQL (the track's {@code unique-keys/V1002.properties} declares its
 * fix column), V1003 is a {@link UniqueKeyMigration} that lower-cases a column and keys it, and
 * V1004 creates a table with a key of its own, and V1005 only lower-cases a column. V1006 to V1009
 * work on a table of their own, {@code uc_unique_case}, to show that a lower-cased column is judged
 * by every unique index over it: V1006 creates it with a key, V1007 lower-cases columns that the
 * key covers, V1008 keys one of them, V1009 lower-cases a column for one key and covers it in the
 * next. Each key step has a fixture of rows that break it, {@code
 * db/unique-fixtures/<database>/V<step>.sql}. OpenSharing's track has V1001 and V1002 on its own
 * table, in the folders that end in {@code -opensharing}.
 */
class UniqueStepsTest {

  /** The declared step: a key on {@code (parent_id, tag)} with {@code tag} lower-cased. */
  static class V1003__unique_test_parent_tag extends UniqueKeyMigration {
    V1003__unique_test_parent_tag() {
      super(
          new Key(
              "uc_unique_test",
              List.of("parent_id", "tag"),
              List.of("tag"),
              "tag",
              "object-name",
              null));
    }
  }

  /** The declared step that only lower-cases {@code label}: no key, so nothing to check or fix. */
  static class V1005__unique_test_lowercase_label extends UniqueKeyMigration {
    V1005__unique_test_lowercase_label() {
      super(Key.lowercaseOnly("uc_unique_test", "label"));
    }
  }

  /** Lower-cases columns that the key V1006 created covers, and V1008's key will cover. */
  static class V1007__unique_case_lowercase extends UniqueKeyMigration {
    V1007__unique_case_lowercase() {
      super(Key.lowercaseOnly("uc_unique_case", "name", "tag").fixing("name", "object-name"));
    }
  }

  /** Two keys: the first lower-cases {@code label}, the second covers it without lower-casing. */
  static class V1009__unique_case_label_keys extends UniqueKeyMigration {
    V1009__unique_case_label_keys() {
      super(
          new Key(
              "uc_unique_case",
              List.of("parent_id", "label"),
              List.of("label"),
              "label",
              "object-name",
              null),
          new Key(
              "uc_unique_case", List.of("label", "name"), List.of(), "name", "object-name", null));
    }
  }

  @TempDatabase(empty = true)
  TestDatabase db;

  /** The table of the track under test. */
  private String table;

  @ParameterizedTest
  @EnumSource(SchemaTrack.class)
  void stepsThatCreateTheTableNeedNoCheck(SchemaTrack track) {
    // The key steps run on a database where their table does not exist yet, so there is nothing
    // to break them, and nothing to declare for the key of a table that a step creates (V1004).
    SchemaMigrator migrator = UpgradeTestUtils.withUniqueTestSteps(db.dataSource(), track);
    assertThat(migrator.upgradeSchema()).isEqualTo(migrator.steps().size());
    assertThat(migrator.state()).isEqualTo(SchemaMigrator.SchemaState.CURRENT);
  }

  @Test
  void lowercaseIsTheServersWhateverTheLocale() {
    // Locale.ROOT: in Turkish, "I" would become a dotless "ı" with the default locale.
    Locale previous = Locale.getDefault();
    Locale.setDefault(Locale.forLanguageTag("tr-TR"));
    try {
      assertThat(UniqueKeyMigration.lowercase("QUIT-I_Ab@9")).isEqualTo("quit-i_ab@9");
    } finally {
      Locale.setDefault(previous);
    }
  }

  @Test
  void refusesKeyNameOverPostgresLimit() {
    assertThatThrownBy(
            () ->
                new Key(
                    "uc_" + "t".repeat(40),
                    List.of("parent_id", "a_long_column_name"),
                    List.of(),
                    "a_long_column_name",
                    "object-name",
                    null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("over 63 characters");
    assertThatThrownBy(
            () ->
                new Key("uc_unique_test", List.of("parent_id", "name"), List.of(), null, "x", null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("A fix column and a validator go together");
  }

  @Test
  void refusesASideFileThatNamesNoKeyColumnAsFix() {
    Properties declarations = new Properties();
    declarations.setProperty("uc_unique_test(parent_id,name).fix", "tag");
    declarations.setProperty("uc_unique_test(parent_id,name).validator", "object-name");
    assertThatThrownBy(
            () ->
                UniqueKeys.declared(
                    List.of(new UniqueKeys.Added("uc_unique_test", List.of("parent_id", "name"))),
                    declarations,
                    SchemaTrack.UNITY_CATALOG,
                    "1002"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Schema step 1002")
        .hasMessageContaining("db/unique-keys/V1002.properties");
  }

  /**
   * Each key step on rows that break it: the upgrade refuses and changes nothing, {@code
   * --check-schema} says so, {@code --fix-duplicates} renames a row (refusing values that are not
   * valid or not free), the upgrade then goes through, lower-cases what the key lower-cases, and
   * the database enforces the key.
   */
  @ParameterizedTest
  @CsvSource({"UNITY_CATALOG,1002", "UNITY_CATALOG,1003", "OPENSHARING,1002"})
  void refusesFixesAndUpgrades(SchemaTrack track, String step) throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = UpgradeTestUtils.withUniqueTestSteps(db.dataSource(), track);
    table = track.tablePrefix() + "unique_test";
    String before = migrator.steps().get(migrator.steps().indexOf(step) - 1);
    UpgradeTestUtils.migrateTo(db, migrator, before);
    UpgradeTestUtils.executeStatements(
        db,
        UpgradeTestUtils.resource(
            UpgradeTestUtils.uniqueFixturesFolder(track)
                + "/"
                + kind.folder()
                + "/V"
                + step
                + ".sql"));
    boolean lowercased = step.equals("1003");
    String key = table + (lowercased ? " (parent_id, tag)" : " (parent_id, name)");
    String column = lowercased ? "tag" : "name";

    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(
            "Step V" + step + " would leave existing rows that break a unique key")
        .hasMessageContaining("| unique key")
        .hasMessageContaining("| " + key + " |                1 |             2 |")
        .hasMessageContaining(
            "Fix: stop all servers, then run bin/start-uc-server --fix-duplicates");
    assertThat(migrator.recordedVersion()).isEqualTo(before);
    ByteArrayOutputStream checked = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(checked, true, StandardCharsets.UTF_8)))
        .isOne();
    assertThat(checked.toString(StandardCharsets.UTF_8))
        .contains("| V" + step + " ", "will run", "| " + key + " |");
    // On a terminal the same check draws box characters and colors.
    ByteArrayOutputStream drawn = new ByteArrayOutputStream();
    migrator.checkSchema(
        new PrintStream(drawn, true, StandardCharsets.UTF_8), new ConsoleTable(true));
    assertThat(drawn.toString(StandardCharsets.UTF_8)).contains("┌", "│ " + key, (char) 27 + "[");

    // Row 2 of the group; a value with a space or over the column's 255 is invalid, "TAKEN" is
    // held by another row once lower-cased where the column is, and the last one is free.
    String tooLong = "x".repeat(300);
    String answers =
        lowercased
            ? "99999999999\n2\nbad name\n" + tooLong + "\nTAKEN\nSales_2\n"
            : "99999999999\n2\nbad name\n" + tooLong + "\nother\nnew_orders\n";
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream(answers.getBytes(StandardCharsets.UTF_8)),
                new PrintStream(out, true, StandardCharsets.UTF_8)))
        .isZero();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("Group 1 of 1 - " + key)
        .contains("| # | id ")
        .contains("Enter a number from 1 to 2")
        .contains("[x] Not valid: ")
        .contains("cannot be longer than 255")
        .contains(lowercased ? "taken is taken in this group's key" : "other is taken")
        .contains("[ok] Renamed row 2 (id ")
        .contains("[ok] Group 1 has no duplicates left.")
        .contains("[ok] No duplicates are left. Next, either:")
        .contains("* redeploy with Helm (its upgrade-schema init container runs it)");
    // The group is printed again, with the new value, after the rename.
    assertThat(out.toString(StandardCharsets.UTF_8).split("\\| # \\| id ", -1)).hasSize(3);
    assertThat(out.toString(StandardCharsets.UTF_8).contains("(stored lowercase: "))
        .isEqualTo(lowercased);
    assertThat(migrator.recordedVersion()).isEqualTo(before);

    migrator.upgradeSchema();
    assertThat(migrator.state()).isEqualTo(SchemaMigrator.SchemaState.CURRENT);
    List<String> values = values(column);
    assertThat(values).contains(lowercased ? "sales_2" : "new_orders");
    if (lowercased) {
      // The non-ASCII "JOSÉ" is stored as the server stores it, "josé", on every database.
      assertThat(values).contains("josé").allMatch(v -> v.equals(v.toLowerCase(Locale.ROOT)));
      // The lowercase-only step V1005 lower-cased label, where "Mixed" and "mixed" are no problem.
      assertThat(values("label")).containsExactlyInAnyOrder("mixed", "mixed", "mixed");
    }
    // The server lower-cases a tag before it stores it, so the duplicate has the stored form.
    String duplicate =
        lowercased
            ? "(%s, %s, 'z', 'josé')".formatted(id(kind, 99), id(kind, 200))
            : "(%s, %s, 'orders', NULL)".formatted(id(kind, 99), id(kind, 100));
    String insert = "INSERT INTO " + table + " (id, parent_id, name, tag) VALUES " + duplicate;
    assertThatThrownBy(() -> UpgradeTestUtils.execute(db, insert))
        .hasCauseInstanceOf(SQLException.class)
        .satisfies(e -> assertThat(isUniqueViolation((SQLException) e.getCause())).isTrue());
  }

  /**
   * V33, the shipped step that lower-cases and keys {@code uc_users.email}, on emails that differ
   * only in case (ASCII and non-ASCII): the upgrade refuses, {@code --fix-duplicates} renames one
   * row per group, and the upgrade then stores every email lower-case and enforces the key.
   */
  @Test
  void userEmailsAreLowercasedAndUnique() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "32");
    UpgradeTestUtils.executeStatements(
        db,
        UpgradeTestUtils.resource(
            UpgradeTestUtils.uniqueFixturesFolder(SchemaTrack.UNITY_CATALOG)
                + "/"
                + kind.folder()
                + "/V33.sql"));
    table = "uc_users";

    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Step V33 would leave existing rows that break a unique key")
        .hasMessageContaining("| uc_users (email) |                2 |             4 |")
        .hasMessageContaining("--fix-duplicates");
    assertThat(migrator.recordedVersion()).isEqualTo("32");

    // One row per group is renamed: a bad address and one that another user holds are refused.
    String answers = ("2\nbad email\nCAROL@x.com\nbob2@X.com\n2\nbad email\njosé2@x.com\n");
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream(answers.getBytes(StandardCharsets.UTF_8)),
                new PrintStream(out, true, StandardCharsets.UTF_8)))
        .isZero();
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("Not valid: ")
        .contains("carol@x.com is taken");

    migrator.upgradeSchema();
    assertThat(migrator.state()).isEqualTo(SchemaMigrator.SchemaState.CURRENT);
    assertThat(values("email"))
        .containsExactlyInAnyOrder(
            "bob@x.com", "bob2@x.com", "josé@x.com", "josé2@x.com", "carol@x.com");
    String duplicate =
        "INSERT INTO uc_users (id, name, email, state) VALUES (%s, 'Dup', 'carol@x.com', 'ENABLED')"
            .formatted(id(kind, 99));
    assertThatThrownBy(() -> UpgradeTestUtils.execute(db, duplicate))
        .hasCauseInstanceOf(SQLException.class)
        .satisfies(e -> assertThat(isUniqueViolation((SQLException) e.getCause())).isTrue());
  }

  /**
   * A lower-cased column is judged by every unique index over it. Rows that differ only in case
   * would break a key that a running step adds after the lower-casing, or one that is there
   * already: the upgrade refuses them up front, {@code --fix-duplicates} repairs them, and the
   * upgrade goes through (it used to fail partway). The database is at {@code before}, so the
   * lower-casing step is still to run.
   *
   * <ul>
   *   <li>V1007 lower-cases {@code name}, which V1006's key covers;
   *   <li>V1007 lower-cases {@code tag}, and V1008 keys it without lower-casing it;
   *   <li>V1009's first key lower-cases {@code label}, and its second covers it without.
   * </ul>
   */
  @ParameterizedTest
  @CsvSource({
    "1007,1006,'uc_unique_case (parent_id, name)',2;renamed",
    "1008,1006,'uc_unique_case (parent_id, tag)',2;fresh",
    "1009,1008,'uc_unique_case (label, name)',2;fresh"
  })
  void lowercasedColumnIsJudgedByEveryUniqueIndex(
      String step, String before, String key, String answers) throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator =
        UpgradeTestUtils.withUniqueTestSteps(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, before);
    UpgradeTestUtils.executeStatements(
        db,
        UpgradeTestUtils.resource(
            UpgradeTestUtils.uniqueFixturesFolder(SchemaTrack.UNITY_CATALOG)
                + "/"
                + kind.folder()
                + "/V"
                + step
                + ".sql"));

    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Step V" + step + " ")
        .hasMessageContaining("| " + key + " |                1 |             2 |")
        .hasMessageContaining("--fix-duplicates");
    assertThat(migrator.recordedVersion()).isEqualTo(before);

    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream(
                    answers.replace(';', '\n').concat("\n").getBytes(StandardCharsets.UTF_8)),
                new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)))
        .isZero();

    migrator.upgradeSchema();
    assertThat(migrator.state()).isEqualTo(SchemaMigrator.SchemaState.CURRENT);
  }

  /** A comment with a line break and a long value stay one line in their cells, box intact. */
  @Test
  void tableCellsAreOneShortLine() {
    String table =
        new ConsoleTable(false)
            .table(
                List.of("#", "comment"),
                List.of(List.of("1", "two\nlines\tand\r" + "x".repeat(100))),
                List.of());
    assertThat(table.split("\n")).hasSize(5).allMatch(line -> line.length() == table.indexOf('\n'));
    assertThat(table).contains("| two lines and " + "x".repeat(43) + "... |");
  }

  /** A UUID as the table's id column takes it: {@code binary(16)} on MySQL. */
  private static String id(DatabaseKind kind, int n) {
    return kind == DatabaseKind.MYSQL
        ? "UNHEX('%032x')".formatted(n)
        : "'%08x-0000-0000-0000-000000000000'".formatted(n);
  }

  /** PostgreSQL and H2 report 23505, MySQL 1062 (state 23000, shared with foreign keys). */
  private static boolean isUniqueViolation(SQLException e) {
    return "23505".equals(e.getSQLState()) || e.getErrorCode() == 1062;
  }

  private List<String> values(String column) throws SQLException {
    List<String> values = new ArrayList<>();
    DataSource dataSource = db.dataSource();
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery("SELECT " + column + " FROM " + table)) {
      while (rs.next()) {
        if (rs.getString(1) != null) {
          values.add(rs.getString(1));
        }
      }
    }
    return values;
  }
}
