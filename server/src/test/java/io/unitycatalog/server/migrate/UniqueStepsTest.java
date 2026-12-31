package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.migrate.UniqueKeyMigration.Key;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.Names;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.flywaydb.core.api.migration.Context;
import org.h2.api.Trigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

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
      super(
          new Key(
              "uc_unique_case",
              List.of("name", "tag"),
              List.of("name", "tag"),
              "name",
              "object-name",
              null,
              /* unique= */ false));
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

  /** A step whose key's constraint name is too long; only built to see it refused. */
  static class V1010__key_name_over_the_limit extends UniqueKeyMigration {
    V1010__key_name_over_the_limit(Key key) {
      super(key);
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
    Key tooLong =
        new Key(
            "uc_" + "t".repeat(40),
            List.of("parent_id", "a_long_column_name"),
            List.of(),
            "a_long_column_name",
            "object-name",
            null);
    // Only a key that a step creates has its name checked.
    assertThatThrownBy(() -> new V1010__key_name_over_the_limit(tooLong))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("over 63 characters");
    Properties declarations = new Properties();
    String prefix = "uc_" + "t".repeat(40) + "(parent_id,a_long_column_name).";
    declarations.setProperty(prefix + "fix", "a_long_column_name");
    declarations.setProperty(prefix + "validator", "object-name");
    // A SQL step names its own index, so the generated name of its declaration is never used.
    assertThat(
            UniqueKeys.declared(
                List.of(
                    new UniqueKeys.Added(
                        "uc_" + "t".repeat(40), List.of("parent_id", "a_long_column_name"))),
                declarations,
                SchemaTrack.UNITY_CATALOG,
                "1002"))
        .hasSize(1);
    assertThatThrownBy(
            () ->
                new Key("uc_unique_test", List.of("parent_id", "name"), List.of(), null, "x", null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("A fix column and a validator go together");
  }

  /** A stand-in for an existing index is never created, so its generated name is not limited. */
  @Test
  void standInKeyOfAnExistingLongNamedIndexBuilds() {
    Key standIn =
        new Key(
            "os_shared_data_objects",
            List.of("share_id", "type", "shared_as_schema", "shared_as_name"),
            List.of(),
            "shared_as_schema",
            "object-name",
            null);
    assertThat(standIn.constraintName()).hasSizeGreaterThan(63);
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
        .hasMessageContaining("  " + key + ", first groups:\n    " + column + " ")
        .hasMessageContaining(" (id ")
        .hasMessageContaining(
            "Fix: stop all servers, then run bin/start-uc-server --fix-duplicates");
    assertThat(migrator.recordedVersion()).isEqualTo(before);
    ByteArrayOutputStream checked = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(checked, true, StandardCharsets.UTF_8)))
        .isOne();
    assertThat(checked.toString(StandardCharsets.UTF_8))
        .contains("| V" + step + " ", "will run", "| " + key + " |", key + ", first groups:");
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
    // The carry-over covers every column there is that names a user by email, and each of its
    // tables has the column its preview labels rows with.
    List<String> columns = columns();
    assertThat(UniqueKeys.EMAIL_REFERENCES.stream().map(Object::toString))
        .containsExactlyInAnyOrderElementsOf(
            columns.stream().filter(c -> c.matches(".*\\.(owner|created_by|updated_by)")).toList());
    assertThat(columns)
        .containsAll(
            UniqueKeys.EMAIL_REFERENCES.stream().map(r -> r.table() + "." + r.label()).toList());
    // Rows that name a user by email. The renamed users (ids 2 and 4, below) are bob@x.com and
    // josé@x.com; Bob@X.com and JOSÉ@x.com are the users who keep their address.
    insertCatalog(kind, 11, "of_b", "'bob@x.com'", "'bob@x.com'", "NULL");
    insertCatalog(kind, 12, "of_a", "'Bob@X.com'", "'Bob@X.com'", "'bob@x.com'");
    insertCatalog(kind, 13, "of_jose", "'josé@x.com'", "'JOSÉ@x.com'", "'josé@x.com'");
    insertStagingTable(kind, 14, "'bob@x.com'");
    insertStagingTable(kind, 15, "'Bob@X.com'");
    // Only a staging table's creator may commit it, and (with authorization) only a model version's
    // creator may finalize it.
    // Two versions numbered 1 (of different models) are two rows in the preview.
    String modelVersion =
        "INSERT INTO uc_model_versions (id, version, created_by) VALUES (%s, 1, %s)";
    UpgradeTestUtils.execute(db, modelVersion.formatted(id(kind, 16), "'bob@x.com'"));
    UpgradeTestUtils.execute(db, modelVersion.formatted(id(kind, 18), "'bob@x.com'"));
    UpgradeTestUtils.execute(db, modelVersion.formatted(id(kind, 17), "'Bob@X.com'"));

    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Step V33 would leave existing rows that break a unique key")
        .hasMessageContaining("| uc_users (email) |                2 |             4 |")
        .hasMessageContaining("--fix-duplicates");
    assertThat(migrator.recordedVersion()).isEqualTo("32");

    // Declining a rename leaves the email and every value that names it as they were (this run
    // then ends with the input).
    assertThatThrownBy(
            () ->
                migrator.fixDuplicates(
                    new ByteArrayInputStream("2\nbob2@X.com\nn\n".getBytes(StandardCharsets.UTF_8)),
                    new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)))
        .hasMessageContaining("The input ended before every group was fixed or skipped");
    assertThat(values("email")).contains("bob@x.com").doesNotContain("bob2@x.com");
    assertThat(rows("SELECT owner, created_by FROM uc_catalogs WHERE name = 'of_b'"))
        .containsExactly("bob@x.com|bob@x.com");

    // One row per group is renamed: a bad address, one that another user holds and one that is
    // too long once lower-cased (each İ lower-cases to two characters) are refused.
    String tooLongLowered = "İ".repeat(249) + "@x.com";
    String answers =
        "2\nbad email\nCAROL@x.com\n"
            + tooLongLowered
            + "\nbob2@X.com\nn\n2\nbob2@X.com\ny\n2\nbad email\njosé2@x.com\ny\n";
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream(answers.getBytes(StandardCharsets.UTF_8)),
                new PrintStream(out, true, StandardCharsets.UTF_8)))
        .isZero();
    // Before a rename that moves rows, the fixer shows them, a table per table, and asks: the first
    // answer n declines, and the row is picked again.
    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("Not valid: ")
        .contains("carol@x.com is taken")
        .contains("The rename moves bob@x.com to bob2@x.com in these rows:")
        .contains(
            "uc_catalogs", "of_b", "owner, created_by", "uc_staging_tables", "uc_model_versions")
        .contains("Not renamed.")
        .doesNotContain("created_by, created_by");
    // A rename carries over to the rows that named the renamed user, compared exactly: the other
    // user's rows, the same address in another case, keep it.
    assertThat(rows("SELECT name, owner, created_by, updated_by FROM uc_catalogs ORDER BY name"))
        .containsExactly(
            "of_a|Bob@X.com|Bob@X.com|bob2@x.com",
            "of_b|bob2@x.com|bob2@x.com|null",
            "of_jose|josé2@x.com|JOSÉ@x.com|josé2@x.com");
    assertThat(rows("SELECT created_by FROM uc_staging_tables ORDER BY created_by"))
        .containsExactlyInAnyOrder("bob2@x.com", "Bob@X.com");
    assertThat(rows("SELECT created_by FROM uc_model_versions"))
        .containsExactlyInAnyOrder("bob2@x.com", "bob2@x.com", "Bob@X.com");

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
   * A unique email that is too long once lower-cased (each İ lower-cases to two characters) breaks
   * V33 after V32 has been applied, so the preflight refuses it before any step runs.
   */
  @Test
  void refusesAnEmailTooLongOnceLowercasedBeforeAnyStep() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "31");
    UpgradeTestUtils.execute(
        db,
        ("INSERT INTO uc_users (id, name, email, state, created_at) VALUES (%s, 'Long', '%s',"
                + " 'ENABLED', CURRENT_TIMESTAMP)")
            .formatted(id(kind, 1), "İ".repeat(128)));

    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("uc_users.email (255 characters): 1 value(s)")
        .hasMessageContaining("the previous release cannot change a user's email")
        // The repair also gives the new address to what names the old one, as --fix-duplicates
        // does.
        .hasMessageContaining(
            "UPDATE <table> SET <column> = <shorter value> WHERE <column> = <the value above>"
                + " for owner, created_by, updated_by of uc_catalogs, uc_schemas, uc_tables,"
                + " uc_volumes, uc_functions, uc_registered_models, uc_model_versions,"
                + " uc_credentials, uc_external_locations; created_by of uc_staging_tables")
        .hasMessageContaining("rotate the token signing key");
    assertThat(migrator.recordedVersion()).isEqualTo("31");
  }

  /**
   * When two users have the very same address, its rows stay with the address while one of them
   * still has it, and the fixer says so; they move with the last of them to lose the address. (The
   * fixer runs only on a known schema, where every carried-over column exists from the baseline
   * on.) On H2 the database ignores case when it compares, as a MySQL database with a case-ignoring
   * collation would: the rows are still compared exactly.
   */
  @Test
  void renamedEmailIsCarriedOverOnlyWhereItCanBe() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    if (kind == DatabaseKind.H2) {
      // H2 takes a collation only while the database is empty.
      UpgradeTestUtils.execute(db, "SET COLLATION ENGLISH STRENGTH SECONDARY");
    }
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "32");
    String user =
        "INSERT INTO uc_users (id, name, email, state) VALUES (%s, '%s', '%s', 'ENABLED')";
    UpgradeTestUtils.execute(db, user.formatted(id(kind, 1), "Ann A", "Ann@x.com"));
    UpgradeTestUtils.execute(db, user.formatted(id(kind, 2), "Ann B", "ann@x.com"));
    UpgradeTestUtils.execute(db, user.formatted(id(kind, 3), "Dup A", "dup@x.com"));
    UpgradeTestUtils.execute(db, user.formatted(id(kind, 4), "Dup B", "dup@x.com"));
    UpgradeTestUtils.execute(db, user.formatted(id(kind, 5), "Dup C", "Dup@x.com"));
    insertCatalog(kind, 11, "of_ann", "'ann@x.com'", "'ann@x.com'", "NULL");
    for (int n = 0; n < 20; n++) {
      insertCatalog(kind, 100 + n, "ann_" + n, "'ann@x.com'", "NULL", "NULL");
    }
    insertCatalog(kind, 12, "of_dup", "'dup@x.com'", "'dup@x.com'", "NULL");

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream(
                    "2\nann2@x.com\ny\n1\ndup1@x.com\n2\ndup2@x.com\ny\n"
                        .getBytes(StandardCharsets.UTF_8)),
                new PrintStream(out, true, StandardCharsets.UTF_8)))
        .isZero();

    // Renaming Dup A leaves of_dup with the address, which Dup B still has. Renaming Dup B, now the
    // only one with it, moves of_dup to Dup B: the server could never tell the two apart, so Dup B
    // gains nothing it could not do. Dup C, whose address differs in case, never gains it.
    assertThat(
            out.toString(StandardCharsets.UTF_8).split("is also the address of another user", -1))
        .hasSize(2);
    // Ann B's rename moves 21 catalogs: the preview lists 20 and counts the rest.
    assertThat(out.toString(StandardCharsets.UTF_8)).contains("... and 1 more");
    assertThat(
            rows(
                "SELECT name, owner, created_by FROM uc_catalogs"
                    + " WHERE name IN ('of_ann', 'of_dup') ORDER BY name"))
        .containsExactly("of_ann|ann2@x.com|ann2@x.com", "of_dup|dup2@x.com|dup2@x.com");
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

  /**
   * V1009's second key starts clean, yet a value that would break it is refused: the fixer judges a
   * new value against every pending key that covers the fix column, not only the broken ones.
   */
  @Test
  void renameIsCheckedAgainstACleanPendingKey() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator =
        UpgradeTestUtils.withUniqueTestSteps(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "1008");
    // Only (parent_id, label) is broken: X and x share parent 100. (label, name) is clean.
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_unique_case (id, parent_id, name, label) VALUES (%s, %s, 'n', 'X'),"
                .formatted(id(kind, 1), id(kind, 100))
            + " (%s, %s, 'm', 'x'), (%s, %s, 'n', 'y'), (%s, %s, 'm', 'y')"
                .formatted(
                    id(kind, 2),
                    id(kind, 100),
                    id(kind, 3),
                    id(kind, 200),
                    id(kind, 4),
                    id(kind, 300)));
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    migrator.fixDuplicates(
        new ByteArrayInputStream("1\ny\nfresh\n".getBytes(StandardCharsets.UTF_8)),
        new PrintStream(out, true, StandardCharsets.UTF_8),
        new ConsoleTable(false));

    assertThat(out.toString(StandardCharsets.UTF_8)).contains("taken in key");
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

  /**
   * A step-1002 database whose group {@code orders} has the rows of the fixture, plus {@code
   * extra}.
   */
  private SchemaMigrator withBrokenKey(DataSource dataSource, String... extra) throws SQLException {
    table = "uc_unique_test";
    SchemaMigrator migrator = UpgradeTestUtils.withUniqueTestSteps(dataSource);
    UpgradeTestUtils.migrateTo(db, migrator, "1001");
    UpgradeTestUtils.executeStatements(
        db,
        UpgradeTestUtils.resource(
            UpgradeTestUtils.uniqueFixturesFolder(SchemaTrack.UNITY_CATALOG)
                + "/"
                + DatabaseKind.of(dataSource).folder()
                + "/V1002.sql"));
    DatabaseKind kind = DatabaseKind.of(dataSource);
    for (String row : extra) {
      String[] cells = row.split(",");
      UpgradeTestUtils.execute(
          db,
          "INSERT INTO uc_unique_test (id, parent_id, name) VALUES (%s, %s, '%s')"
              .formatted(id(kind, Integer.parseInt(cells[0])), id(kind, 100), cells[1]));
    }
    return migrator;
  }

  /**
   * The row picked by "1" is deleted through another connection at the moment the fixer reads the
   * new name, so the UPDATE finds no row: the command fails and leaves the other rows alone.
   */
  @Test
  void refusesAnUpdateThatDoesNotChangeExactlyOneRow() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = withBrokenKey(db.dataSource());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    InputStream in =
        new ScriptedInput(
            List.of("1", "fresh"),
            1,
            () -> {
              Matcher shown =
                  Pattern.compile("\\| 1 \\| ([0-9a-f-]+) \\|")
                      .matcher(out.toString(StandardCharsets.UTF_8));
              assertThat(shown.find()).isTrue();
              // H2 and PostgreSQL show a UUID's first 8 characters, MySQL all 32 of its bytes.
              String id = shown.group(1);
              int n =
                  Integer.parseInt(id.length() == 32 ? id.substring(24) : id.substring(0, 8), 16);
              UpgradeTestUtils.execute(db, "DELETE FROM uc_unique_test WHERE id = " + id(kind, n));
            });

    assertThatThrownBy(
            () ->
                migrator.fixDuplicates(
                    in,
                    new PrintStream(out, true, StandardCharsets.UTF_8),
                    new ConsoleTable(false)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("did not change exactly one row");
    assertThat(values("name")).containsExactlyInAnyOrder("orders", "orders", "orders", "other");
  }

  /**
   * A trigger that rewrites the new value, created while the fixer waits for the answer (the check
   * of the schema has run by then): the read-back finds another value than the one it set, and the
   * update is rolled back.
   */
  @Test
  void rollsBackAnUpdateThatTheDatabaseStoredDifferently() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = withBrokenKey(db.dataSource());
    List<String> trigger = rewriteTrigger(kind);
    InputStream in =
        new ScriptedInput(
            List.of("1", "fresh"),
            1,
            () -> trigger.forEach(statement -> UpgradeTestUtils.execute(db, statement)));

    assertThatThrownBy(
            () ->
                migrator.fixDuplicates(
                    in,
                    new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
                    new ConsoleTable(false)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("The database stored name differently from fresh");
    assertThat(values("name"))
        .containsExactlyInAnyOrder("orders", "orders", "orders", "orders", "other");
  }

  /**
   * The rollback of a failed update itself fails, as on a lost connection: restoring auto-commit on
   * that connection would commit the update's open transaction, so the connection is discarded and
   * the row keeps its name. The run ends with a failure that reports the update's, also when that
   * is a unique violation, which the fixer would otherwise answer by asking again on the discarded
   * connection.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void discardsTheConnectionWhenTheRollbackOfAFailedUpdateFails(boolean uniqueViolation)
      throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    AtomicBoolean failRollback = new AtomicBoolean();
    List<Connection> physical = new ArrayList<>();
    // A pool of its own: on H2 a pool keeps a connection that was closed directly.
    HikariConfig config = HibernateConfigurator.hikariConfig(db.hibernateProperties());
    config.setMaximumPoolSize(3);
    try (HikariDataSource real = new HikariDataSource(config)) {
      DataSource failing =
          UpgradeTestUtils.proxy(
              DataSource.class,
              (p, m, a) -> {
                Object result = m.invoke(real, a);
                if (!m.getName().equals("getConnection")) {
                  return result;
                }
                Connection connection = (Connection) result;
                return UpgradeTestUtils.proxy(
                    Connection.class,
                    (pp, mm, aa) -> {
                      if (mm.getName().equals("rollback") && failRollback.getAndSet(false)) {
                        physical.add(connection.unwrap(Connection.class));
                        throw new SQLException("Test: the rollback fails");
                      }
                      return mm.invoke(connection, aa);
                    });
              });
      SchemaMigrator migrator = withBrokenKey(failing);
      List<String> trigger = rewriteTrigger(kind);
      if (uniqueViolation) {
        UpgradeTestUtils.execute(
            db, "UPDATE uc_unique_test SET tag = 'A' WHERE id = " + id(kind, 1));
        UpgradeTestUtils.execute(
            db, "UPDATE uc_unique_test SET tag = 'T' WHERE id = " + id(kind, 2));
        UpgradeTestUtils.execute(
            db,
            "INSERT INTO uc_unique_test (id, parent_id, name, tag) VALUES (%s, %s, 'x', 'T')"
                .formatted(id(kind, 9), id(kind, 200)));
      }
      // The unique violation is one that no pending key knows: an index created while the fixer
      // waits for the answer. The scripted "y" must stay unread.
      ScriptedInput in =
          new ScriptedInput(
              uniqueViolation ? List.of("2", "x", "y") : List.of("1", "fresh"),
              1,
              () -> {
                if (uniqueViolation) {
                  UpgradeTestUtils.execute(
                      db, "CREATE UNIQUE INDEX uc_unique_extra ON uc_unique_test (name, tag)");
                } else {
                  trigger.forEach(statement -> UpgradeTestUtils.execute(db, statement));
                }
                failRollback.set(true);
              });

      assertThatThrownBy(
              () ->
                  migrator.fixDuplicates(
                      in,
                      new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
                      new ConsoleTable(false)))
          .hasMessageContaining("rollback failed")
          .message()
          .containsIgnoringCase(
              uniqueViolation ? "uc_unique_extra" : "The database stored name differently");
      assertThat(values("name"))
          .containsExactlyInAnyOrder(
              uniqueViolation
                  ? new String[] {"orders", "orders", "orders", "orders", "other", "x"}
                  : new String[] {"orders", "orders", "orders", "orders", "other"});
      assertThat(in.next).isEqualTo(2);
      // The pool's proxy is closed on every path; the physical connection only when discarded.
      assertThat(physical).hasSize(1);
      assertThat(physical.get(0).isClosed()).isTrue();
    }
  }

  /**
   * A lower-cased value can be longer than the one stored ("İ" lower-cases to two characters). On
   * MySQL, without a strict mode, the database would cut it and the step would be recorded as
   * applied, so the step fails instead and records nothing, under the server's own mode and under
   * none.
   */
  @ParameterizedTest
  @ValueSource(strings = {"the database's own", "none"})
  void lowercasingAValueThatNoLongerFitsFailsOnMysql(String mode) throws SQLException {
    assumeTrue(DatabaseKind.of(db.dataSource()) == DatabaseKind.MYSQL, "MySQL only");
    HikariConfig config = HibernateConfigurator.hikariConfig(db.hibernateProperties());
    if (mode.equals("none")) {
      config.setConnectionInitSql("SET SESSION sql_mode = ''");
    }
    config.setAutoCommit(true);
    config.setMaximumPoolSize(3);
    try (HikariDataSource pool = new HikariDataSource(config)) {
      table = "uc_unique_test";
      SchemaMigrator migrator = UpgradeTestUtils.withUniqueTestSteps(pool);
      UpgradeTestUtils.migrateTo(db, migrator, "1004");
      UpgradeTestUtils.execute(db, "ALTER TABLE uc_unique_test MODIFY label VARCHAR(4)");
      UpgradeTestUtils.execute(
          db,
          "INSERT INTO uc_unique_test (id, parent_id, label) VALUES (%s, %s, 'İİİ')"
              .formatted(id(DatabaseKind.MYSQL, 1), id(DatabaseKind.MYSQL, 100)));

      assertThatThrownBy(() -> UpgradeTestUtils.migrateTo(db, migrator, "1005"))
          .hasStackTraceContaining("Data too long");
      assertThat(values("label")).containsExactly("İİİ");
      assertThat(migrator.recordedVersion()).isEqualTo("1004");
    }
  }

  /**
   * While the fixer waits for the operator it holds no open transaction: on PostgreSQL an idle
   * session in a transaction keeps its locks and is killed by idle_in_transaction_session_timeout.
   */
  @Test
  void waitsForTheOperatorWithNoOpenTransaction() throws SQLException {
    assumeTrue(DatabaseKind.of(db.dataSource()) == DatabaseKind.POSTGRESQL, "PostgreSQL only");
    // The server's own pool: connections start with auto-commit off.
    HikariConfig config = HibernateConfigurator.hikariConfig(db.hibernateProperties());
    config.setMaximumPoolSize(3);
    try (HikariDataSource pool = new HikariDataSource(config)) {
      SchemaMigrator migrator = withBrokenKey(pool);
      List<Integer> idleInTransaction = new ArrayList<>();
      InputStream in =
          new ScriptedInput(
              List.of("s"),
              0,
              () -> {
                try (Connection other = db.dataSource().getConnection();
                    Statement statement = other.createStatement();
                    ResultSet rs =
                        statement.executeQuery(
                            "SELECT count(*) FROM pg_stat_activity WHERE datname ="
                                + " current_database() AND state = 'idle in transaction'")) {
                  rs.next();
                  idleInTransaction.add(rs.getInt(1));
                } catch (SQLException e) {
                  throw new IllegalStateException(e);
                }
              });

      migrator.fixDuplicates(
          in,
          new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
          new ConsoleTable(false));

      assertThat(idleInTransaction).containsExactly(0);
    }
  }

  /**
   * MySQL cuts a too long value silently unless the session is strict, so the fixer makes it strict
   * for its update and restores the mode. The pool's connections start with no mode at all, and the
   * column is cut to 6 characters while the fixer waits for the answer.
   */
  @Test
  void refusesAValueTooLongForTheColumnOnMysql() throws SQLException {
    assumeTrue(DatabaseKind.of(db.dataSource()) == DatabaseKind.MYSQL, "MySQL only");
    HikariConfig config = HibernateConfigurator.hikariConfig(db.hibernateProperties());
    config.setConnectionInitSql("SET SESSION sql_mode = ''");
    config.setAutoCommit(true);
    config.setMaximumPoolSize(3);
    try (HikariDataSource pool = new HikariDataSource(config)) {
      SchemaMigrator migrator = withBrokenKey(pool);
      InputStream in =
          new ScriptedInput(
              List.of("1", "new_orders"),
              1,
              () ->
                  UpgradeTestUtils.execute(
                      db, "ALTER TABLE uc_unique_test MODIFY name VARCHAR(6)"));

      assertThatThrownBy(
              () ->
                  migrator.fixDuplicates(
                      in,
                      new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
                      new ConsoleTable(false)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Data too long");
      assertThat(values("name"))
          .containsExactlyInAnyOrder("orders", "orders", "orders", "orders", "other");
      // Every connection of the pool, the fixer's included, is back to the mode it started in.
      try (Connection first = pool.getConnection();
          Connection second = pool.getConnection();
          Connection third = pool.getConnection()) {
        for (Connection connection : List.of(first, second, third)) {
          try (Statement statement = connection.createStatement();
              ResultSet rs = statement.executeQuery("SELECT @@SESSION.sql_mode")) {
            rs.next();
            assertThat(rs.getString(1)).isEmpty();
          }
        }
      }
    }
  }

  /**
   * Two pending keys of one table both cover {@code name}, the first one's fix column. A new name
   * that is free in the group's own key but taken in the other, where the row's {@code tag} is the
   * same as another row's, is refused: the other key's group is not walked in this run, so it would
   * stay broken.
   */
  @Test
  void refusesANewValueThatIsTakenInAnotherPendingKeyOfTheTable() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = withBrokenKey(db.dataSource());
    UpgradeTestUtils.execute(db, "UPDATE uc_unique_test SET tag = 'A' WHERE id = " + id(kind, 1));
    UpgradeTestUtils.execute(db, "UPDATE uc_unique_test SET tag = 'T' WHERE id = " + id(kind, 2));
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_unique_test (id, parent_id, name, tag) VALUES (%s, %s, 'x', 'T')"
            .formatted(id(kind, 9), id(kind, 200)));
    List<String> primaryKey = List.of("id");
    UniqueKeys.Target own =
        new UniqueKeys.Target(
            "1002",
            new Key(
                "uc_unique_test",
                List.of("parent_id", "name"),
                List.of(),
                "name",
                "object-name",
                null),
            primaryKey);
    UniqueKeys.Target other =
        new UniqueKeys.Target(
            "1003",
            new Key(
                "uc_unique_test", List.of("name", "tag"), List.of(), "tag", "object-name", null),
            primaryKey);
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(
            new DuplicateFixer(
                    db.dataSource(),
                    kind,
                    new java.io.BufferedReader(new java.io.StringReader("2\nx\ny\n")),
                    new PrintStream(out, true, StandardCharsets.UTF_8),
                    new ConsoleTable(false))
                .run(List.of(own, other), List.of(own, other)))
        .isZero();

    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("x is taken in key uc_unique_test (name, tag)")
        .contains("[ok] Renamed row 2");
    assertThat(values("name"))
        .containsExactlyInAnyOrder("orders", "y", "other", "orders", "orders", "x");
  }

  /**
   * A unique index that no pending key knows (created while the fixer waits for the answer, after
   * its check of the schema) refuses the new name: the fixer says so and asks again.
   */
  @Test
  void asksAgainForANameThatBreaksAnotherUniqueConstraint() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = withBrokenKey(db.dataSource());
    UpgradeTestUtils.execute(db, "UPDATE uc_unique_test SET tag = 'A' WHERE id = " + id(kind, 1));
    UpgradeTestUtils.execute(db, "UPDATE uc_unique_test SET tag = 'T' WHERE id = " + id(kind, 2));
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_unique_test (id, parent_id, name, tag) VALUES (%s, %s, 'x', 'T')"
            .formatted(id(kind, 9), id(kind, 200)));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    InputStream in =
        new ScriptedInput(
            List.of("2", "x", "y"),
            1,
            () ->
                UpgradeTestUtils.execute(
                    db, "CREATE UNIQUE INDEX uc_unique_extra ON uc_unique_test (name, tag)"));

    assertThat(
            migrator.fixDuplicates(
                in, new PrintStream(out, true, StandardCharsets.UTF_8), new ConsoleTable(false)))
        .isZero();

    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("[x] x breaks a unique constraint: ")
        .contains("[ok] Renamed row 2");
    assertThat(values("name"))
        .containsExactlyInAnyOrder("orders", "y", "other", "orders", "orders", "x");
  }

  /** A describe query with only a label column still shows the fix column, after the id. */
  @Test
  void showsTheFixColumnWhenTheDescribeQueryHasOnlyALabel() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    withBrokenKey(db.dataSource());
    UniqueKeys.Target target =
        new UniqueKeys.Target(
            "1002",
            new Key(
                "uc_unique_test",
                List.of("parent_id", "name"),
                List.of(),
                "name",
                "object-name",
                "SELECT 'lbl' AS label FROM uc_unique_test WHERE id = ?"),
            List.of("id"));
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(
            new DuplicateFixer(
                    db.dataSource(),
                    kind,
                    new java.io.BufferedReader(new java.io.StringReader("s\n")),
                    new PrintStream(out, true, StandardCharsets.UTF_8),
                    new ConsoleTable(false))
                .run(List.of(target), List.of(target)))
        .isOne();

    assertThat(out.toString(StandardCharsets.UTF_8))
        .containsPattern("\\| # \\| id +\\| name +\\|")
        .containsPattern("\\| 1 \\| [0-9a-f]+ +\\| orders +\\|")
        .contains("uc_unique_test (parent_id, name) - lbl");
  }

  /**
   * 2,500 rows are more than the 1,000 that one page of the lower-casing, or one pass over the
   * lower-cased key, holds. Two groups differ only in case: rows 10 and 20, inside the first page,
   * and rows 1000 and 1001, across its boundary. Every other row is lower-cased too.
   */
  @Test
  void lowercasesAndGroupsAKeyOverMoreRowsThanOnePage() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    table = "uc_unique_test";
    SchemaMigrator migrator = UpgradeTestUtils.withUniqueTestSteps(db.dataSource());
    UpgradeTestUtils.migrateTo(db, migrator, "1002");
    List<String> tuples = new ArrayList<>();
    List<String> expected = new ArrayList<>(List.of("dup", "newa", "edge", "newb"));
    for (int i = 1; i <= 2500; i++) {
      String tag =
          switch (i) {
            case 10 -> "Dup";
            case 20 -> "dup";
            case 1000 -> "Edge";
            case 1001 -> "edge";
            default -> "T" + i;
          };
      if (tag.startsWith("T")) {
        expected.add("t" + i);
      }
      tuples.add("(%s, %s, '%s')".formatted(id(kind, i), id(kind, 100), tag));
    }
    UpgradeTestUtils.execute(
        db, "INSERT INTO uc_unique_test (id, parent_id, tag) VALUES " + String.join(", ", tuples));

    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream("2\nnewa\n2\nnewb\n".getBytes(StandardCharsets.UTF_8)),
                new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)))
        .isZero();
    migrator.upgradeSchema();

    assertThat(migrator.state()).isEqualTo(SchemaMigrator.SchemaState.CURRENT);
    assertThat(sorted(values("tag"))).isEqualTo(sorted(expected));
  }

  /**
   * The rows of the duplicate groups are read in one pass, whatever the table's size: a key without
   * an index over 20000 rows, mostly unique, with three groups, is refused within seconds.
   */
  @Test
  void findsTheGroupsOfAnUnindexedKeyOverManyRows() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = UpgradeTestUtils.withUniqueTestSteps(db.dataSource());
    UpgradeTestUtils.migrateTo(db, migrator, "1001");
    int rows = 20000;
    for (int from = 1; from <= rows; from += 5000) {
      List<String> tuples = new ArrayList<>();
      for (int i = from; i < from + 5000; i++) {
        String name = i <= 6 ? "dup" + (i % 3) : "name" + i;
        tuples.add("(%s, %s, '%s')".formatted(id(kind, i), id(kind, 100), name));
      }
      UpgradeTestUtils.execute(
          db,
          "INSERT INTO uc_unique_test (id, parent_id, name) VALUES " + String.join(", ", tuples));
    }

    long start = System.nanoTime();
    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(
            "| uc_unique_test (parent_id, name) |                3 |             6 |");
    long millis = (System.nanoTime() - start) / 1_000_000;
    assertThat(millis).isLessThan(10_000);
  }

  /**
   * {@code --check-schema} runs while old servers write: a row that appears between the two passes
   * over a lower-cased key has a value pass 1 never counted, and is no duplicate. The connection is
   * set up as the check sets it (no auto-commit, read-only), and a proxy inserts the row, through
   * another connection, right before the second query is prepared.
   */
  @Test
  void rowAppearingBetweenTheTwoPassesIsNoDuplicate() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    table = "uc_unique_test";
    SchemaMigrator migrator = UpgradeTestUtils.withUniqueTestSteps(db.dataSource());
    UpgradeTestUtils.migrateTo(db, migrator, "1002");
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_unique_test (id, parent_id, tag) VALUES (%s, %s, 'Dup'), (%s, %s, 'dup')"
            .formatted(id(kind, 1), id(kind, 100), id(kind, 2), id(kind, 100)));
    UniqueKeys.Target target =
        new UniqueKeys.Target(
            "1003",
            new Key(
                "uc_unique_test",
                List.of("parent_id", "tag"),
                List.of("tag"),
                "tag",
                "object-name",
                null),
            List.of("id"));

    try (Connection real = db.dataSource().getConnection()) {
      real.setAutoCommit(false);
      real.setReadOnly(true);
      int[] prepared = {0};
      Connection connection =
          (Connection)
              java.lang.reflect.Proxy.newProxyInstance(
                  Connection.class.getClassLoader(),
                  new Class<?>[] {Connection.class},
                  (proxy, method, args) -> {
                    if (method.getName().equals("prepareStatement") && ++prepared[0] == 2) {
                      UpgradeTestUtils.execute(
                          db,
                          "INSERT INTO uc_unique_test (id, parent_id, tag) VALUES (%s, %s, 'fresh')"
                              .formatted(id(kind, 3), id(kind, 100)));
                    }
                    try {
                      return method.invoke(real, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                      throw e.getCause();
                    }
                  });

      UniqueKeys.Duplicates found = UniqueKeys.count(connection, target);

      assertThat(prepared[0]).isEqualTo(2);
      assertThat(found.groups()).isOne();
      assertThat(found.rows()).isEqualTo(2);
    }
  }

  /** Skipping every group leaves the rows as they are, and the command reports the groups left. */
  @Test
  void skippedGroupsAreLeftAsTheyAre() throws SQLException {
    SchemaMigrator migrator = withBrokenKey(db.dataSource(), "7,dup", "8,dup");
    List<String> before = sorted(values("name"));
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream("s\ns\n".getBytes(StandardCharsets.UTF_8)),
                new PrintStream(out, true, StandardCharsets.UTF_8),
                new ConsoleTable(false)))
        .isEqualTo(2);

    assertThat(out.toString(StandardCharsets.UTF_8))
        .contains("Group 1 skipped: left as it is.", "Group 2 skipped: left as it is.")
        .contains("2 group(s) are left: run this command again to fix them.");
    assertThat(sorted(values("name"))).isEqualTo(before);
  }

  /** What Ctrl-C or the end of a pipe looks like to the fixer: the renames made stay. */
  @Test
  void inputThatEndsMidGroupKeepsTheRenamesMade() throws SQLException {
    SchemaMigrator migrator = withBrokenKey(db.dataSource(), "6,orders");
    ByteArrayOutputStream out = new ByteArrayOutputStream();

    assertThatThrownBy(
            () ->
                migrator.fixDuplicates(
                    new ByteArrayInputStream("1\nrenamed\n".getBytes(StandardCharsets.UTF_8)),
                    new PrintStream(out, true, StandardCharsets.UTF_8),
                    new ConsoleTable(false)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("The input ended before every group was fixed or skipped")
        .hasMessageContaining("Renames already made are kept");
    List<String> names = values("name");
    assertThat(Collections.frequency(names, "renamed")).isOne();
    assertThat(Collections.frequency(names, "orders")).isEqualTo(4);
  }

  private static List<String> sorted(List<String> values) {
    return values.stream().sorted().toList();
  }

  /**
   * Answers handed over one line per read, running {@code action} just before the line at index
   * {@code actionBefore} is first read, so the test can change the database at that moment.
   */
  private static final class ScriptedInput extends InputStream {
    private final List<String> lines;
    private final int actionBefore;
    private final Runnable action;
    private int next;
    private byte[] current = new byte[0];
    private int position;

    ScriptedInput(List<String> lines, int actionBefore, Runnable action) {
      this.lines = lines;
      this.actionBefore = actionBefore;
      this.action = action;
    }

    @Override
    public int read() {
      byte[] one = new byte[1];
      return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) {
      if (position == current.length) {
        if (next == lines.size()) {
          return -1;
        }
        if (next == actionBefore) {
          action.run();
        }
        current = (lines.get(next++) + "\n").getBytes(StandardCharsets.UTF_8);
        position = 0;
      }
      int count = Math.min(length, current.length - position);
      System.arraycopy(current, position, buffer, offset, count);
      position += count;
      return count;
    }
  }

  /** H2's trigger that appends an "x" to the new name, as a database-side rewrite would. */
  public static class RewriteName implements Trigger {
    private int name;

    @Override
    public void init(
        Connection connection,
        String schema,
        String trigger,
        String table,
        boolean before,
        int type)
        throws SQLException {
      try (ResultSet rs = connection.getMetaData().getColumns(null, schema, table, "NAME")) {
        rs.next();
        name = rs.getInt("ORDINAL_POSITION") - 1;
      }
    }

    @Override
    public void fire(Connection connection, Object[] oldRow, Object[] newRow) {
      newRow[name] = newRow[name] + "x";
    }
  }

  /**
   * V38 to V45, the shipped steps that lower-case and key the object-name lists, on rows that break
   * all eight keys ({@code db/unique-fixtures/<database>/V38.sql} holds them for every step): the
   * upgrade refuses, {@code --fix-duplicates} renames one row of each group, and the upgrade then
   * lower-cases every name and keys the lists. The fixture also holds names that differ in case in
   * different parents, a function and a model with one name, and staging tables with one name; none
   * of them collide.
   */
  @Test
  void namesAreLowercasedAndUnique() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "36");
    UpgradeTestUtils.executeStatements(
        db,
        UpgradeTestUtils.resource(
            UpgradeTestUtils.uniqueFixturesFolder(SchemaTrack.UNITY_CATALOG)
                + "/"
                + kind.folder()
                + "/V38.sql"));

    List<String> keys =
        List.of(
            "uc_catalogs (name)",
            "uc_credentials (name)",
            "uc_external_locations (name)",
            "uc_schemas (catalog_id, name)",
            "uc_tables (schema_id, name)",
            "uc_volumes (schema_id, name)",
            "uc_functions (schema_id, name)",
            "uc_registered_models (schema_id, name)");
    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .satisfies(
            e ->
                keys.forEach(
                    k ->
                        assertThat(e.getMessage())
                            .containsPattern("\\| " + Pattern.quote(k) + " +\\| +1 \\| +2 \\|")))
        .hasMessageNotContaining("uc_dependencies")
        .hasMessageNotContaining("uc_staging_tables");

    // A view whose recorded dependencies name the catalog, schema, table and function that the
    // answers rename (each group's second row): the fixer lists it before each of those renames.
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_tables (id, name, schema_id, type) VALUES (%s, 'Report', %s, 'VIEW')"
            .formatted(fixtureId(kind, 0x44), fixtureId(kind, 0x31)));
    String dependency =
        "INSERT INTO uc_dependencies (id, dependent_id, dependency_catalog, dependency_schema,"
            + " dependency_name, dependency_type, dependent_type)"
            + " VALUES (%s, %s, '%s', '%s', '%s', '%s', 'TABLE')";
    String[][] named = {
      {"main", "x", "y", "TABLE"},
      {"Main", "sales", "y", "TABLE"},
      {"Main", "Sales", "orders", "TABLE"},
      {"Main", "Sales", "calc", "FUNCTION"}
    };
    for (int i = 0; i < named.length; i++) {
      UpgradeTestUtils.execute(
          db,
          dependency.formatted(
              fixtureId(kind, 0x82 + i),
              fixtureId(kind, 0x44),
              named[i][0],
              named[i][1],
              named[i][2],
              named[i][3]));
    }

    String answers = "2\nrenamed\n".repeat(keys.size());
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream(answers.getBytes(StandardCharsets.UTF_8)),
                new PrintStream(out, true, StandardCharsets.UTF_8)))
        .isZero();
    String output = out.toString(StandardCharsets.UTF_8);
    for (String name : List.of("main", "Main.sales", "Main.Sales.orders", "Main.Sales.calc")) {
      assertThat(output).as(name).contains("These views name " + name + ". After the upgrade");
    }
    assertThat(output.split("Main\\.Sales\\.Report", -1)).hasSize(5);
    migrator.upgradeSchema();
    assertThat(migrator.state()).isEqualTo(SchemaMigrator.SchemaState.CURRENT);

    String[][] lowercased = {
      {"uc_catalogs", "name"},
      {"uc_credentials", "name"},
      {"uc_external_locations", "name"},
      {"uc_schemas", "name"},
      {"uc_tables", "name"},
      {"uc_volumes", "name"},
      {"uc_functions", "name"},
      {"uc_registered_models", "name"},
      {"uc_dependencies", "dependency_catalog"},
      {"uc_dependencies", "dependency_schema"},
      {"uc_dependencies", "dependency_name"},
      {"uc_staging_tables", "name"}
    };
    for (String[] column : lowercased) {
      assertThat(values(column[0], column[1]))
          .as(column[0] + "." + column[1])
          .isNotEmpty()
          .allMatch(v -> v.equals(Names.lower(v)));
    }
    // Names that differ in case in different parents, and across functions and models, stay.
    assertThat(values("uc_catalogs", "name")).containsExactlyInAnyOrder("renamed", "main", "other");
    assertThat(values("uc_schemas", "name")).containsExactlyInAnyOrder("renamed", "sales", "sales");
    assertThat(values("uc_tables", "name"))
        .containsExactlyInAnyOrder("renamed", "orders", "orders", "report");
    assertThat(values("uc_functions", "name"))
        .containsExactlyInAnyOrder("renamed", "calc", "shared");
    assertThat(values("uc_registered_models", "name"))
        .containsExactlyInAnyOrder("renamed", "model", "shared");
    assertThat(values("uc_staging_tables", "name")).containsExactly("orders", "orders");

    // Each list's key is on: the second of two rows of one scope cannot take the first's name.
    int[][] pairs = {
      {0x01, 0x02}, {0x11, 0x12}, {0x21, 0x22}, {0x31, 0x32},
      {0x41, 0x42}, {0x51, 0x52}, {0x61, 0x62}, {0x71, 0x72}
    };
    String[] tables = {
      "uc_catalogs",
      "uc_credentials",
      "uc_external_locations",
      "uc_schemas",
      "uc_tables",
      "uc_volumes",
      "uc_functions",
      "uc_registered_models"
    };
    for (int i = 0; i < tables.length; i++) {
      String rename = "UPDATE %s SET name = 'taken' WHERE id = %s";
      UpgradeTestUtils.execute(db, rename.formatted(tables[i], fixtureId(kind, pairs[i][0])));
      String clash = rename.formatted(tables[i], fixtureId(kind, pairs[i][1]));
      assertThatThrownBy(() -> UpgradeTestUtils.execute(db, clash))
          .as(tables[i])
          .hasCauseInstanceOf(SQLException.class)
          .satisfies(e -> assertThat(isUniqueViolation((SQLException) e.getCause())).isTrue());
    }
  }

  /**
   * A name that gets longer when lower-cased ({@code İ} becomes two characters) must be refused
   * before any step runs when the lower-cased name no longer fits its column, as a duplicate is.
   */
  @Test
  void schemaNameExpansionIsRefusedBeforeAnyStep() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "36");
    insertCatalog(kind, 1, "main", "NULL", "NULL", "NULL");
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_schemas (id, name, catalog_id) VALUES (%s, '%s', %s)"
            .formatted(id(kind, 2), "İ".repeat(128), id(kind, 1)));

    Throwable refused = catchThrowable(migrator::upgradeSchema);

    assertThat(migrator.recordedVersion()).isEqualTo("36");
    assertThat(refused)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("uc_schemas.name (255 characters): 1 value(s)")
        .hasMessageContaining("rename it with the previous release")
        .hasMessageNotContaining("Stop all servers");
  }

  /** A name that is exactly as long as its column once lower-cased (127 İ become 254) fits. */
  @Test
  void schemaNameThatFitsOnceLowercasedIsUpgraded() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "36");
    insertCatalog(kind, 1, "main", "NULL", "NULL", "NULL");
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_schemas (id, name, catalog_id) VALUES (%s, '%s', %s)"
            .formatted(id(kind, 2), "İ".repeat(127), id(kind, 1)));

    migrator.upgradeSchema();

    assertThat(rows("SELECT name FROM uc_schemas")).containsExactly("i̇".repeat(127));
  }

  /**
   * H2 measures a VARCHAR in UTF-16 units, PostgreSQL and MySQL in code points. 127 characters
   * outside the BMP then İ lower-case to 256 UTF-16 units but 129 code points, so only H2 refuses.
   */
  @Test
  void expansionIsMeasuredInTheDatabasesOwnLengthUnit() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "36");
    insertCatalog(kind, 1, "main", "NULL", "NULL", "NULL");
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_schemas (id, name, catalog_id) VALUES (%s, '%s', %s)"
            .formatted(id(kind, 2), "𝐀".repeat(127) + "İ", id(kind, 1)));

    if (kind == DatabaseKind.H2) {
      assertThat(catchThrowable(migrator::upgradeSchema))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("uc_schemas.name (255 characters): 1 value(s)");
      assertThat(migrator.recordedVersion()).isEqualTo("36");
    } else {
      migrator.upgradeSchema();
      assertThat(rows("SELECT name FROM uc_schemas")).containsExactly("𝐀".repeat(127) + "i̇");
    }
  }

  /** A value that only gets lower-cased, with no key, is refused too when it would not fit. */
  @Test
  void dependencyNameExpansionIsRefusedBeforeAnyStep() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "36");
    UpgradeTestUtils.execute(
        db,
        ("INSERT INTO uc_dependencies (id, dependent_id, dependency_catalog, dependency_schema,"
                + " dependency_name, dependency_type, dependent_type)"
                + " VALUES (%s, %s, 'main', 'sales', '%s', 'TABLE', 'TABLE')")
            .formatted(id(kind, 2), id(kind, 3), "İ".repeat(128)));
    insertStagingTable(kind, 4, "NULL");
    insertStagingTable(kind, 5, "NULL");
    // Staging names are not unique: two rows may share the over-long name.
    UpgradeTestUtils.execute(
        db, "UPDATE uc_staging_tables SET name = '%s'".formatted("İ".repeat(128)));
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_functions (id, name) VALUES (%s, '%s')"
            .formatted(id(kind, 6), "İ".repeat(128)));
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_tables (id, name, type) VALUES (%s, '%s', 'VIEW')"
            .formatted(id(kind, 7), "İ".repeat(128)));

    Throwable refused = catchThrowable(migrator::upgradeSchema);

    assertThat(migrator.recordedVersion()).isEqualTo("36");
    assertThat(refused)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("uc_dependencies.dependency_name (255 characters): 1 value(s)")
        .hasMessageContaining("uc_staging_tables.name (255 characters): 2 value(s)")
        .hasMessageContaining("uc_functions.name (255 characters): 1 value(s)")
        .hasMessageContaining("uc_tables.name (255 characters): 1 value(s)")
        // Each column says what to do: --fix-duplicates repairs none of them, and the previous
        // release cannot rename a function, a table or view, or a staging table.
        .hasMessageContaining("recreate the view that names it with a shorter name")
        .hasMessageContaining("the previous release cannot rename a function")
        .hasMessageContaining("the previous release cannot rename a table or view")
        .hasMessageContaining("then recreate the views that depend on it")
        .hasMessageContaining("UPDATE uc_staging_tables SET name")
        // The servers stop only for the SQL changes and the upgrade, not before an API rename.
        .hasMessageNotContaining("Stop all servers")
        .hasMessageContaining("stop every server only for the SQL changes and for the upgrade");

    // The printed staging repair, with its placeholders filled in for one of the two rows,
    // shortens that row and leaves the other as it is.
    Matcher repair =
        Pattern.compile("UPDATE uc_staging_tables SET name = <[^>]+> WHERE id = <[^>]+>")
            .matcher(refused.getMessage());
    assertThat(repair.find()).isTrue();
    UpgradeTestUtils.execute(
        db,
        repair.group().replaceFirst("<[^>]+>", "'shortened'").replaceFirst("<[^>]+>", id(kind, 4)));
    assertThat(rows("SELECT name FROM uc_staging_tables"))
        .containsExactlyInAnyOrder("shortened", "İ".repeat(128));

    // --check-schema reports the same refusal and fails, so it cannot say OK for a database that
    // --upgrade-schema then refuses.
    ByteArrayOutputStream checked = new ByteArrayOutputStream();
    assertThat(migrator.checkSchema(new PrintStream(checked, true, StandardCharsets.UTF_8)))
        .isOne();
    assertThat(checked.toString(StandardCharsets.UTF_8))
        .contains(
            "Existing values would be too long for their column once lower-cased",
            "uc_dependencies.dependency_name (255 characters): 1 value(s), the first İİİ");
  }

  /** The OpenSharing track's shared-object full names are refused when they would not fit. */
  @Test
  void sharedObjectNameExpansionIsRefusedBeforeAnyStep() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING);
    UpgradeTestUtils.migrateTo(db, migrator, "8");
    String now = "CURRENT_TIMESTAMP, CURRENT_TIMESTAMP";
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO os_shares (created_at, updated_at, id, name, owner_id) VALUES (%s, %s,"
                .formatted(now, id(kind, 1))
            + " 'share1', 'owner')");
    UpgradeTestUtils.execute(
        db,
        ("INSERT INTO os_shared_data_objects (created_at, updated_at, type, id, share_id,"
                + " full_name, shared_as_schema, shared_as_name)"
                + " VALUES (%s, 'TABLE', %s, %s, '%s', 's', 'a')")
            .formatted(now, id(kind, 2), id(kind, 1), "İ".repeat(257)));

    Throwable refused = catchThrowable(migrator::upgradeSchema);

    assertThat(migrator.recordedVersion()).isEqualTo("8");
    assertThat(refused)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("os_shared_data_objects.full_name (512 characters): 1 value(s)")
        .hasMessageContaining(
            "rename the Unity Catalog object it names, then remove it from the share and add it"
                + " again");
  }

  /**
   * The views listed before a rename are those that name the renamed row, not the row that keeps
   * the name, even on a MySQL database whose default collation ignores case (the documented
   * deployment is binary, but an upgraded database may not be).
   */
  @Test
  void dependentViewWarningSkipsViewsOfTheRowThatKeepsTheName() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    if (kind == DatabaseKind.MYSQL) {
      UpgradeTestUtils.execute(
          db, "ALTER DATABASE CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
    }
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "36");
    UpgradeTestUtils.executeStatements(
        db,
        UpgradeTestUtils.resource(
            UpgradeTestUtils.uniqueFixturesFolder(SchemaTrack.UNITY_CATALOG)
                + "/"
                + kind.folder()
                + "/V38.sql"));
    // The answers rename the catalog 'main'; 'Main' keeps its name. This view names only 'Main'.
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_tables (id, name, schema_id, type) VALUES (%s, 'Unrelated', %s, 'VIEW')"
            .formatted(fixtureId(kind, 0x45), fixtureId(kind, 0x31)));
    UpgradeTestUtils.execute(
        db,
        ("INSERT INTO uc_dependencies (id, dependent_id, dependency_catalog, dependency_schema,"
                + " dependency_name, dependency_type, dependent_type)"
                + " VALUES (%s, %s, 'Main', 'x', 'y', 'TABLE', 'TABLE')")
            .formatted(fixtureId(kind, 0x83), fixtureId(kind, 0x45)));

    String answers = "2\nrenamed\n".repeat(8);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream(answers.getBytes(StandardCharsets.UTF_8)),
                new PrintStream(out, true, StandardCharsets.UTF_8)))
        .isZero();
    assertThat(out.toString(StandardCharsets.UTF_8)).doesNotContain("Unrelated");
  }

  /**
   * OpenSharing's V9, a lower-casing with no key: the names of the objects in shares, stored in the
   * case a share update sent, are lower-case after the upgrade, as the server now stores them; two
   * of one share that differ only in case are refused and repaired first.
   */
  @Test
  void sharedObjectNamesAreLowercased() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.OPENSHARING);
    UpgradeTestUtils.migrateTo(db, migrator, "8");
    String now = "CURRENT_TIMESTAMP, CURRENT_TIMESTAMP";
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO os_shares (created_at, updated_at, id, name, owner_id) VALUES (%s, %s,"
                .formatted(now, id(kind, 1))
            + " 'share1', 'owner')");
    String object = "(%s, 'TABLE', %s, %s, '%s', 's', '%s')";
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO os_shared_data_objects (created_at, updated_at, type, id, share_id, full_name,"
            + " shared_as_schema, shared_as_name) VALUES "
            + object.formatted(now, id(kind, 2), id(kind, 1), "Main.Sales.Orders", "a")
            + ", "
            + object.formatted(now, id(kind, 3), id(kind, 1), "main.sales.users", "b")
            + ", "
            + object.formatted(now, id(kind, 4), id(kind, 1), "main.sales.orders", "c")
            // A capital sigma that ends a part lower-cases to ς, as the catalog's own name does,
            // and
            // so collides with the object stored as ας.
            + ", "
            + object.formatted(now, id(kind, 5), id(kind, 1), "ΑΣ.Sales.Files", "d")
            + ", "
            + object.formatted(now, id(kind, 6), id(kind, 1), "ας.sales.files", "e"));

    // Two objects of the share that differ only in case would collide once lower-cased.
    assertThatThrownBy(migrator::upgradeSchema)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("os_shared_data_objects (share_id, type, full_name)");
    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream(
                    "2\nrenamed\n2\nmain.sales.orders_old\n2\nmain.sales.files_old\n"
                        .getBytes(StandardCharsets.UTF_8)),
                new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)))
        .isZero();

    migrator.upgradeSchema();

    assertThat(migrator.state()).isEqualTo(SchemaMigrator.SchemaState.CURRENT);
    assertThat(values("os_shared_data_objects", "full_name"))
        .containsExactlyInAnyOrder(
            "main.sales.orders",
            "main.sales.orders_old",
            "main.sales.users",
            "ας.sales.files",
            "main.sales.files_old");
  }

  /**
   * V42 stopped right after its unique key's ALTER, which a database without transactional DDL (H2,
   * MySQL) has committed, and nothing recorded: the rerun finds the step's after-schema and records
   * it without running. Every lower-casing of the step must therefore come before that key.
   */
  @Test
  void stepStoppedAfterItsUniqueKeyIsStillLowercased() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    assumeTrue(kind != DatabaseKind.POSTGRESQL, "PostgreSQL rolls the stopped step back");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    UpgradeTestUtils.migrateTo(db, migrator, "36");
    UpgradeTestUtils.executeStatements(
        db,
        UpgradeTestUtils.resource(
            UpgradeTestUtils.uniqueFixturesFolder(SchemaTrack.UNITY_CATALOG)
                + "/"
                + kind.folder()
                + "/V38.sql"));
    String answers = "2\nrenamed\n".repeat(8);
    assertThat(
            migrator.fixDuplicates(
                new ByteArrayInputStream(answers.getBytes(StandardCharsets.UTF_8)),
                new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8)))
        .isZero();
    UpgradeTestUtils.migrateTo(db, migrator, "41");

    // Run V42 as Flyway does, and stop right after the ALTER of its unique key.
    try (Connection real = db.dataSource().getConnection()) {
      Connection stopping =
          (Connection)
              Proxy.newProxyInstance(
                  getClass().getClassLoader(),
                  new Class<?>[] {Connection.class},
                  (proxy, method, args) -> {
                    Object result = invoke(real, method, args);
                    if (!method.getName().equals("createStatement")) {
                      return result;
                    }
                    Statement statement = (Statement) result;
                    return Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {Statement.class},
                        (p, m, a) -> {
                          Object r = invoke(statement, m, a);
                          if (m.getName().equals("execute")) {
                            throw new SQLException("stopped after the unique key");
                          }
                          return r;
                        });
                  });
      Context context = mock(Context.class);
      when(context.getConnection()).thenReturn(stopping);
      assertThatThrownBy(() -> new V42__lowercase_and_unique_table_names().migrate(context))
          .hasMessage("stopped after the unique key");
    }

    migrator.upgradeSchema();
    assertThat(migrator.state()).isEqualTo(SchemaMigrator.SchemaState.CURRENT);
    for (String[] column :
        new String[][] {
          {"uc_dependencies", "dependency_catalog"},
          {"uc_dependencies", "dependency_schema"},
          {"uc_dependencies", "dependency_name"},
          {"uc_staging_tables", "name"}
        }) {
      assertThat(values(column[0], column[1]))
          .as(column[0] + "." + column[1])
          .isNotEmpty()
          .allMatch(v -> v.equals(Names.lower(v)));
    }
  }

  /**
   * A new shared-object name is a full name the sharing server can resolve, catalog.schema.table:
   * any other value would make every read of its share fail.
   */
  @ParameterizedTest
  @CsvSource({
    "cat.sales.orders_old, true",
    "renamed, false",
    "cat.orders, false",
    "cat..orders, false",
    "cat.sales.orders.old, false",
    "cat.sales.orders old, false",
    "' ', false"
  })
  void sharedObjectNamesAreFullNames(String value, boolean valid) {
    assertThat(UniqueKeys.validate("shared-object-name", value))
        .as(value)
        .matches(reason -> (reason == null) == valid);
  }

  /** Calls {@code method} on {@code target}, as the caller of a proxy sees its own exceptions. */
  private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  /** The id that the V38 fixture gives its row {@code n}. */
  private static String fixtureId(DatabaseKind kind, int n) {
    return kind == DatabaseKind.MYSQL
        ? "UNHEX('%08x000000000000000000000000')".formatted(n)
        : "'%08x-0000-0000-0000-000000000000'".formatted(n);
  }

  /**
   * The refusal lists at most 10 duplicate groups of a key and counts the rest, for a key the
   * database groups (V1002) and one that is grouped in Java because it lower-cases (V1003).
   */
  @ParameterizedTest
  @CsvSource({"1002,name", "1003,tag"})
  void refusalListsTenGroupsAndCountsTheRest(String step, String column) {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator =
        UpgradeTestUtils.withUniqueTestSteps(db.dataSource(), SchemaTrack.UNITY_CATALOG);
    table = SchemaTrack.UNITY_CATALOG.tablePrefix() + "unique_test";
    UpgradeTestUtils.migrateTo(
        db, migrator, migrator.steps().get(migrator.steps().indexOf(step) - 1));
    // 11 groups of two rows each, on top of the fixture's own.
    for (int group = 0; group < 11; group++) {
      for (int row = 0; row < 2; row++) {
        UpgradeTestUtils.execute(
            db,
            "INSERT INTO %s (id, parent_id, name, tag) VALUES (%s, %s, '%s', '%s')"
                .formatted(
                    table,
                    id(kind, 1000 + group * 2 + row),
                    id(kind, 500 + group),
                    column.equals("name") ? "dup" : "n" + row,
                    column.equals("tag") ? (row == 0 ? "DUP" : "dup") : "t" + row));
      }
    }

    String message =
        org.assertj.core.api.Assertions.catchThrowable(migrator::upgradeSchema).getMessage();
    assertThat(message.lines().filter(l -> l.startsWith("    " + column + " ")).count())
        .isEqualTo(10);
    assertThat(message).containsPattern("    and \\d+ more groups");
  }

  /** A stored value with a line break or an escape stays on its example line, as in a cell. */
  @Test
  void refusalKeepsEachExampleOnOneLine() throws SQLException {
    DatabaseKind kind = DatabaseKind.of(db.dataSource());
    SchemaMigrator migrator = withBrokenKey(db.dataSource());
    String hostile = "bad\nname\u001b[31m\u009b";
    for (int row = 0; row < 2; row++) {
      UpgradeTestUtils.execute(
          db,
          "INSERT INTO uc_unique_test (id, parent_id, name) VALUES (%s, %s, '%s')"
              .formatted(id(kind, 900 + row), id(kind, 900), hostile));
    }

    String message = catchThrowable(migrator::upgradeSchema).getMessage();

    assertThat(message)
        .contains("bad name ")
        .doesNotContain("\u001b")
        .doesNotContain("\u009b")
        .doesNotContain("bad\n");
  }

  /** The statements that make the database append an "x" to every name an UPDATE sets. */
  private static List<String> rewriteTrigger(DatabaseKind kind) {
    return switch (kind) {
      case H2 ->
          List.of(
              "CREATE TRIGGER uc_unique_rewrite BEFORE UPDATE ON uc_unique_test FOR EACH ROW"
                  + " CALL \""
                  + RewriteName.class.getName()
                  + "\"");
      case POSTGRESQL ->
          List.of(
              "CREATE FUNCTION uc_unique_rewrite() RETURNS trigger AS $$ BEGIN NEW.name :="
                  + " NEW.name || 'x'; RETURN NEW; END $$ LANGUAGE plpgsql",
              "CREATE TRIGGER uc_unique_rewrite BEFORE UPDATE ON uc_unique_test FOR EACH ROW"
                  + " EXECUTE FUNCTION uc_unique_rewrite()");
      case MYSQL ->
          List.of(
              "CREATE TRIGGER uc_unique_rewrite BEFORE UPDATE ON uc_unique_test FOR EACH ROW"
                  + " SET NEW.name = CONCAT(NEW.name, 'x')");
    };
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

  /** A catalog whose owner, created_by and updated_by are SQL literals. */
  private void insertCatalog(
      DatabaseKind kind, int n, String name, String owner, String createdBy, String updatedBy) {
    UpgradeTestUtils.execute(
        db,
        "INSERT INTO uc_catalogs (id, name, owner, created_by, updated_by) VALUES (%s, '%s', %s, %s, %s)"
            .formatted(id(kind, n), name, owner, createdBy, updatedBy));
  }

  /** Every column of the database, as table.column, lower-cased. */
  private List<String> columns() throws SQLException {
    List<String> columns = new ArrayList<>();
    try (Connection connection = db.dataSource().getConnection()) {
      DatabaseMetaData metaData = connection.getMetaData();
      try (ResultSet rs =
          metaData.getColumns(
              connection.getCatalog(),
              SchemaMigrator.exactPattern(metaData, connection.getSchema()),
              null,
              null)) {
        while (rs.next()) {
          columns.add(
              (rs.getString("TABLE_NAME") + "." + rs.getString("COLUMN_NAME"))
                  .toLowerCase(Locale.ROOT));
        }
      }
    }
    return columns;
  }

  private void insertStagingTable(DatabaseKind kind, int n, String createdBy) {
    UpgradeTestUtils.execute(
        db,
        ("INSERT INTO uc_staging_tables (id, name, staging_location, created_by,"
                + " num_cleanup_retries, purge_state, stage_committed, accessed_at, created_at)"
                + " VALUES (%s, 't%d', 's3://bucket/t%d', %s, 0, 0, FALSE, CURRENT_TIMESTAMP,"
                + " CURRENT_TIMESTAMP)")
            .formatted(id(kind, n), n, n, createdBy));
  }

  /** Each row of {@code query}, its columns joined by {@code |}. */
  private List<String> rows(String query) throws SQLException {
    List<String> rows = new ArrayList<>();
    try (Connection connection = db.dataSource().getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(query)) {
      int columns = rs.getMetaData().getColumnCount();
      while (rs.next()) {
        List<String> row = new ArrayList<>();
        for (int i = 1; i <= columns; i++) {
          row.add(String.valueOf(rs.getString(i)));
        }
        rows.add(String.join("|", row));
      }
    }
    return rows;
  }

  private List<String> values(String column) throws SQLException {
    return values(table, column);
  }

  private List<String> values(String table, String column) throws SQLException {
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
