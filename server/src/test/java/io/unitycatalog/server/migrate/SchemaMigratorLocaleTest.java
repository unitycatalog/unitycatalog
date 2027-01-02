package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.unitycatalog.server.migrate.SchemaMigrator.SchemaState;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.testdatabase.TestDatabases;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.Test;

/** The steps do the same whatever the JVM's default locale. */
class SchemaMigratorLocaleTest {

  /**
   * Sets up an empty database, and checks, repairs and upgrades one from before step 25, the first
   * that looks up a CHECK constraint. In Turkish and Azerbaijani, lowercasing I gives a dotless i,
   * and H2's LOWER() follows the default locale.
   */
  @Test
  void setsUpAndUpgradesInEveryLocale() {
    PrintStream out = new PrintStream(OutputStream.nullOutputStream());
    Locale previous = Locale.getDefault();
    try {
      for (String tag : List.of("tr-TR", "az-AZ", "en-US")) {
        Locale.setDefault(Locale.forLanguageTag(tag));
        try (TestDatabase empty = TestDatabases.newEmptyDatabase();
            TestDatabase older = TestDatabases.newEmptyDatabase()) {
          assumeTrue(
              empty.jdbcUrl().startsWith("jdbc:h2:"), "only H2's LOWER() follows the JVM's locale");
          SchemaMigrator setup = new SchemaMigrator(empty.dataSource());
          assertThat(setup.upgradeSchema())
              .as(tag)
              .isEqualTo(SchemaMigratorTest.releaseSteps(setup));
          assertThat(setup.state()).as(tag).isEqualTo(SchemaState.CURRENT);

          UpgradeTestUtils.migrateTo(older, "23");
          SchemaMigrator upgrade = new SchemaMigrator(older.dataSource());
          assertThat(upgrade.checkSchema(out)).as(tag).isZero();
          assertThat(upgrade.fixDuplicates(InputStream.nullInputStream(), out)).as(tag).isZero();
          upgrade.upgradeSchema();
          assertThat(upgrade.state()).as(tag).isEqualTo(SchemaState.CURRENT);
        }
      }
    } finally {
      Locale.setDefault(previous);
    }
  }
}
