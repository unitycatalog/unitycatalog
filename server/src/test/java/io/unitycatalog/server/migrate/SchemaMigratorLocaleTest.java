package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.migrate.SchemaMigrator.SchemaState;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The steps do the same whatever the JVM's default locale, and leave that locale alone. */
class SchemaMigratorLocaleTest {

  private static final Locale TURKISH = Locale.forLanguageTag("tr-TR");

  @TempDatabase(empty = true)
  TestDatabase db;

  private Locale previous;

  /** The JVM's default locales at each use of the database, which other threads would see too. */
  private final Set<Locale> localesDuringRuns = ConcurrentHashMap.newKeySet();

  @BeforeEach
  void useTurkishLocale() {
    // In Turkish, lowercasing I gives a dotless i, and H2's LOWER() follows the default locale.
    previous = Locale.getDefault();
    Locale.setDefault(TURKISH);
  }

  @AfterEach
  void restoreLocale() {
    Locale.setDefault(previous);
  }

  @Test
  void setsUpAnEmptyDatabase() {
    SchemaMigrator migrator = new SchemaMigrator(recordingLocales(db.dataSource()));
    assertThat(migrator.upgradeSchema()).isEqualTo(SchemaMigratorTest.releaseSteps(migrator));
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
    assertThat(localesDuringRuns).containsExactly(TURKISH);
  }

  /** The three commands of an operator who upgrades a database from before step 25. */
  @Test
  void checksRepairsAndUpgradesAnOlderDatabase() {
    UpgradeTestUtils.migrateTo(db, "23");
    SchemaMigrator migrator = new SchemaMigrator(recordingLocales(db.dataSource()));
    PrintStream out = new PrintStream(OutputStream.nullOutputStream());

    assertThat(migrator.checkSchema(out)).isZero();
    assertThat(migrator.fixDuplicates(InputStream.nullInputStream(), out)).isZero();
    migrator.upgradeSchema();

    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
    assertThat(localesDuringRuns).containsExactly(TURKISH);
  }

  private DataSource recordingLocales(DataSource real) {
    return UpgradeTestUtils.proxy(
        DataSource.class,
        (proxy, method, args) -> {
          localesDuringRuns.add(Locale.getDefault());
          return method.invoke(real, args);
        });
  }
}
