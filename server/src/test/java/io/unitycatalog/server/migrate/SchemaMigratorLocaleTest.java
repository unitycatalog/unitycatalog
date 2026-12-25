package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.migrate.SchemaMigrator.SchemaState;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.util.Locale;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The steps do the same whatever the JVM's default locale. */
class SchemaMigratorLocaleTest {

  @TempDatabase(empty = true)
  TestDatabase db;

  private Locale previous;

  @BeforeEach
  void useTurkishLocale() {
    // In Turkish, lowercasing I gives a dotless i, and H2's LOWER() follows the default locale.
    previous = Locale.getDefault();
    Locale.setDefault(Locale.forLanguageTag("tr-TR"));
  }

  @AfterEach
  void restoreLocale() {
    Locale.setDefault(previous);
  }

  @Test
  void setsUpAnEmptyDatabase() {
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    assertThat(migrator.upgradeSchema()).isEqualTo(SchemaMigratorTest.releaseSteps(migrator));
    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
    // The default locale is restored afterwards.
    assertThat(Locale.getDefault()).isEqualTo(Locale.forLanguageTag("tr-TR"));
  }
}
