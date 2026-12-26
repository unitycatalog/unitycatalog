package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.migrate.SchemaMigrator.SchemaState;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.testdatabase.TestDatabases;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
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

  /** The three commands of an operator who upgrades a database from before step 25. */
  @Test
  void checksRepairsAndUpgradesAnOlderDatabase() {
    UpgradeTestUtils.migrateTo(db, "23");
    SchemaMigrator migrator = new SchemaMigrator(db.dataSource());
    PrintStream out = new PrintStream(OutputStream.nullOutputStream());

    assertThat(migrator.checkSchema(out)).isZero();
    assertThat(migrator.fixDuplicates(InputStream.nullInputStream(), out)).isZero();
    migrator.upgradeSchema();

    assertThat(migrator.state()).isEqualTo(SchemaState.CURRENT);
    assertThat(Locale.getDefault()).isEqualTo(Locale.forLanguageTag("tr-TR"));
  }

  /**
   * Two databases set up at once in one process. The first run waits, inside its run, for the
   * second one to begin, and the second goes on only when the first has ended. The first must not
   * put the Turkish locale back under the second.
   */
  @Test
  void runsOnTwoDatabasesAtOnceKeepTheLocale() throws Exception {
    CountDownLatch firstRuns = new CountDownLatch(1);
    CountDownLatch secondRuns = new CountDownLatch(1);
    CountDownLatch firstEnded = new CountDownLatch(1);
    AtomicReference<Runnable> firstHook = new AtomicReference<>();
    AtomicReference<Runnable> secondHook = new AtomicReference<>();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try (TestDatabase other = TestDatabases.newEmptyDatabase()) {
      SchemaMigrator first = new SchemaMigrator(onNextConnection(db.dataSource(), firstHook));
      SchemaMigrator second = new SchemaMigrator(onNextConnection(other.dataSource(), secondHook));
      firstHook.set(
          () -> {
            firstRuns.countDown();
            // Runs that take turns never get the second one here, so this wait times out.
            await(secondRuns, 2);
          });
      secondHook.set(
          () -> {
            secondRuns.countDown();
            await(firstEnded, 300);
          });

      Future<Integer> firstRun = executor.submit(first::upgradeSchema);
      assertThat(firstRuns.await(300, TimeUnit.SECONDS)).isTrue();
      Future<Integer> secondRun = executor.submit(second::upgradeSchema);
      firstRun.get(300, TimeUnit.SECONDS);
      firstEnded.countDown();
      secondRun.get(300, TimeUnit.SECONDS);

      assertThat(second.state()).isEqualTo(SchemaState.CURRENT);
      assertThat(Locale.getDefault()).isEqualTo(Locale.forLanguageTag("tr-TR"));
    } finally {
      executor.shutdownNow();
    }
  }

  /** {@code real}, but runs and clears {@code hook} before it gives out the next connection. */
  private static DataSource onNextConnection(DataSource real, AtomicReference<Runnable> hook) {
    return UpgradeTestUtils.proxy(
        DataSource.class,
        (proxy, method, args) -> {
          Runnable next = hook.getAndSet(null);
          if (next != null) {
            next.run();
          }
          return method.invoke(real, args);
        });
  }

  private static void await(CountDownLatch latch, int seconds) {
    try {
      latch.await(seconds, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
