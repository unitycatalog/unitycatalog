package io.unitycatalog.server.testdatabase;

import static org.assertj.core.api.Assertions.fail;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.unitycatalog.server.migrate.SchemaMigrator;
import io.unitycatalog.server.migrate.SchemaTrack;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.utils.ServerProperties;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;

/**
 * One test's database on the selected backend. {@link #close()} closes every configurator opened
 * through it, then removes the database, even if closing one fails.
 */
public final class TestDatabase implements AutoCloseable {

  private final String driver;
  private final String url;
  private final String user;
  private final String password;
  private final Runnable release;
  private final List<HibernateConfigurator> openedConfigurators = new ArrayList<>();
  private HibernateConfigurator defaultConfigurator;
  private HibernateConfigurator openSharingConfigurator;
  private HikariDataSource dataSource;

  TestDatabase(String driver, String url, String user, String password, Runnable release) {
    this.driver = driver;
    this.url = url;
    this.user = user;
    this.password = password;
    this.release = release;
  }

  public String jdbcUrl() {
    return url;
  }

  /** A small connection pool on this database, closed by {@link #close()}. */
  public synchronized DataSource dataSource() {
    if (dataSource == null) {
      HikariConfig config = new HikariConfig();
      config.setDriverClassName(driver);
      config.setJdbcUrl(url);
      config.setUsername(user);
      config.setPassword(password);
      // Room for the concurrent-run test: the test's lock, two waiting runs and one more
      // connection.
      config.setMaximumPoolSize(4);
      dataSource = new HikariDataSource(config);
    }
    return dataSource;
  }

  /**
   * The server's Hibernate properties pointed at this database, with {@code hbm2ddl.auto=none}: the
   * migration steps own the schema.
   */
  public Properties hibernateProperties() {
    Properties properties =
        HibernateConfigurator.setupHibernateProperties(new ServerProperties(new Properties()));
    properties.setProperty("hibernate.connection.driver_class", driver);
    properties.setProperty("hibernate.connection.url", url);
    properties.setProperty("hibernate.connection.username", user);
    properties.setProperty("hibernate.connection.password", password);
    properties.setProperty("hibernate.hbm2ddl.auto", "none");
    return properties;
  }

  /**
   * {@link #hibernateProperties()} with connections that give up waiting for a row lock after
   * {@code millis} (rounded up to whole seconds on MySQL, at least 1). The timeout is set on the
   * URL, not with {@code SET}: a PostgreSQL {@code SET} is undone when its transaction rolls back.
   */
  public Properties hibernatePropertiesWithLockTimeout(int millis) {
    Properties properties = hibernateProperties();
    properties.setProperty(
        "hibernate.connection.url",
        url
            + switch (SupportedDatabase.selected()) {
              case H2 -> ";LOCK_TIMEOUT=" + millis;
              case POSTGRES_18 -> "?options=-c%20lock_timeout%3D" + millis;
              case MYSQL_8 -> "?sessionVariables=innodb_lock_wait_timeout=" + (millis + 999) / 1000;
            });
    return properties;
  }

  /** The default configurator on this database, opened on first use; {@link #close()} closes it. */
  public synchronized HibernateConfigurator hibernateConfigurator() {
    if (defaultConfigurator == null) {
      defaultConfigurator = openHibernateConfigurator(hibernateProperties());
    }
    return defaultConfigurator;
  }

  public SessionFactory sessionFactory() {
    return hibernateConfigurator().getSessionFactory();
  }

  /**
   * As on a server with server.opensharing.enabled: runs OpenSharing's schema steps on this
   * database and opens a configurator that also maps OpenSharing's entities, both on first use;
   * {@link #close()} closes it.
   */
  public synchronized HibernateConfigurator openSharingHibernateConfigurator() {
    if (openSharingConfigurator == null) {
      new SchemaMigrator(dataSource(), SchemaTrack.OPENSHARING).upgradeSchema();
      openSharingConfigurator = openHibernateConfigurator(hibernateProperties(), true);
    }
    return openSharingConfigurator;
  }

  /** A configurator built from {@code hibernateProperties} that {@link #close()} closes. */
  public HibernateConfigurator openHibernateConfigurator(Properties hibernateProperties) {
    return openHibernateConfigurator(hibernateProperties, false);
  }

  /**
   * The same, also mapping OpenSharing's entities with {@code openSharingEnabled}, as a server with
   * server.opensharing.enabled does.
   */
  public HibernateConfigurator openHibernateConfigurator(
      Properties hibernateProperties, boolean openSharingEnabled) {
    HibernateConfigurator configurator =
        new HibernateConfigurator(hibernateProperties, openSharingEnabled);
    openedConfigurators.add(configurator);
    return configurator;
  }

  /**
   * A session factory on this database whose connections give up waiting for a lock quickly (50 ms;
   * 1 s on MySQL, its minimum). {@link #close()} closes it.
   */
  public SessionFactory impatientSessionFactory() {
    Properties impatient = hibernateProperties();
    impatient.setProperty("hibernate.hbm2ddl.auto", "none");
    // Set on the URL, not with SET: a PostgreSQL SET is undone when its transaction rolls back.
    impatient.setProperty(
        "hibernate.connection.url",
        url
            + switch (SupportedDatabase.selected()) {
              case H2 -> ";LOCK_TIMEOUT=50";
              case POSTGRES_18 -> "?options=-c%20lock_timeout%3D50";
              case MYSQL_8 -> "?sessionVariables=innodb_lock_wait_timeout=1";
            });
    return openHibernateConfigurator(impatient).getSessionFactory();
  }

  /**
   * Whether some connection to this database is blocked waiting for a row lock that another
   * connection holds. Tests poll this to know a racing operation has reached its lock, instead of
   * sleeping. On MySQL, {@code performance_schema.data_lock_waits} covers the whole server, not
   * only this database, so this holds only while server tests run one at a time.
   */
  public boolean hasLockWaiter() {
    String query =
        switch (SupportedDatabase.selected()) {
          case H2 ->
              "SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS WHERE BLOCKER_ID IS NOT NULL";
          case POSTGRES_18 ->
              "SELECT COUNT(*) FROM pg_stat_activity"
                  + " WHERE datname = current_database() AND wait_event_type = 'Lock'";
          // Not information_schema.innodb_trx: it is cached for up to 100 ms, so a poll right
          // after a release can still report the previous wait.
          case MYSQL_8 -> "SELECT COUNT(*) FROM performance_schema.data_lock_waits";
        };
    try (Connection connection = DriverManager.getConnection(url, user, password);
        Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery(query)) {
      result.next();
      return result.getInt(1) > 0;
    } catch (SQLException e) {
      throw new IllegalStateException("Could not look for blocked connections on " + url, e);
    }
  }

  /**
   * Waits up to 30 seconds until {@code operation} finished or some connection waits for a row
   * lock, and fails if neither happens.
   */
  public void awaitLockWaitOrDone(Future<?> operation) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!operation.isDone() && !hasLockWaiter()) {
      if (System.nanoTime() > deadline) {
        fail("The operation neither finished nor waited for a lock");
      }
      Thread.sleep(100);
    }
  }

  /**
   * Races {@code operation} against an uncommitted write. {@code heldWrite} runs in a raw session
   * and is flushed, so its row locks stay held; {@code operation} then runs on another thread. Once
   * the database reports a connection blocked on a row lock, the held write commits and the
   * operation's result is returned (or its exception rethrown). Fails if the operation finishes
   * without ever waiting for the lock, since the test would then not exercise the race.
   */
  public <T> T runBlockedByHeldWrite(Consumer<Session> heldWrite, Callable<T> operation)
      throws Exception {
    return runBlockedByHeldWrite(heldWrite, () -> {}, operation);
  }

  /**
   * Runs {@code beforeRelease} after the operation waits for the lock and before it is released.
   */
  public <T> T runBlockedByHeldWrite(
      Consumer<Session> heldWrite, Runnable beforeRelease, Callable<T> operation) throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Session held = sessionFactory().openSession()) {
      Transaction transaction = held.beginTransaction();
      heldWrite.accept(held);
      held.flush();
      Future<T> result = executor.submit(operation);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!hasLockWaiter()) {
        if (result.isDone() || System.nanoTime() > deadline) {
          transaction.rollback();
          if (result.isDone()) {
            // Surface an unrelated early failure instead of reporting a missed lock wait.
            try {
              result.get();
            } catch (ExecutionException e) {
              throw unwrap(e);
            }
          }
          fail("The operation did not wait for the held write's lock");
        }
        // Poll gently: on MySQL, reading the lock tables every few milliseconds stalls the very
        // statement being waited for.
        Thread.sleep(100);
      }
      beforeRelease.run();
      transaction.commit();
      try {
        return result.get(30, TimeUnit.SECONDS);
      } catch (ExecutionException e) {
        throw unwrap(e);
      }
    } finally {
      executor.shutdownNow();
    }
  }

  /** Sets one column of the {@code entity} row {@code id} in {@code session}, for a held write. */
  public static void setColumn(
      Session session, Class<?> entity, UUID id, String attribute, Object value) {
    session
        .createMutationQuery(
            "update " + entity.getSimpleName() + " set " + attribute + " = :value where id = :id")
        .setParameter("value", value)
        .setParameter("id", id)
        .executeUpdate();
  }

  /** Deletes the {@code entity} row {@code id} in {@code session}, for a held write. */
  public static void deleteRow(Session session, Class<?> entity, UUID id) {
    session
        .createMutationQuery("delete from " + entity.getSimpleName() + " where id = :id")
        .setParameter("id", id)
        .executeUpdate();
  }

  /**
   * Takes a shared lock on the {@code entity} row {@code id} in {@code session}, as a create does
   * on its parent.
   */
  public static void lockShared(Session session, Class<?> entity, UUID id) {
    session
        .createSelectionQuery("from " + entity.getSimpleName() + " where id = :id", entity)
        .setParameter("id", id)
        .setHibernateLockMode(LockMode.PESSIMISTIC_READ)
        .getSingleResult();
  }

  /** How many {@code entity} rows have {@code parentId} as their {@code parentAttribute}. */
  public long countChildren(Class<?> entity, String parentAttribute, UUID parentId) {
    try (Session session = sessionFactory().openSession()) {
      return session
          .createSelectionQuery(
              "select count(*) from "
                  + entity.getSimpleName()
                  + " where "
                  + parentAttribute
                  + " = :parentId",
              Long.class)
          .setParameter("parentId", parentId)
          .getSingleResult();
    }
  }

  @Override
  public void close() {
    try {
      RuntimeException failure = null;
      for (int i = openedConfigurators.size() - 1; i >= 0; i--) {
        try {
          openedConfigurators.get(i).close();
        } catch (RuntimeException e) {
          if (failure == null) {
            failure = e;
          } else {
            failure.addSuppressed(e);
          }
        }
      }
      if (failure != null) {
        throw failure;
      }
    } finally {
      openedConfigurators.clear();
      defaultConfigurator = null;
      openSharingConfigurator = null;
      try {
        if (dataSource != null) {
          dataSource.close();
        }
      } finally {
        dataSource = null;
        release.run();
      }
    }
  }

  /** The operation's own exception, not the executor's wrapper. */
  private static Exception unwrap(ExecutionException e) {
    return e.getCause() instanceof Exception cause ? cause : e;
  }
}
