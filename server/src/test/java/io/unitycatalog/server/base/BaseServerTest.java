package io.unitycatalog.server.base;

import static org.assertj.core.api.Assertions.assertThat;

import com.linecorp.armeria.server.ServerPortBindException;
import io.unitycatalog.server.UnityCatalogServer;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.security.SecurityConfiguration;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;
import java.util.stream.Stream;
import lombok.SneakyThrows;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.event.service.spi.EventListenerRegistry;
import org.hibernate.event.spi.EventType;
import org.hibernate.event.spi.PreInsertEvent;
import org.hibernate.event.spi.PreInsertEventListener;
import org.hibernate.event.spi.PreUpdateEvent;
import org.hibernate.event.spi.PreUpdateEventListener;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;

public abstract class BaseServerTest {

  public static final ServerConfig serverConfig = new ServerConfig("http://localhost", "");

  private static final int MAX_START_ATTEMPTS = 3;

  protected ServerConfig observabilityServerConfig;
  protected boolean observabilityEnabled;
  protected UnityCatalogServer unityCatalogServer;
  protected Properties serverProperties;
  protected HibernateConfigurator hibernateConfigurator;

  /** This test's database on the backend selected by UC_TEST_DATABASE. */
  @TempDatabase protected TestDatabase testDatabase;

  protected CloudCredentialVendor cloudCredentialVendor;

  // All test data should be written under this directory. It will be cleaned up.
  @TempDir protected Path testDirectoryRoot;
  // The storage root URL for managed tables to be set in server properties.
  protected String tableStorageRoot;

  /**
   * The server's configuration folder for this test, used instead of the shared {@code etc/conf}
   * because the server reads, and may generate, its signing keys there.
   */
  @TempDir protected Path configurationFolder;

  /** Signing keys generated once per JVM and copied into each test's configuration folder. */
  private static Path signingKeysFolder;

  /**
   * This function should be overriden if the test wants to start UC server to take emulated cloud
   * path as managed storage. The emulated cloud FS is provided by subclasses of
   * CredentialTestFileSystem.
   */
  protected String managedStorageCloudScheme() {
    // By default, just use local FS for managed storage.
    return "file";
  }

  /** Returns string of the emulated cloud URL (or just the absolute local path) for a local path */
  protected String getManagedStorageCloudPath(Path localPath) {
    String localPathString;
    localPathString = localPath.toAbsolutePath().normalize().toString();
    String scheme = managedStorageCloudScheme();
    if (scheme.equals("file")) {
      return "file://" + localPathString;
    } else {
      return scheme + "://test-bucket0" + localPathString;
    }
  }

  protected void setUpProperties() {
    serverProperties = new Properties();
    serverProperties.setProperty(Property.SERVER_ENV.getKey(), "test");
    serverProperties.setProperty(Property.INCLUDE_STACK_TRACE_IN_ERROR.getKey(), "true");
    tableStorageRoot = getManagedStorageCloudPath(testDirectoryRoot);
    serverProperties.setProperty(Property.TABLE_STORAGE_ROOT.getKey(), tableStorageRoot);
    serverProperties.setProperty(
        Property.EXTERNAL_LOCAL_ROOTS.getKey(), testDirectoryRoot.toString());
  }

  /**
   * Sets the key that encrypts the secrets of {@code s3_compatible_access_key} credentials, which a
   * server needs to create them. Unset by default, as on a server; call it from {@link
   * #setUpProperties()} in tests that need it.
   */
  protected void setCredentialEncryptionKey() {
    serverProperties.setProperty(
        Property.CREDENTIAL_ENCRYPTION_KEY.getKey(), TestUtils.CREDENTIAL_ENCRYPTION_KEY);
  }

  protected void setUpCredentialOperations(ServerProperties serverProperties) {}

  /**
   * Subclasses can override this to decorate the server's {@link FileOperations}, e.g. to map cloud
   * storage to local files for Iceberg tests. Returns the instance unchanged by default.
   */
  protected FileOperations decorateFileOperations(FileOperations fileOperations) {
    return fileOperations;
  }

  @SneakyThrows
  @BeforeEach
  public void setUp() {
    if (unityCatalogServer != null) {
      throw new IllegalStateException(
          "setUp() ran twice in one test, starting a second server: override setUp() instead of "
              + "calling it from another @BeforeEach method");
    }
    if (serverConfig == null) {
      throw new IllegalArgumentException("Server config is required");
    }
    if (serverConfig.getServerUrl() == null) {
      throw new IllegalArgumentException("Server URL is required");
    }
    if (serverConfig.getAuthToken() == null) {
      throw new IllegalArgumentException("Auth token is required");
    }
    if (serverConfig.getServerUrl().contains("localhost")) {
      System.out.println("Running tests on localhost..");
      Files.createDirectories(testDirectoryRoot);

      setUpProperties();
      ServerProperties initServerProperties = new ServerProperties(serverProperties);
      setUpCredentialOperations(initServerProperties);
      hibernateConfigurator =
          initServerProperties.isOpenSharingEnabled()
              ? testDatabase.openSharingHibernateConfigurator()
              : testDatabase.hibernateConfigurator();
      copySigningKeys(configurationFolder);
      startServerOnFreePorts(initServerProperties);
    }
  }

  /**
   * Copies this JVM's signing keys into {@code target}, generating them on first use. Saves the RSA
   * key generation the server would otherwise do for every test.
   */
  private static synchronized void copySigningKeys(Path target) throws IOException {
    if (signingKeysFolder == null) {
      Path folder = Files.createTempDirectory("uc-test-keys");
      new SecurityConfiguration(folder);
      folder.toFile().deleteOnExit();
      try (Stream<Path> keys = Files.list(folder)) {
        keys.forEach(key -> key.toFile().deleteOnExit());
      }
      signingKeysFolder = folder;
    }
    try (Stream<Path> keys = Files.list(signingKeysFolder)) {
      for (Path key : keys.toList()) {
        Files.copy(key, target.resolve(key.getFileName()));
      }
    }
  }

  /**
   * Stops the server and starts a new one on the same database and configuration folder, with the
   * current {@link #serverProperties}.
   */
  protected void restartServer() throws IOException {
    tearDown();
    startServerOnFreePorts(new ServerProperties(serverProperties));
  }

  /**
   * Starts the server on a random API port, plus a second random port for optional observability.
   * The ports are only free when chosen, so another process can bind one before the server does;
   * that start is retried with fresh ports.
   */
  private void startServerOnFreePorts(ServerProperties initServerProperties) throws IOException {
    for (int attempt = 1; ; attempt++) {
      int[] ports = findTwoAvailablePorts();
      int port = ports[0];
      int observabilityPort = ports[1];
      UnityCatalogServer.Builder serverBuilder =
          UnityCatalogServer.builder()
              .port(port)
              .serverProperties(initServerProperties)
              .hibernateConfigurator(hibernateConfigurator)
              .credentialOperations(cloudCredentialVendor)
              .fileOperationsDecorator(this::decorateFileOperations)
              .configurationFolder(configurationFolder);
      if (observabilityEnabled) {
        serverBuilder.observabilityPort(observabilityPort);
      }
      unityCatalogServer = serverBuilder.build();
      try {
        unityCatalogServer.start();
      } catch (CompletionException e) {
        unityCatalogServer.close();
        unityCatalogServer = null;
        if (!(e.getCause() instanceof ServerPortBindException) || attempt == MAX_START_ATTEMPTS) {
          throw e;
        }
        continue;
      }
      serverConfig.setServerUrl("http://localhost:" + port);
      observabilityServerConfig = new ServerConfig("http://localhost:" + observabilityPort, "");
      return;
    }
  }

  /**
   * Returns two distinct free ports (for the API and observability listeners). Both sockets are
   * held open at once so the OS cannot return the same port twice, which a pair of sequential
   * {@code ServerSocket(0)} calls can, since each closes before the next opens.
   */
  private static int[] findTwoAvailablePorts() throws IOException {
    try (ServerSocket first = new ServerSocket(0);
        ServerSocket second = new ServerSocket(0)) {
      return new int[] {first.getLocalPort(), second.getLocalPort()};
    }
  }

  @AfterEach
  public void tearDown() {
    // The server closes here; its database is dropped afterwards (see TempDatabase).
    if (unityCatalogServer != null) {
      // close() rather than stop() so a server that built its own SessionFactory releases it;
      // this harness injects one, so the server leaves it open.
      unityCatalogServer.close();
      // Null out so tearDown is idempotent if a subclass @AfterEach also invokes it.
      unityCatalogServer = null;
    }
  }

  /**
   * Makes {@code operation}, a create or a rename to a name, lose a race to a unique name. Both
   * pass the name check; just before the first insert or update of an {@code entity} row that
   * {@code operation} writes, {@code competitor} commits the same name in a session of its own. The
   * operation then loses to the unique key, and must fail as {@code code}, as a client error, and
   * not as a failed commit.
   */
  protected void assertLosesNameRace(
      Class<?> entity, Consumer<Session> competitor, Callable<?> operation, ErrorCode code) {
    if (raceListener == null) {
      raceListener = new NameRaceListener(testDatabase.sessionFactory());
      EventListenerRegistry registry =
          testDatabase
              .sessionFactory()
              .unwrap(SessionFactoryImplementor.class)
              .getServiceRegistry()
              .requireService(EventListenerRegistry.class);
      registry.appendListeners(EventType.PRE_INSERT, raceListener);
      registry.appendListeners(EventType.PRE_UPDATE, raceListener);
    }
    raceListener.arm(entity, competitor);
    TestUtils.assertApiException(operation::call, code, "already exists");
    assertThat(raceListener.armed()).as("the competing write ran").isFalse();
  }

  private NameRaceListener raceListener;

  /** Runs a competing write just before the armed entity's next insert or update. */
  private static final class NameRaceListener
      implements PreInsertEventListener, PreUpdateEventListener {
    private final SessionFactory sessionFactory;
    private Class<?> entity;
    private Consumer<Session> competitor;

    NameRaceListener(SessionFactory sessionFactory) {
      this.sessionFactory = sessionFactory;
    }

    synchronized void arm(Class<?> entity, Consumer<Session> competitor) {
      this.entity = entity;
      this.competitor = competitor;
    }

    synchronized boolean armed() {
      return competitor != null;
    }

    @Override
    public boolean onPreInsert(PreInsertEvent event) {
      compete(event.getEntity());
      return false;
    }

    @Override
    public boolean onPreUpdate(PreUpdateEvent event) {
      compete(event.getEntity());
      return false;
    }

    private void compete(Object written) {
      Consumer<Session> toRun;
      synchronized (this) {
        if (competitor == null || !entity.isInstance(written)) {
          return;
        }
        toRun = competitor;
        competitor = null;
      }
      try (Session other = sessionFactory.openSession()) {
        Transaction transaction = other.beginTransaction();
        toRun.accept(other);
        transaction.commit();
      }
    }
  }

  /** Points a staging row at a schema that does not exist, so it outlives its schema's delete. */
  protected void orphanStagingTable(String stagingTableId) {
    TransactionManager.executeWithTransaction(
        hibernateConfigurator.getSessionFactory(),
        session -> {
          TestDatabase.setColumn(
              session,
              StagingTableDAO.class,
              UUID.fromString(stagingTableId),
              "schemaId",
              UUID.randomUUID());
          return null;
        },
        "Failed to orphan staging table",
        /* readOnly= */ false);
  }

  /** Races {@code operation} against an uncommitted write; see {@link TestDatabase}. */
  protected <T> T runBlockedByHeldWrite(Consumer<Session> heldWrite, Callable<T> operation)
      throws Exception {
    return testDatabase.runBlockedByHeldWrite(heldWrite, operation);
  }

  /** As above, running {@code beforeRelease} once the operation waits and before the release. */
  protected <T> T runBlockedByHeldWrite(
      Consumer<Session> heldWrite, Runnable beforeRelease, Callable<T> operation) throws Exception {
    return testDatabase.runBlockedByHeldWrite(heldWrite, beforeRelease, operation);
  }
}
