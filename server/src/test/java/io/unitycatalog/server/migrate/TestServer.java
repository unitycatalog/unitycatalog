package io.unitycatalog.server.migrate;

import static io.unitycatalog.server.security.SecurityContext.Issuers.INTERNAL;
import static io.unitycatalog.server.utils.TestUtils.createApiClient;

import com.linecorp.armeria.server.ServerPortBindException;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.server.UnityCatalogServer;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.security.SecurityConfiguration;
import io.unitycatalog.server.security.SecurityContext;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.CompletionException;

/**
 * The current server, in this process, on a {@link TestDatabase}: built like {@code
 * BaseServerTest.setUp()} (the database's own configurator, authorization on). {@link #start}
 * throws what the server throws when it refuses the database's schema.
 */
final class TestServer implements AutoCloseable {

  private static final int MAX_START_ATTEMPTS = 3;

  private final UnityCatalogServer server;
  private final int port;
  private final Path configurationFolder;

  private TestServer(UnityCatalogServer server, int port, Path configurationFolder) {
    this.server = server;
    this.port = port;
    this.configurationFolder = configurationFolder;
  }

  /**
   * Starts the server on {@code db}, with its table storage under {@code storageRoot}.
   *
   * @param db the database to run on
   * @param storageRoot the root of the server's table storage
   * @param configurationFolder the folder for the server's signing keys and {@code token.txt},
   *     instead of the shared {@code etc/conf}
   * @return the started server
   */
  static TestServer start(TestDatabase db, Path storageRoot, Path configurationFolder) {
    return start(db, db.hibernateProperties(), storageRoot, configurationFolder);
  }

  /** The same, with the given Hibernate properties for {@code db}. */
  static TestServer start(
      TestDatabase db, Properties hibernateProperties, Path storageRoot, Path configurationFolder) {
    return start(db, hibernateProperties, false, storageRoot, configurationFolder);
  }

  /** The same, with server.opensharing.enabled set to {@code openSharingEnabled}. */
  static TestServer start(
      TestDatabase db,
      Properties hibernateProperties,
      boolean openSharingEnabled,
      Path storageRoot,
      Path configurationFolder) {
    return start(
        db.openHibernateConfigurator(hibernateProperties, openSharingEnabled),
        openSharingEnabled,
        storageRoot,
        configurationFolder);
  }

  /**
   * Starts a server on {@code configurator}, with server.opensharing.enabled as given. The port is
   * only free when picked, so a start that fails to bind it is retried on a fresh port, up to
   * {@link #MAX_START_ATTEMPTS} times; any other failure is thrown at once. {@code configurator} is
   * reused across attempts, since closing a server leaves an injected one open.
   */
  static TestServer start(
      HibernateConfigurator configurator,
      boolean openSharingEnabled,
      Path storageRoot,
      Path configurationFolder) {
    try {
      for (int attempt = 1; ; attempt++) {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
          port = socket.getLocalPort();
        }
        Properties properties = new Properties();
        properties.setProperty(Property.SERVER_ENV.getKey(), "test");
        properties.setProperty(Property.AUTHORIZATION_ENABLED.getKey(), "enable");
        properties.setProperty(
            Property.TABLE_STORAGE_ROOT.getKey(), storageRoot.toUri().toString());
        properties.setProperty(Property.EXTERNAL_LOCAL_ROOTS.getKey(), storageRoot.toString());
        properties.setProperty(
            Property.OPENSHARING_ENABLED.getKey(), String.valueOf(openSharingEnabled));
        if (openSharingEnabled) {
          properties.setProperty(
              Property.OPENSHARING_PUBLIC_URL.getKey(), "http://localhost:" + port);
        }
        UnityCatalogServer server =
            UnityCatalogServer.builder()
                .port(port)
                .serverProperties(new ServerProperties(properties))
                .hibernateConfigurator(configurator)
                .configurationFolder(configurationFolder)
                .build();
        try {
          server.start();
        } catch (Throwable t) {
          server.close();
          if (t instanceof CompletionException
              && t.getCause() instanceof ServerPortBindException
              && attempt < MAX_START_ATTEMPTS) {
            continue;
          }
          throw t;
        }
        return new TestServer(server, port, configurationFolder);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** A client for this server, authenticated with an admin token signed with the server's key. */
  ApiClient apiClient() {
    String token =
        new SecurityContext(
                configurationFolder,
                new SecurityConfiguration(configurationFolder),
                "server",
                INTERNAL)
            .createServiceToken();
    return createApiClient(new ServerConfig("http://localhost:" + port, token));
  }

  @Override
  public void close() {
    server.close();
  }
}
