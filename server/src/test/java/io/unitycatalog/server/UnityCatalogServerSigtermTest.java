package io.unitycatalog.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.server.ServerPortBindException;
import io.unitycatalog.server.migrate.SchemaMigrator;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.io.BufferedReader;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * SIGTERM must let an in-flight request finish, database access and logging included, before the
 * process exits. The server runs in a child JVM because only a real JVM exit runs the shutdown
 * hooks: the server's own, and those of libraries such as H2 and Log4j, which run at the same time.
 */
@DisabledOnOs(OS.WINDOWS)
class UnityCatalogServerSigtermTest {

  private static final Logger LOGGER = LoggerFactory.getLogger(UnityCatalogServerSigtermTest.class);
  private static final String SHIPPED_DATABASE_FILE = "./etc/db/h2db";
  private static final String PORT_LINE = "port=";
  private static final String VENDOR_ENTERED_LINE = "vendor entered";
  private static final String DRAIN_LOG_MARKER =
      "credential vendor finished query during SIGTERM drain";

  /** Unique marker enqueued by {@link #drain} so {@link #awaitLine} fails immediately on EOF. */
  private static final String EOF = new String();

  private static final int MAX_START_ATTEMPTS = 5;

  /** 128 + 15, the exit code of a JVM that SIGTERM ended. */
  private static final int SIGTERM_EXIT_CODE = 143;

  @TempDir Path tempDir;

  @Test
  void sigtermDrainsAnInFlightRequestThatUsesTheDatabase() throws Exception {
    Path confDir = writeConfiguration();
    Process child = startChild(confDir);
    BlockingQueue<String> lines = new LinkedBlockingQueue<>();
    List<String> output = new CopyOnWriteArrayList<>();
    Thread outputReader = new Thread(() -> drain(child.inputReader(), lines, output));
    outputReader.setDaemon(true);
    outputReader.start();
    try {
      int port = Integer.parseInt(awaitLine(lines, output, PORT_LINE));
      CompletableFuture<AggregatedHttpResponse> response =
          WebClient.builder("http://127.0.0.1:" + port)
              .responseTimeout(Duration.ofSeconds(30))
              .build()
              .execute(
                  HttpRequest.builder()
                      .post("/api/2.1/unity-catalog/temporary-path-credentials")
                      .content(
                          MediaType.JSON,
                          "{\"url\":\"s3://bucket/slow\",\"operation\":\"PATH_READ\"}")
                      .build())
              .aggregate();
      awaitLine(lines, output, VENDOR_ENTERED_LINE);

      child.destroy();

      assertThat(response)
          .as("the request in flight at SIGTERM; child output: %s", output)
          .succeedsWithin(30, TimeUnit.SECONDS)
          .extracting(AggregatedHttpResponse::status)
          .isEqualTo(HttpStatus.OK);
      assertThat(child.waitFor(30, TimeUnit.SECONDS))
          .as("the child exits after the drain; child output: %s", output)
          .isTrue();
      assertThat(child.exitValue()).isEqualTo(SIGTERM_EXIT_CODE);

      Path serverLog = tempDir.resolve("etc/logs/server.log");
      assertThat(serverLog).isRegularFile();
      assertThat(Files.readString(serverLog))
          .contains(DRAIN_LOG_MARKER)
          .contains("Unity Catalog server stopped.");
    } finally {
      if (child.isAlive()) {
        child.destroyForcibly().waitFor();
      }
      outputReader.join(5000);
    }
  }

  private static Path findRepoRoot() {
    Path root = Path.of("").toAbsolutePath();
    while (root != null && !Files.isRegularFile(root.resolve("etc/conf/hibernate.properties"))) {
      root = root.getParent();
    }
    assertThat(root).as("repository root containing etc/conf/hibernate.properties").isNotNull();
    return root;
  }

  /**
   * The shipped Hibernate and Log4j settings, with only the H2 file moved under {@code tempDir}.
   */
  private Path writeConfiguration() throws Exception {
    Path repoRoot = findRepoRoot();
    Path confDir = Files.createDirectories(tempDir.resolve("etc/conf"));
    String shipped = Files.readString(repoRoot.resolve("etc/conf/hibernate.properties"));
    assertThat(shipped).containsOnlyOnce(SHIPPED_DATABASE_FILE);
    Files.writeString(
        confDir.resolve("hibernate.properties"),
        shipped.replace(SHIPPED_DATABASE_FILE, tempDir.resolve("h2db").toString()));
    Files.copy(
        repoRoot.resolve("etc/conf/server.log4j2.properties"),
        confDir.resolve("server.log4j2.properties"));
    Files.writeString(
        confDir.resolve("server.properties"), Property.SHUTDOWN_TIMEOUT.getKey() + "=PT10S\n");
    return confDir;
  }

  private Process startChild(Path confDir) throws Exception {
    List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    // A coverage run tells this JVM where to write its coverage data; the child gets the same file.
    String coverageFile = System.getProperty("jacoco-agent.destfile");
    if (coverageFile != null) {
      command.add("-Djacoco-agent.destfile=" + Path.of(coverageFile).toAbsolutePath());
    }
    // As bin/start-uc-server runs the server; configure Log4j before SchemaMigrator initializes it.
    command.add("-Dlog4j2.shutdownHookEnabled=false");
    command.add("-Dlog4j2.configurationFile=" + confDir.resolve("server.log4j2.properties"));
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(SlowVendorServer.class.getName());
    command.add(confDir.toString());
    // Relative paths, such as the server log's, stay out of the checkout; isolate from UC_* env.
    ProcessBuilder pb =
        new ProcessBuilder(command).directory(tempDir.toFile()).redirectErrorStream(true);
    pb.environment().keySet().removeIf(key -> key.startsWith("UC_"));
    return pb.start();
  }

  /** Reads the child's output to its end, so that a full pipe never blocks the child. */
  private static void drain(
      BufferedReader reader, BlockingQueue<String> lines, List<String> output) {
    try {
      reader
          .lines()
          .forEach(
              line -> {
                output.add(line);
                lines.add(line);
              });
    } finally {
      lines.add(EOF);
    }
  }

  /** Waits for a line that starts with {@code prefix} and returns the rest of it. */
  private static String awaitLine(BlockingQueue<String> lines, List<String> output, String prefix)
      throws InterruptedException {
    while (true) {
      String line = lines.poll(1, TimeUnit.MINUTES);
      assertThat(line).as("a '%s' line; child output: %s", prefix, output).isNotNull();
      if (line == EOF) {
        fail("Child exited before printing '%s'; child output: %s", prefix, output);
      }
      if (line.startsWith(prefix)) {
        return line.substring(prefix.length());
      }
    }
  }

  /** The child JVM: a server on the configuration folder in {@code args[0]}. */
  static final class SlowVendorServer {

    public static void main(String[] args) throws Exception {
      Path configurationFolder = Path.of(args[0]);
      int migrationExit =
          SchemaMigrator.runCommand(/* upgrade= */ true, configurationFolder, System.out);
      if (migrationExit != 0) {
        throw new IllegalStateException("Schema migration failed with exit code " + migrationExit);
      }
      ServerProperties serverProperties =
          new ServerProperties(configurationFolder.resolve("server.properties").toString());
      CountDownLatch sigtermReceived = new CountDownLatch(1);
      Runtime.getRuntime()
          .addShutdownHook(new Thread(sigtermReceived::countDown, "sigterm-test-latch"));
      SlowCredentialVendor vendor = new SlowCredentialVendor(serverProperties, sigtermReceived);

      UnityCatalogServer server = null;
      int port = -1;
      for (int attempt = 1; ; attempt++) {
        port = findAvailablePort();
        server =
            UnityCatalogServer.builder()
                .port(port)
                .serverProperties(serverProperties)
                .hibernatePropertiesFile(configurationFolder.resolve("hibernate.properties"))
                .configurationFolder(configurationFolder)
                .credentialOperations(vendor)
                .build();
        vendor.server = server;
        try {
          server.start();
          break;
        } catch (CompletionException e) {
          server.close();
          if (!(e.getCause() instanceof ServerPortBindException) || attempt == MAX_START_ATTEMPTS) {
            throw e;
          }
        }
      }
      server.closeOnJvmShutdown();
      System.out.println(PORT_LINE + port);
    }

    private static int findAvailablePort() throws Exception {
      try (ServerSocket socket = new ServerSocket(0)) {
        return socket.getLocalPort();
      }
    }
  }

  /**
   * Waits for SIGTERM and lets concurrent shutdown hooks (such as H2 and Log4j) run before querying
   * the database and logging. It holds one connection throughout, as a transaction does: the pool
   * would replace a closed connection, and H2 would reopen the file for it, which hides that the
   * database closed during the drain.
   */
  private static final class SlowCredentialVendor extends CloudCredentialVendor {

    private final CountDownLatch sigtermReceived;
    private volatile UnityCatalogServer server;

    private SlowCredentialVendor(
        ServerProperties serverProperties, CountDownLatch sigtermReceived) {
      super(serverProperties);
      this.sigtermReceived = sigtermReceived;
    }

    @Override
    public TemporaryCredentials vendCredential(CredentialContext context) {
      try (Connection connection = server.hibernateConfigurator().getDataSource().getConnection();
          Statement statement = connection.createStatement()) {
        System.out.println(VENDOR_ENTERED_LINE);
        if (!sigtermReceived.await(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Timed out waiting for SIGTERM");
        }
        Thread.sleep(1000);
        try (ResultSet rs = statement.executeQuery("SELECT id FROM uc_metastore")) {
          if (!rs.next()) {
            throw new IllegalStateException("Expected metastore row");
          }
        }
        LOGGER.info(DRAIN_LOG_MARKER);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      } catch (SQLException e) {
        throw new IllegalStateException(e);
      }
      return new TemporaryCredentials();
    }
  }
}
