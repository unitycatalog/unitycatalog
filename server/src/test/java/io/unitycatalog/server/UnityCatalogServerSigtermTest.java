package io.unitycatalog.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * SIGTERM must let an in-flight request finish, database access and logging included, before the
 * process exits. The server runs in a child JVM because only a real JVM exit runs the shutdown
 * hooks: the server's own, and those of libraries such as H2, which run at the same time. The child
 * turns Log4j's own hook off, as {@code bin/start-uc-server} does.
 */
@DisabledOnOs(OS.WINDOWS)
class UnityCatalogServerSigtermTest {

  private static final Logger LOGGER = LoggerFactory.getLogger(UnityCatalogServerSigtermTest.class);
  private static final String SHIPPED_DATABASE_FILE = "./etc/db/h2db";
  private static final String PORT_LINE = "port=";
  private static final String VENDOR_ENTERED_LINE = "vendor entered";
  private static final String READY_LINE = "server ready";
  private static final String DRAIN_LOG_MARKER =
      "credential vendor finished query during SIGTERM drain";
  private static final String STOPPED_LOG_LINE = "Unity Catalog server stopped.";

  /** Unique marker that {@link Child#drain} adds so {@link Child#awaitLine} fails on EOF. */
  private static final String EOF = new String();

  private static final int MAX_START_ATTEMPTS = 5;

  /** 128 + 15, the exit code of a JVM that SIGTERM ended. */
  private static final int SIGTERM_EXIT_CODE = 143;

  @TempDir Path tempDir;

  @Test
  void sigtermDrainsAnInFlightRequestThatUsesTheDatabase() throws Exception {
    Path confDir = writeConfiguration();
    try (Child child = startChild(SlowVendorServer.class, confDir.toString())) {
      int port = Integer.parseInt(child.awaitLine(PORT_LINE));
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
      child.awaitLine(VENDOR_ENTERED_LINE);

      child.sendSigterm();

      assertThat(response)
          .as("the request in flight at SIGTERM; child output: %s", child.output)
          .succeedsWithin(30, TimeUnit.SECONDS)
          .extracting(AggregatedHttpResponse::status)
          .isEqualTo(HttpStatus.OK);
      child.assertExitsFromSigterm();

      // The log rolls hourly: an hour turning between the lines moves the first to a .log.gz, so
      // read the rolled files too. The child has exited, so Log4j has finished compressing them.
      String log = TestUtils.readRollingLog(logDir(), "server");
      int drained = log.indexOf(DRAIN_LOG_MARKER);
      assertThat(drained).as("drain marker; server log: %s", log).isNotNegative();
      assertThat(log.indexOf(STOPPED_LOG_LINE, drained))
          .as("stopped after the drain; server log: %s", log)
          .isPositive();
    }
  }

  /** Covers that main() registers the shutdown hook, which the other test does itself. */
  @Test
  void sigtermStopsServerStartedByMain() throws Exception {
    writeConfiguration();
    for (int attempt = 1; attempt <= MAX_START_ATTEMPTS; attempt++) {
      // A start that fails to bind its port logs the stop line too, and a roll may have moved
      // it into a .log.gz.
      deleteServerLogs();
      int port = findAvailablePort();
      try (Child child = startChild(MainServer.class, "-p", String.valueOf(port))) {
        if (child.awaitLineOrEof(READY_LINE).isEmpty()) {
          child.outputReader.join(5000);
          assertThat(child.output)
              .as("the child exited before serving")
              .anyMatch(line -> line.contains(ServerPortBindException.class.getName()));
          continue;
        }

        child.sendSigterm();

        child.assertExitsFromSigterm();
        assertThat(TestUtils.readRollingLog(logDir(), "server")).contains(STOPPED_LOG_LINE);
        return;
      }
    }
    fail("No port could be bound in %d attempts", MAX_START_ATTEMPTS);
  }

  /** Writes {@code text} as the gzip file {@code name} in {@code tempDir}. */
  private void writeGzip(String name, String text) throws IOException {
    try (var out = new GZIPOutputStream(Files.newOutputStream(tempDir.resolve(name)))) {
      out.write(text.getBytes(StandardCharsets.UTF_8));
    }
  }

  @Test
  void readRollingLogReadsRolledFilesOldestFirstThenTheCurrentFile() throws Exception {
    writeGzip("server-2027-01-01-00-2.log.gz", "b\n");
    writeGzip("server-2027-01-01-00-1.log.gz", "a\n");
    Files.writeString(tempDir.resolve("server.log"), "c\n");

    assertThat(TestUtils.readRollingLog(tempDir, "server")).isEqualTo("a\nb\nc\n");
  }

  @Test
  void readRollingLogOrdersIndexesNumerically() throws Exception {
    writeGzip("server-2027-01-01-00-10.log.gz", "j\n");
    writeGzip("server-2027-01-01-00-2.log.gz", "b\n");

    assertThat(TestUtils.readRollingLog(tempDir, "server")).isEqualTo("b\nj\n");
  }

  @Test
  void readRollingLogOrdersByPeriodBeforeIndex() throws Exception {
    writeGzip("server-2027-01-01-01-1.log.gz", "y\n");
    writeGzip("server-2027-01-01-00-10.log.gz", "x\n");

    assertThat(TestUtils.readRollingLog(tempDir, "server")).isEqualTo("x\ny\n");
  }

  @Test
  void readRollingLogIgnoresOtherLogs() throws Exception {
    Files.writeString(tempDir.resolve("server.log"), "c\n");
    Files.writeString(tempDir.resolve("audit.log"), "q\n");
    writeGzip("audit-2027-01-01-00-1.log.gz", "r\n");

    assertThat(TestUtils.readRollingLog(tempDir, "server")).isEqualTo("c\n");
  }

  @Test
  void readRollingLogIgnoresAnUncompressedRolledFile() throws Exception {
    Files.writeString(tempDir.resolve("server.log"), "c\n");
    Files.writeString(tempDir.resolve("server-2027-01-01-00-1.log"), "u\n");

    assertThat(TestUtils.readRollingLog(tempDir, "server")).isEqualTo("c\n");
  }

  @Test
  void readRollingLogReadsTheCurrentFileAlone() throws Exception {
    Files.writeString(tempDir.resolve("server.log"), "c\n");

    assertThat(TestUtils.readRollingLog(tempDir, "server")).isEqualTo("c\n");
  }

  @Test
  void readRollingLogReadsRolledFilesAlone() throws Exception {
    writeGzip("server-2027-01-01-00-1.log.gz", "a\n");

    assertThat(TestUtils.readRollingLog(tempDir, "server")).isEqualTo("a\n");
  }

  @Test
  void readRollingLogFailsWhenTheLogHasNoFile() {
    assertThatThrownBy(() -> TestUtils.readRollingLog(tempDir, "server"))
        .isInstanceOf(NoSuchFileException.class);
  }

  private Path logDir() {
    return tempDir.resolve("etc/logs");
  }

  /** Removes {@code server.log} and every rolled {@code server-*.log.gz} of the child's logs. */
  private void deleteServerLogs() throws IOException {
    Files.deleteIfExists(logDir().resolve("server.log"));
    if (Files.isDirectory(logDir())) {
      try (DirectoryStream<Path> rolled = Files.newDirectoryStream(logDir(), "server-*.log.gz")) {
        for (Path file : rolled) {
          Files.delete(file);
        }
      }
    }
  }

  private static int findAvailablePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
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

  /** Runs {@code mainClass} in a child JVM, in {@code tempDir}. */
  private Child startChild(Class<?> mainClass, String... args) throws IOException {
    List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    // A coverage run tells this JVM where to write its coverage data; the child gets the same file.
    String coverageFile = System.getProperty("jacoco-agent.destfile");
    if (coverageFile != null) {
      command.add("-Djacoco-agent.destfile=" + Path.of(coverageFile).toAbsolutePath());
    }
    // As bin/start-uc-server runs the server; configure Log4j before SchemaMigrator initializes it.
    command.add("-Dlog4j2.shutdownHookEnabled=false");
    command.add(
        "-Dlog4j2.configurationFile=" + tempDir.resolve("etc/conf/server.log4j2.properties"));
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(mainClass.getName());
    command.addAll(List.of(args));
    // Relative paths, such as the server log's, stay out of the checkout; isolate from UC_* env.
    ProcessBuilder pb =
        new ProcessBuilder(command).directory(tempDir.toFile()).redirectErrorStream(true);
    pb.environment().keySet().removeIf(key -> key.startsWith("UC_"));
    return new Child(pb.start());
  }

  /** A child JVM and its output. Closing it kills the JVM if it still runs. */
  private static final class Child implements AutoCloseable {

    private final Process process;
    private final BlockingQueue<String> lines = new LinkedBlockingQueue<>();
    private final List<String> output = new CopyOnWriteArrayList<>();
    private final Thread outputReader = new Thread(this::drain, "child-output-reader");

    private Child(Process process) {
      this.process = process;
      outputReader.setDaemon(true);
      outputReader.start();
    }

    /** Reads the output to its end, so that a full pipe never blocks the child. */
    private void drain() {
      try {
        process
            .inputReader()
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
    private String awaitLine(String prefix) throws InterruptedException {
      Optional<String> match = awaitLineOrEof(prefix);
      if (match.isEmpty()) {
        fail("Child exited before printing '%s'; child output: %s", prefix, output);
      }
      return match.get();
    }

    /** Waits for a line starting with {@code prefix}, returning empty if the child exits first. */
    private Optional<String> awaitLineOrEof(String prefix) throws InterruptedException {
      while (true) {
        String line = lines.poll(1, TimeUnit.MINUTES);
        assertThat(line).as("a '%s' line; child output: %s", prefix, output).isNotNull();
        if (line == EOF) {
          return Optional.empty();
        }
        if (line.startsWith(prefix)) {
          return Optional.of(line.substring(prefix.length()));
        }
      }
    }

    /**
     * Only signals: {@link Process#destroy} also closes the child's stdin, and the parent watchdog
     * would then race SIGTERM for the exit code.
     */
    private void sendSigterm() {
      assertThat(process.toHandle().destroy()).as("SIGTERM sent").isTrue();
    }

    private void assertExitsFromSigterm() throws InterruptedException {
      assertThat(process.waitFor(30, TimeUnit.SECONDS))
          .as("the child exits after SIGTERM; child output: %s", output)
          .isTrue();
      assertThat(process.exitValue())
          .as("exit code; child output: %s", output)
          .isEqualTo(SIGTERM_EXIT_CODE);
    }

    @Override
    public void close() throws InterruptedException {
      if (process.isAlive()) {
        process.destroyForcibly().waitFor();
      }
      outputReader.join(5000);
    }
  }

  /** The test JVM holds the other end of stdin, so EOF means it is gone. */
  private static void exitWhenParentDies() {
    Thread watchdog =
        new Thread(
            () -> {
              try {
                while (System.in.read() != -1) {
                  // The test sends no input.
                }
              } catch (IOException e) {
                // The same as EOF.
              }
              System.exit(1);
            },
            "parent-watchdog");
    watchdog.setDaemon(true);
    watchdog.start();
  }

  /** The child JVM for {@link #sigtermStopsServerStartedByMain}: the real main(), then a line. */
  static final class MainServer {

    public static void main(String[] args) {
      exitWhenParentDies();
      int migrationExit =
          SchemaMigrator.runCommand(
              SchemaMigrator.Command.UPGRADE, Path.of("etc", "conf"), System.in, System.out);
      if (migrationExit != 0) {
        throw new IllegalStateException("Schema migration failed with exit code " + migrationExit);
      }
      UnityCatalogServer.main(args);
      System.out.println(READY_LINE);
    }
  }

  /** The child JVM: a server on the configuration folder in {@code args[0]}. */
  static final class SlowVendorServer {

    public static void main(String[] args) throws Exception {
      exitWhenParentDies();
      Path configurationFolder = Path.of(args[0]);
      int migrationExit =
          SchemaMigrator.runCommand(
              SchemaMigrator.Command.UPGRADE, configurationFolder, System.in, System.out);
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
  }

  /**
   * Waits for SIGTERM and gives a concurrent shutdown hook, such as H2's, time to run before it
   * queries the database and logs. It holds one connection throughout, as a transaction does: the
   * pool would replace a closed connection, and H2 would reopen the file for it, which hides that
   * the database closed during the drain.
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
        // The latch only shows that JVM shutdown has started, so this is a best guess at the time
        // H2's DatabaseCloser needs: on a slow host a DB_CLOSE_ON_EXIT=TRUE regression could pass,
        // but a correct server never fails. Keep server.shutdown-timeout (10s) above this wait.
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
