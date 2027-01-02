package io.unitycatalog.server.migrate;

import static io.unitycatalog.server.security.SecurityContext.Issuers.INTERNAL;
import static io.unitycatalog.server.utils.TestUtils.createApiClient;

import com.linecorp.armeria.server.ServerPortBindException;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.security.SecurityConfiguration;
import io.unitycatalog.server.security.SecurityContext;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.VersionUtils;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.net.BindException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs a server built from a git ref (a release tag, or this commit) on a {@link TestDatabase} the
 * way an operator runs it: its shaded jar as a child process with its own {@code etc/conf} pointed
 * at the database, the hibernate.properties that every published release shipped (this build
 * ignores its {@code hbm2ddl.auto=update}), and authorization on.
 */
final class OldServer {

  private static final Logger LOGGER = LoggerFactory.getLogger(OldServer.class);

  private static final Path JAR_CACHE =
      Path.of(System.getProperty("user.home"), ".cache", "uc-upgrade-jars");

  /** The first release whose server has {@code --upgrade-schema} and serves only after it. */
  private static final String FIRST_UPGRADE_COMMAND_RELEASE = "0.8.0";

  /**
   * How many times a serving start is tried when the old server cannot bind its picked port: the
   * port is free when picked, and only then released for the child to bind.
   */
  private static final int MAX_START_ATTEMPTS = 3;

  /**
   * The longest one readiness probe waits for an answer, so that a listener that accepts the
   * connection and never answers cannot stop {@link #awaitServing} from seeing the child exit.
   */
  private static final Duration PROBE_TIMEOUT = Duration.ofSeconds(10);

  /**
   * What a child that cannot bind its port prints: the JDK's exception, which a release and this
   * build's NIO transport report, and Armeria's, which this build also reports over Netty's native
   * transport, where the cause is not a JDK exception.
   */
  private static final List<String> BIND_FAILURES =
      List.of("java.net.BindException", ServerPortBindException.class.getName());

  private OldServer() {}

  // The releases to run.

  /**
   * The releases a database passes through before this build, oldest first: every {@code vX.Y.Z}
   * tag from {@link SchemaMigrator#ADOPTED_RELEASE} up to, not including, this build's version.
   * Each one writes its own copy of the data, since an upgrade can break on rows only one release
   * wrote.
   */
  static List<String> releaseChain() {
    return git("tag", "--list")
        .lines()
        .filter(tag -> tag.matches("v\\d+\\.\\d+\\.\\d+"))
        .filter(
            tag ->
                number(tag) >= number(SchemaMigrator.ADOPTED_RELEASE)
                    && number(tag) < number(VersionUtils.VERSION))
        .sorted(Comparator.comparingLong(OldServer::number))
        .toList();
  }

  /** {@code v1.2.3} or {@code 1.2.3-SNAPSHOT} as a number that sorts like the version. */
  private static long number(String version) {
    String[] parts = version.replaceFirst("^v", "").replaceFirst("-.*", "").split("\\.");
    return (Long.parseLong(parts[0]) * 1_000_000 + Long.parseLong(parts[1])) * 1_000_000
        + Long.parseLong(parts[2]);
  }

  // Their server jars.

  /** The shaded server jar of {@code ref}'s commit, built once into {@link #JAR_CACHE}. */
  private static String jar(String ref, Path workDir) throws IOException {
    Path repo = Path.of(git("rev-parse", "--show-toplevel"));
    String sha = git("-C", repo.toString(), "rev-parse", ref + "^{commit}");
    Path cached = JAR_CACHE.resolve(sha + ".jar");
    if (!Files.exists(cached)) {
      build(repo, sha, cached, Files.createDirectories(workDir.resolve("source-" + sha)));
    }
    return cached.toString();
  }

  /**
   * Exports {@code sha}'s tree with {@code git archive} (nothing untracked) into {@code source},
   * builds its shaded server jar there and copies it to {@code target}.
   */
  private static void build(Path repo, String sha, Path target, Path source) throws IOException {
    Path archive = source.resolve("source.tar");
    git("-C", repo.toString(), "archive", "-o", archive.toString(), sha);
    run(new ProcessBuilder("tar", "-xf", archive.toString(), "-C", source.toString()));
    System.err.println("Building the server jar of " + sha + " in " + source);
    ProcessBuilder sbt =
        new ProcessBuilder("build/sbt", "-J-Xmx2G", "serverShaded/assembly")
            .directory(source.toFile())
            .redirectOutput(ProcessBuilder.Redirect.INHERIT);
    String launcherRepository = oldLauncherRepository(source);
    if (launcherRepository != null) {
      sbt.environment().put("DEFAULT_ARTIFACT_REPOSITORY", launcherRepository);
    }
    run(sbt);
    try (DirectoryStream<Path> jars =
        Files.newDirectoryStream(
            source.resolve("server-shaded/target"), "unitycatalog-server-shaded-assembly-*.jar")) {
      Path built = jars.iterator().next();
      Files.createDirectories(target.getParent());
      Path partial = Files.createTempFile(target.getParent(), sha, ".partial");
      Files.copy(built, partial, StandardCopyOption.REPLACE_EXISTING);
      Files.move(partial, target, StandardCopyOption.ATOMIC_MOVE);
    }
  }

  /** Writes the sample H2 database that release {@code tag} shipped to the file {@code target}. */
  static void exportSampleDatabase(String tag, Path target) {
    run(
        new ProcessBuilder("git", "show", tag + ":etc/db/h2db.mv.db")
            .redirectOutput(target.toFile()));
  }

  /**
   * The repository an older release's {@code build/sbt} should fetch its sbt launcher from, or
   * {@code null} to leave it alone. Releases from before the launcher moved to the Maven Central
   * mirror on GCS fetch it from repo1.maven.org, which rate-limits CI runners (HTTP 429), so they
   * get the repository today's {@code build/sbt} uses: a non-empty {@code
   * DEFAULT_ARTIFACT_REPOSITORY} (their script treats an empty one as unset), else {@code
   * MAVEN_PROXY_URL} when set, else the GCS mirror. Their script appends the path directly, so the
   * URL ends with a slash. A release without {@code build/sbt-launch-lib.bash} is left alone.
   */
  private static String oldLauncherRepository(Path source) throws IOException {
    Path launcher = source.resolve("build/sbt-launch-lib.bash");
    if (!Files.exists(launcher)
        || Files.readString(launcher).contains("storage-download.googleapis.com")) {
      return null;
    }
    String explicit = System.getenv("DEFAULT_ARTIFACT_REPOSITORY");
    String proxy = System.getenv("MAVEN_PROXY_URL");
    String repository =
        explicit != null && !explicit.isEmpty()
            ? explicit
            : proxy != null && !proxy.isBlank()
                ? proxy
                : "https://maven-central.storage-download.googleapis.com/maven2";
    return repository.endsWith("/") ? repository : repository + "/";
  }

  // Running one.

  /**
   * Starts release {@code tag} on {@code db} in a directory under {@code workDir}, waits until it
   * serves requests, passes {@code callback} a client authenticated as the server's admin, then
   * stops the server. A server from {@link #FIRST_UPGRADE_COMMAND_RELEASE} on serves only a
   * database at its schema, so its {@code --upgrade-schema} runs first, as an operator runs it.
   *
   * <p>The release's jar is resolved, and built on a cache miss, before any port is picked, so no
   * build sits between picking a port and the server binding it. The ports are only free when
   * picked, so a server that fails to bind them is started again on fresh ones, up to {@link
   * #MAX_START_ATTEMPTS} times; any other exit fails at once.
   */
  static void run(
      String tag, TestDatabase db, Path workDir, Path storageRoot, Consumer<ApiClient> callback) {
    run(tag, db, workDir, storageRoot, OldServer::freePortPair, callback);
  }

  /**
   * As {@link #run(String, TestDatabase, Path, Path, Consumer)}, with {@code ports} picking pairs.
   */
  static void run(
      String tag,
      TestDatabase db,
      Path workDir,
      Path storageRoot,
      PortPairs ports,
      Consumer<ApiClient> callback) {
    try {
      Path home = Files.createDirectories(workDir.resolve(tag));
      Path conf = Files.createDirectories(home.resolve("etc/conf"));
      Files.writeString(conf.resolve("server.properties"), serverProperties(storageRoot));
      Files.writeString(conf.resolve("hibernate.properties"), hibernateProperties(db));
      String classpath = classpath(tag, db, workDir);
      if (tag.equals("HEAD") || number(tag) >= number(FIRST_UPGRADE_COMMAND_RELEASE)) {
        Child upgrade = start(classpath, home, "--upgrade-schema");
        if (upgrade.process.waitFor() != 0) {
          throw new IllegalStateException(
              tag + " --upgrade-schema exited with code " + upgrade.process.exitValue());
        }
      }
      for (int attempt = 1; ; attempt++) {
        int port = ports.next();
        System.err.println(
            "Starting "
                + tag
                + " on port "
                + port
                + ", attempt "
                + attempt
                + " of "
                + MAX_START_ATTEMPTS);
        Child child = start(classpath, home, "-p", String.valueOf(port));
        try {
          URI uri = URI.create("http://localhost:" + port);
          try {
            awaitServing(child.process, uri);
          } catch (ServerExitedException e) {
            child.reader.join();
            if (attempt < MAX_START_ATTEMPTS && child.printedBindFailure()) {
              LOGGER.warn("{} could not bind port {} or the next; trying another pair", tag, port);
              continue;
            }
            throw e;
          }
          // Earlier releases write an admin token, which carries the key ID they check; a release
          // that does not write one gets a token signed with its key.
          Path tokenFile = conf.resolve("token.txt");
          String token =
              Files.exists(tokenFile)
                  ? Files.readString(tokenFile).trim()
                  : new SecurityContext(conf, new SecurityConfiguration(conf), "server", INTERNAL)
                      .createServiceToken();
          callback.accept(createApiClient(new ServerConfig(uri.toString(), token)));
          return;
        } finally {
          stop(tag, child.process);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /**
   * The classpath of {@code tag}'s server: its shaded jar, then the test's own Vert.x jar (the
   * shaded jar leaves out Vert.x's version file) and, for MySQL, the driver.
   */
  private static String classpath(String tag, TestDatabase db, Path workDir) throws IOException {
    return jar(tag, workDir)
        + File.pathSeparator
        + jarOf(io.vertx.core.Vertx.class)
        + (db.jdbcUrl().startsWith("jdbc:mysql:")
            ? File.pathSeparator + jarOf(com.mysql.cj.jdbc.Driver.class)
            : "");
  }

  /** A child server process, and what it has printed so far. */
  private static final class Child {
    private final Process process;
    private final Thread reader;
    private final List<String> output = Collections.synchronizedList(new ArrayList<>());

    private Child(Process process) {
      this.process = process;
      // Standard output and error are merged, and each line goes to this process's standard error
      // as it arrives, so CI shows it live while the lines stay here for the bind check.
      this.reader =
          new Thread(
              () -> {
                try (BufferedReader lines =
                    new BufferedReader(
                        new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                  String line;
                  while ((line = lines.readLine()) != null) {
                    System.err.println(line);
                    output.add(line);
                  }
                } catch (IOException e) {
                  LOGGER.warn("Reading the old server's output failed", e);
                }
              },
              "old-server-output");
      reader.setDaemon(true);
      reader.start();
    }

    /** Whether the child has printed that it could not bind a port. */
    private boolean printedBindFailure() {
      synchronized (output) {
        return output.stream().anyMatch(OldServer::isBindFailure);
      }
    }
  }

  /** Whether {@code line}, printed by a child, says that it could not bind a port. */
  static boolean isBindFailure(String line) {
    return BIND_FAILURES.stream().anyMatch(line::contains);
  }

  /** The child exited before it served. */
  private static final class ServerExitedException extends IllegalStateException {
    private ServerExitedException(int exitCode) {
      super("The old server exited with code " + exitCode);
    }
  }

  /** Picks the pair of ports an old server is started on: the port it is given, and the next. */
  @FunctionalInterface
  interface PortPairs {
    int next() throws IOException;
  }

  /** Starts a server of {@code classpath} with {@code args} in {@code home}, as a child process. */
  private static Child start(String classpath, Path home, String... args) throws IOException {
    List<String> command =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                classpath,
                "io.unitycatalog.server.UnityCatalogServer"));
    command.addAll(List.of(args));
    return new Child(
        new ProcessBuilder(command).directory(home.toFile()).redirectErrorStream(true).start());
  }

  /** SIGTERM, so the server closes the database cleanly; SIGKILL after two minutes. */
  private static void stop(String tag, Process process) throws InterruptedException {
    process.destroy();
    if (!process.waitFor(2, TimeUnit.MINUTES)) {
      process.destroyForcibly().waitFor();
    }
    LOGGER.info("{} stopped with exit code {}", tag, process.exitValue());
  }

  /** Waits until the server answers below 500. */
  private static void awaitServing(Process process, URI uri) throws InterruptedException {
    HttpClient client = HttpClient.newHttpClient();
    HttpRequest request =
        HttpRequest.newBuilder(uri.resolve("/api/2.1/unity-catalog/catalogs"))
            .timeout(PROBE_TIMEOUT)
            .build();
    long deadline = System.nanoTime() + Duration.ofMinutes(3).toNanos();
    while (System.nanoTime() < deadline) {
      if (!process.isAlive()) {
        throw new ServerExitedException(process.exitValue());
      }
      try {
        if (client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() < 500) {
          return;
        }
      } catch (IOException e) {
        // Not listening yet.
      }
      Thread.sleep(500);
    }
    throw new IllegalStateException("The old server did not start within 3 minutes");
  }

  /** A port whose next port is free too: the server listens on both. */
  static int freePortPair() throws IOException {
    while (true) {
      try (ServerSocket first = new ServerSocket(0);
          ServerSocket second = new ServerSocket(first.getLocalPort() + 1)) {
        return first.getLocalPort();
      } catch (BindException | IllegalArgumentException e) {
        // The next port is taken; try another pair.
      }
    }
  }

  /** The table storage root, and the external local root that holds the external tables. */
  private static String serverProperties(Path storageRoot) {
    return String.join(
        "\n",
        "server.authorization=enable",
        "storage-root.tables=" + storageRoot.toUri(),
        "server.external-local-roots=" + storageRoot,
        "");
  }

  /** The connection settings of {@code db}. */
  private static String hibernateProperties(TestDatabase db) {
    Properties test = db.hibernateProperties();
    return String.join(
        "\n",
        "hibernate.connection.driver_class="
            + test.getProperty("hibernate.connection.driver_class"),
        "hibernate.connection.url=" + db.jdbcUrl(),
        "hibernate.connection.username=" + test.getProperty("hibernate.connection.username"),
        // Releases before 0.7.0 give the authorizer's own connection the user under this key.
        "hibernate.connection.user=" + test.getProperty("hibernate.connection.username"),
        "hibernate.connection.password=" + test.getProperty("hibernate.connection.password"),
        // What every published release shipped in etc/conf/hibernate.properties.
        "hibernate.hbm2ddl.auto=update",
        "hibernate.archive.autodetection=class",
        "");
  }

  /** The jar on this test's classpath that holds {@code type}. */
  private static Path jarOf(Class<?> type) {
    try {
      return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
    } catch (URISyntaxException e) {
      throw new IllegalStateException(e);
    }
  }

  // Processes.

  private static String git(String... args) {
    List<String> command = new ArrayList<>(List.of("git"));
    command.addAll(List.of(args));
    return run(new ProcessBuilder(command)).trim();
  }

  /** Runs {@code builder}, returning its standard output; its errors go to this process's. */
  private static String run(ProcessBuilder builder) {
    try {
      Process process = builder.redirectError(ProcessBuilder.Redirect.INHERIT).start();
      String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      int exit = process.waitFor();
      if (exit != 0) {
        throw new IllegalStateException(
            String.join(" ", builder.command()) + " exited with " + exit);
      }
      return output;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
