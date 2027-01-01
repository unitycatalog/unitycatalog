package io.unitycatalog.server.migrate;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.pool.ProxyConnection;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.utils.ServerProperties;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.CoreErrorCode;
import org.flywaydb.core.api.MigrationInfo;
import org.flywaydb.core.api.MigrationInfoService;
import org.flywaydb.core.api.MigrationVersion;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.flywaydb.core.api.migration.JavaMigration;
import org.flywaydb.core.api.output.MigrateResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Upgrades one {@link SchemaTrack} of the database schema, Unity Catalog's by default, with the
 * track's steps (for Unity Catalog's, {@code db/migration/<database>}): sets up an empty database,
 * adopts a database of the baseline release (recording step 1 without running it) or of a later
 * step (recording the steps up to it without running them) and applies the pending steps, checking
 * the track's tables against the steps' effect files ({@code schema-effects/<database>} for Unity
 * Catalog's) before each step and at the end. Each {@link #upgradeSchema()} holds a {@link RunLock}
 * from classifying the database to the last step: on H2, one that holds within this process.
 *
 * <p>An instance is not thread-safe: use it from one thread. It caches the steps and their effect
 * schemas without synchronization, and the run lock does not cover every method.
 */
public final class SchemaMigrator implements AutoCloseable {

  /** What a database holds, compared with the schema steps of this build. */
  enum SchemaState {
    /** None of the track's tables (for Unity Catalog's, names starting with {@code uc_}). */
    EMPTY,
    /** Every step of this build is applied. */
    CURRENT,
    /** Some steps of this build are not applied yet. */
    PENDING,
    /** A step newer than this build is applied: the database belongs to a newer release. */
    AHEAD,
    /**
     * The track's tables without its schema history, such as a database a server set up when it
     * started.
     */
    UNVERSIONED
  }

  /** The databases Unity Catalog's schema steps exist for; each has its folder of steps. */
  enum DatabaseKind {
    H2,
    POSTGRESQL,
    MYSQL;

    /**
     * The database behind {@code dataSource}, from the name its driver reports. The URL can't tell:
     * a wrapping driver's URL starts with its own prefix ({@code jdbc:aws-wrapper:}, {@code
     * jdbc:p6spy:}), and a pool set up by data source class has none.
     *
     * @throws IllegalArgumentException for any other database
     */
    static DatabaseKind of(DataSource dataSource) {
      try (Connection connection = dataSource.getConnection()) {
        return of(connection);
      } catch (SQLException e) {
        throw new IllegalStateException("Could not connect to the database: " + e.getMessage(), e);
      }
    }

    static DatabaseKind of(Connection connection) throws SQLException {
      String product = connection.getMetaData().getDatabaseProductName();
      return switch (product) {
        case "H2" -> H2;
        case "PostgreSQL" -> POSTGRESQL;
        case "MySQL" -> MYSQL;
        default ->
            throw new IllegalArgumentException(
                "Unsupported database " + product + ": use H2, PostgreSQL or MySQL");
      };
    }

    /** The folder under {@code db/migration} holding this database's steps. */
    String folder() {
      return name().toLowerCase(Locale.ROOT);
    }
  }

  private static final Pattern CREATE_INDEX =
      Pattern.compile(
          "(?i)create\\s+(?:unique\\s+)?index\\s+(?:if\\s+not\\s+exists\\s+)?(\\w+)\\s+on\\s+(\\w+)");

  private static final Logger LOGGER = LoggerFactory.getLogger(SchemaMigrator.class);

  /**
   * The release whose databases are adopted as version 1: one without schema history whose schema
   * is step 1's exactly is recorded at version 1 without running step 1. A database from an earlier
   * release has to be started on a {@value} server once first.
   */
  static final String ADOPTED_RELEASE = "0.7.0";

  /**
   * The baseline Flyway records on a database that holds only other tables (Casbin's, another
   * application's), below step 1 so that step 1 runs; also the version before the first step.
   */
  private static final String EMPTY_BASELINE_VERSION = "0";

  /**
   * The run lock's connection, Flyway's two (PostgreSQL), and one to spare for reading the schema
   * between steps.
   */
  private static final int POOL_SIZE = 4;

  private final DataSource dataSource;
  private final DatabaseKind kind;
  private final SchemaTrack track;
  private final String[] locations;
  private final List<JavaMigration> javaSteps;
  private final HikariDataSource ownedPool; // null: the caller's pool
  // A migrator is used from one thread, so these two are not synchronized. The steps come from the
  // build and a step's script name does not change before the step runs, so they are read once. An
  // upgrade checks the schema against an effect schema before each step: expectedSchemas caches
  // those by version, and each version's first call adds up the effect files up to it (the first
  // calls for versions 1 and 2 both read V1.txt).
  private Map<String, String> stepScriptNames;
  private final Map<String, SchemaSnapshot> expectedSchemas = new HashMap<>();

  /**
   * A migrator with its own small pool on the database of {@code hibernateProperties}, which {@link
   * #close()} closes. The server's pool can then be any size.
   */
  public static SchemaMigrator fromHibernateProperties(Properties hibernateProperties) {
    return fromHibernateProperties(hibernateProperties, SchemaTrack.UNITY_CATALOG);
  }

  /** {@link #fromHibernateProperties(Properties)} for {@code track}'s steps. */
  public static SchemaMigrator fromHibernateProperties(
      Properties hibernateProperties, SchemaTrack track) {
    HibernateConfigurator.requireSchemaFromConnection(hibernateProperties);
    HikariConfig config = HibernateConfigurator.hikariConfig(hibernateProperties);
    refuseH2ServerMode(config);
    config.setMaximumPoolSize(POOL_SIZE);
    config.setMinimumIdle(0);
    config.setPoolName("schema-migrator");
    HikariDataSource pool = new HikariDataSource(config);
    try {
      return new SchemaMigrator(pool, DatabaseKind.of(pool), track, List.of(), List.of(), pool);
    } catch (RuntimeException e) {
      pool.close();
      throw e;
    }
  }

  /** A schema command of {@code bin/start-uc-server}. */
  public enum Command {
    CHECK("--check-schema"),
    UPGRADE("--upgrade-schema"),
    FIX_DUPLICATES("--fix-duplicates");

    private final String option;

    Command(String option) {
      this.option = option;
    }
  }

  /**
   * Runs {@code bin/start-uc-server --check-schema}, {@code --upgrade-schema} or {@code
   * --fix-duplicates} (which reads the operator's answers from {@code in}) on the database that the
   * configuration files in {@code configurationFolder} set, printing what it found to {@code out}.
   * Returns the exit code: 0 when the check, the upgrade or the fix went through, 1 otherwise, also
   * for a missing configuration file. An in-memory database is set up by the server itself: the
   * upgrade and the fix succeed without doing anything, and the check fails.
   */
  public static int runCommand(
      Command command, Path configurationFolder, InputStream in, PrintStream out) {
    return runCommand(
        command, configurationFolder, in, out, SchemaMigrator::fromHibernateProperties);
  }

  /** The same, where {@code migrators} makes the migrator of each track, for tests with steps. */
  static int runCommand(
      Command command,
      Path configurationFolder,
      InputStream in,
      PrintStream out,
      BiFunction<Properties, SchemaTrack, SchemaMigrator> migrators) {
    String commandLine = "bin/start-uc-server " + command.option;
    try {
      Path serverFile = configurationFolder.resolve("server.properties");
      Path hibernateFile = configurationFolder.resolve("hibernate.properties");
      for (Path file : List.of(serverFile, hibernateFile)) {
        if (!Files.isRegularFile(file)) {
          throw new IllegalStateException(
              "The configuration file "
                  + file.toAbsolutePath()
                  + " is not found: run "
                  + commandLine
                  + " in the Unity Catalog folder, the one that holds etc/conf.");
        }
      }
      ServerProperties serverProperties = new ServerProperties(serverFile.toString());
      Properties hibernateProperties =
          HibernateConfigurator.setupHibernateProperties(serverProperties, hibernateFile);
      if (command != Command.UPGRADE) {
        openH2OnlyIfItExists(hibernateProperties);
      }
      // Unity Catalog's track first. An upgrade or a fix stops at the first track it can't bring up
      // to date, so a later one is upgraded only on top of the earlier ones; a check reports every
      // track.
      List<SchemaTrack> tracks = SchemaTrack.enabled(serverProperties.isOpenSharingEnabled());
      // One reader for every track: a second one would not see what the first has buffered.
      BufferedReader answers = reader(in);
      // The style is chosen once, for every track.
      ConsoleTable style = ConsoleTable.detect();
      if (command == Command.UPGRADE) {
        // Every track refuses before any track upgrades. An upgrade that stopped at a later track's
        // refusal would leave the earlier track past the version that the previous release starts
        // on, so that no server could run the repair the refusal asks for.
        for (SchemaTrack track : tracks.subList(1, tracks.size())) {
          try (SchemaMigrator migrator = migrators.apply(hibernateProperties, track)) {
            if (!migrator.isInMemory()) {
              migrator.refuseUpgradeBeforeAnyStep();
            }
          }
        }
      }
      int exitCode = 0;
      for (SchemaTrack track : tracks) {
        if (tracks.size() > 1) {
          out.println(track.displayName() + "'s schema:");
        }
        int trackExitCode;
        boolean inMemory;
        try (SchemaMigrator migrator = migrators.apply(hibernateProperties, track)) {
          inMemory = migrator.isInMemory();
          trackExitCode = runCommand(migrator, command, answers, out, style);
        }
        // An in-memory database is the same for every track.
        if (inMemory || (command != Command.CHECK && trackExitCode != 0)) {
          return trackExitCode;
        }
        if (exitCode == 0) {
          exitCode = trackExitCode;
        }
      }
      return exitCode;
    } catch (RuntimeException e) {
      LOGGER.error("{} failed", commandLine, e);
      out.println(
          command != Command.UPGRADE && isH2DatabaseNotFound(e)
              ? "The H2 database file that hibernate.connection.url names is not found, and this"
                  + " command does not create it: check the configuration, and run "
                  + commandLine
                  + " in the Unity Catalog folder, the one that holds etc/conf."
              : shown(e));
      return 1;
    }
  }

  /** {@link #runCommand(Command, Path, InputStream, PrintStream)} on one track. */
  private static int runCommand(
      SchemaMigrator migrator,
      Command command,
      BufferedReader in,
      PrintStream out,
      ConsoleTable style) {
    if (migrator.isInMemory()) {
      // The server sets it up when it starts, so an upgrade has nothing to do and succeeds, as in a
      // deployment that runs the upgrade before every start. A check has nothing to report on a
      // database that does not exist yet, and so fails.
      out.println(
          "The database is in memory: the server sets it up itself when it starts, so there is"
              + " nothing to "
              + switch (command) {
                case CHECK -> "check.";
                case UPGRADE -> "upgrade.";
                case FIX_DUPLICATES -> "fix.";
              });
      return command == Command.CHECK ? 1 : 0;
    }
    if (command == Command.CHECK) {
      return migrator.checkSchema(out, style);
    }
    if (command == Command.FIX_DUPLICATES) {
      return migrator.fixDuplicates(in, out, style) == 0 ? 0 : 1;
    }
    migrator.upgradeSchema();
    out.println("The database schema is at version " + migrator.latestVersion() + ".");
    return 0;
  }

  /**
   * Whether {@code url} is an in-memory H2 URL: {@code jdbc:h2:mem:}, the unnamed {@code
   * jdbc:h2:.}, or one of H2's in-memory file systems ({@code memFS:}, {@code memLZF:}, {@code
   * nioMemFS:}, {@code nioMemLZF:}).
   */
  private static boolean isH2InMemory(String url) {
    String h2 = HibernateConfigurator.h2Url(url);
    return h2 != null
        && h2.matches(
            "(?s)jdbc:h2:(?:mem:|memfs:|memlzf:|niomemfs:|niomemlzf:).*|jdbc:h2:\\.(?:;.*)?");
  }

  /**
   * Makes a check open an H2 file database only if it exists: H2 creates a missing file when it
   * connects, and a check must change nothing. Sets {@code IFEXISTS=TRUE} on each H2 file URL the
   * pool may use ({@code hibernate.connection.url}, or the data source class's URL property), also
   * behind a wrapping driver, replacing an {@code IFEXISTS} the URL sets, and removing one that a
   * data source property sets (H2 reads those as settings of the URL, and refuses a different
   * value). Returns whether there was one.
   */
  private static boolean openH2OnlyIfItExists(Properties hibernateProperties) {
    boolean h2File = false;
    for (String key : HibernateConfigurator.urlSettings(hibernateProperties)) {
      String url = hibernateProperties.getProperty(key);
      if (HibernateConfigurator.h2Url(url) != null && !isH2InMemory(url)) {
        hibernateProperties.setProperty(key, withIfExists(url));
        h2File = true;
      }
    }
    if (h2File) {
      for (String key : hibernateProperties.stringPropertyNames()) {
        if (key.startsWith(HIKARI_DATA_SOURCE)
            && key.substring(HIKARI_DATA_SOURCE.length()).equalsIgnoreCase("ifexists")) {
          hibernateProperties.remove(key);
        }
      }
    }
    return h2File;
  }

  private static final String HIKARI_DATA_SOURCE = "hibernate.hikari.dataSource.";

  /**
   * {@code url} with {@code IFEXISTS=TRUE} as its last setting, after dropping its other {@code
   * IFEXISTS} settings. H2 ends a setting at a {@code ;} that no backslash escapes, and a backslash
   * escapes the character after it, so a {@code ;IFEXISTS=} inside a setting's value, such as
   * {@code INIT}, is not a setting.
   */
  private static String withIfExists(String url) {
    int settings = url.indexOf(';');
    if (settings < 0) {
      return url + ";IFEXISTS=TRUE";
    }
    List<String> kept = new ArrayList<>();
    StringBuilder setting = new StringBuilder();
    String rest = url.substring(settings + 1);
    for (int i = 0; i <= rest.length(); i++) {
      if (i == rest.length() || rest.charAt(i) == ';') {
        String text = setting.toString();
        int equal = text.indexOf('=');
        if (!text.isEmpty()
            && !(equal >= 0 && text.substring(0, equal).trim().equalsIgnoreCase("ifexists"))) {
          kept.add(text);
        }
        setting.setLength(0);
      } else {
        setting.append(rest.charAt(i));
        if (rest.charAt(i) == '\\' && i + 1 < rest.length()) {
          setting.append(rest.charAt(++i));
        }
      }
    }
    kept.add("IFEXISTS=TRUE");
    return url.substring(0, settings) + ";" + String.join(";", kept);
  }

  /** Whether H2 failed to open {@code e}'s database because it does not exist. */
  private static boolean isH2DatabaseNotFound(Throwable e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      // 90013: database not found; 90146: not found with IFEXISTS=TRUE
      if (cause instanceof SQLException sql
          && (sql.getErrorCode() == 90013 || sql.getErrorCode() == 90146)) {
        return true;
      }
    }
    return false;
  }

  /** Whether the database is an in-memory H2 database, which lasts only as long as its process. */
  public boolean isInMemory() {
    return isH2InMemory(connectionUrl());
  }

  /** The URL of the connection the pool opens. */
  public String connectionUrl() {
    try (Connection connection = dataSource.getConnection()) {
      return connection.getMetaData().getURL();
    } catch (SQLException e) {
      throw new IllegalStateException("Could not connect to the database: " + e.getMessage(), e);
    }
  }

  /**
   * H2's run lock holds only within this process, because it opens a database file in one process.
   * Its server mode lets several processes open the database, so they could run steps twice at
   * once. Read from the configuration, before any connection: the connection's URL leaves {@code
   * AUTO_SERVER} out.
   */
  private static void refuseH2ServerMode(HikariConfig config) {
    Properties driver = config.getDataSourceProperties();
    // Hikari uses the data source class's URL when it has a class; check both URLs.
    for (String url : new String[] {config.getJdbcUrl(), property(driver, "url")}) {
      String lower = url == null ? "" : url.toLowerCase(Locale.ROOT);
      if (lower.contains(":h2:")
          && (lower.contains(":h2:tcp:")
              || lower.contains(":h2:ssl:")
              || isOn(setting(lower, "auto_server"))
              || isOn(property(driver, "auto_server")))) {
        throw new IllegalStateException(
            "H2 in server mode is not supported: the schema migration needs one server per H2"
                + " file. Use a jdbc:h2:file: URL without AUTO_SERVER.");
      }
    }
  }

  /**
   * The value of a {@code ;name=value} setting in a lower-case H2 URL, or {@code null}. Reads the
   * settings as H2 does: a backslash keeps the next character, so {@code auto\_server} is {@code
   * auto_server}.
   */
  private static String setting(String lowerUrl, String name) {
    int start = lowerUrl.indexOf(';');
    if (start < 0) {
      return null;
    }
    List<String> parts = new ArrayList<>();
    StringBuilder part = new StringBuilder();
    for (int i = start + 1; i < lowerUrl.length(); i++) {
      char c = lowerUrl.charAt(i);
      if (c == ';') {
        parts.add(part.toString());
        part.setLength(0);
      } else {
        part.append(c == '\\' && i + 1 < lowerUrl.length() ? lowerUrl.charAt(++i) : c);
      }
    }
    parts.add(part.toString());
    for (String setting : parts) {
      int equals = setting.indexOf('=');
      if (equals > 0 && setting.substring(0, equals).trim().equals(name)) {
        return setting.substring(equals + 1);
      }
    }
    return null;
  }

  /** A driver property whose name matches {@code name} in any case, or {@code null}. */
  private static String property(Properties properties, String name) {
    return properties.stringPropertyNames().stream()
        .filter(key -> key.equalsIgnoreCase(name))
        .map(properties::getProperty)
        .findFirst()
        .orElse(null);
  }

  /** H2 reads a setting as true only for 1, t, y, yes and true (any case); others are off. */
  private static boolean isOn(String value) {
    return value != null
        && Set.of("1", "t", "y", "yes", "true").contains(value.trim().toLowerCase(Locale.ROOT));
  }

  /**
   * Applies this release's Unity Catalog steps to {@code dataSource}; closing it stays with the
   * caller.
   */
  public SchemaMigrator(DataSource dataSource) {
    this(dataSource, SchemaTrack.UNITY_CATALOG);
  }

  /** Applies this release's steps of {@code track} to {@code dataSource}. */
  public SchemaMigrator(DataSource dataSource, SchemaTrack track) {
    this(dataSource, DatabaseKind.of(dataSource), track, List.of(), List.of(), null);
  }

  /** Also applies the steps in {@code extraLocations} (tests' own steps). */
  SchemaMigrator(DataSource dataSource, List<String> extraLocations) {
    this(dataSource, SchemaTrack.UNITY_CATALOG, extraLocations, List.of());
  }

  /**
   * Also applies the steps in {@code extraLocations} and the Java steps {@code extraJavaSteps}
   * (tests' own steps) to {@code track}.
   */
  SchemaMigrator(
      DataSource dataSource,
      SchemaTrack track,
      List<String> extraLocations,
      List<JavaMigration> extraJavaSteps) {
    this(dataSource, DatabaseKind.of(dataSource), track, extraLocations, extraJavaSteps, null);
  }

  private SchemaMigrator(
      DataSource dataSource,
      DatabaseKind kind,
      SchemaTrack track,
      List<String> extraLocations,
      List<JavaMigration> extraJavaSteps,
      HikariDataSource ownedPool) {
    requireCurrentSchema(dataSource, kind, track);
    this.dataSource = dataSource;
    this.kind = kind;
    this.track = track;
    List<String> locations = new ArrayList<>();
    locations.add("classpath:" + track.stepsFolder() + "/" + kind.folder());
    locations.addAll(extraLocations);
    this.locations = locations.toArray(String[]::new);
    List<JavaMigration> javaSteps = new ArrayList<>(List.of(track.javaMigrations()));
    javaSteps.addAll(extraJavaSteps);
    this.javaSteps = javaSteps;
    this.ownedPool = ownedPool;
  }

  /**
   * On PostgreSQL, a connection whose search_path names no existing schema has no current schema,
   * and a table search without a schema reads every schema.
   */
  private static void requireCurrentSchema(
      DataSource dataSource, DatabaseKind kind, SchemaTrack track) {
    if (kind != DatabaseKind.POSTGRESQL) {
      return;
    }
    try (Connection connection = dataSource.getConnection()) {
      String schema = connection.getSchema();
      if (schema == null) {
        throw new IllegalStateException(
            "The connection has no current schema: set currentSchema in the JDBC URL to an"
                + " existing schema.");
      }
      // Unqualified names resolve through the whole search_path, so tables that a step creates in
      // a current schema without the track's tables would hide those in a later schema.
      String later = laterSchemaWithTrackTables(connection, track);
      if (later != null) {
        throw new IllegalStateException(
            track.displayName()
                + " tables are in schema "
                + later
                + ", which the search_path reaches after the current schema "
                + schema
                + ", so tables that the steps create there would hide them: set currentSchema in"
                + " the JDBC URL to the schema that holds the "
                + track.displayName()
                + " tables to use.");
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Could not connect to the database: " + e.getMessage(), e);
    }
  }

  /**
   * When the current schema has none of {@code track}'s tables (its schema history alone does not
   * count), a later schema on the search_path that has them; otherwise {@code null}.
   */
  private static String laterSchemaWithTrackTables(Connection connection, SchemaTrack track)
      throws SQLException {
    String ucTables =
        "SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
            + " WHERE c.relkind IN ('r', 'p') AND c.relname LIKE '"
            + track.tablePrefix().replace("_", "\\_")
            + "%'";
    try (Statement statement = connection.createStatement();
        ResultSet rs =
            statement.executeQuery(
                ucTables
                    + " AND n.nspname = ANY (current_schemas(false))"
                    + " AND n.nspname <> current_schema()"
                    + " AND NOT EXISTS ("
                    + ucTables
                    + " AND n.nspname = current_schema() AND c.relname <> '"
                    + track.historyTable()
                    + "')"
                    + " ORDER BY n.nspname LIMIT 1")) {
      return rs.next() ? rs.getString(1) : null;
    }
  }

  /**
   * Unity Catalog's migration steps written in Java, which need runtime catalog lookups (e.g.
   * dropping unnamed CHECKs).
   */
  public static JavaMigration[] javaMigrations() {
    return SchemaTrack.UNITY_CATALOG.javaMigrations();
  }

  /** This build's Flyway configuration; tests add callbacks to it. */
  FluentConfiguration flyway() {
    return Flyway.configure()
        .dataSource(dataSource)
        .locations(locations)
        .javaMigrations(javaSteps.toArray(JavaMigration[]::new))
        .table(track.historyTable())
        .failOnMissingLocations(true)
        .validateMigrationNaming(true);
  }

  /**
   * For {@code bin/start-uc-server --upgrade-schema}: under the run lock, brings the database to
   * this build's schema one step at a time, and checks that it ends with the schema of the last
   * step. Before each pending step the whole schema is compared with the steps' effect files
   * ({@code schema-effects/<database>}): it must be the schema before the step, so the step runs,
   * or after it or a later step (a run stopped before Flyway recorded the step, or an adoption), so
   * the step is recorded without running; otherwise the run stops, changing nothing more. Once the
   * schema check accepts a step, its record as a failed step (MySQL and H2 keep one) is deleted, so
   * that the step is tried again. This also sets up an empty database, and adopts a database
   * without schema history when its schema is exactly that of {@link #ADOPTED_RELEASE} (the steps
   * after the first run) or of a later step (the steps up to it are recorded without running, and
   * the steps after it run). Before any step it also refuses when existing rows break a unique key
   * that a step adds, and {@link #fixDuplicates} repairs them. A second run at the same time waits
   * for the first: on H2, one in this process. Returns the number of steps it ran or recorded.
   */
  public int upgradeSchema() {
    try (RunLock lock = RunLock.acquire(dataSource, kind)) {
      refuseIfUnsupported(state());
      requireValidHistory(true);
      // runs() records a step on the schema of a later step too. The flag still matters for a last
      // step that changes nothing on this database: its schemas before and after are the same, so
      // runs() would run it, and an adoption records it.
      boolean adopted = hasLastStepsSchemaWithoutHistory();
      refuseBeforeAnyStep(adopted);
      int changed = 0;
      for (String step : pendingSteps()) {
        SchemaSnapshot schema = SchemaSnapshot.of(dataSource, track);
        boolean record = adopted || !runs(step, schema);
        // Only once the schema check passed, so that a run that refuses leaves the history as is.
        deleteFailedRecord(step);
        MigrateResult result =
            flyway()
                .baselineOnMigrate(true)
                .baselineVersion(EMPTY_BASELINE_VERSION)
                .baselineDescription("empty")
                .target(step)
                .skipExecutingMigrations(record)
                .load()
                .migrate();
        if (result.migrationsExecuted != 1 || !step.equals(recordedVersion())) {
          throw new IllegalStateException(
              "Schema step "
                  + step
                  + " was not recorded as the only change of its run. Run"
                  + " bin/start-uc-server --check-schema to see the database's state.");
        }
        LOGGER.info(
            record
                ? "Recorded schema step {} without running it: the database already has its change"
                : "Ran schema step {}",
            step);
        changed++;
      }
      requireCurrent();
      return changed;
    }
  }

  /**
   * Before any step runs, so that a step that would fail or clash with another application's names
   * leaves the database as it is, and a check reports what the upgrade does.
   */
  private void refuseBeforeAnyStep(boolean adopted) {
    List<String> running = new ArrayList<>();
    simulate(
        pendingSteps(),
        adopted,
        (step, runs) -> {
          if (runs) {
            refuseTakenNames(step);
            running.add(step);
          }
        });
    refuseExpansions(running);
    refuseDuplicates(running, ConsoleTable.detect());
  }

  /**
   * Makes the refusals that {@link #upgradeSchema()} makes before its first step, and changes
   * nothing. {@link #runCommand} calls it for every track before the first track upgrades, so that
   * a refusal of a later track comes while the previous release can still start and repair what the
   * refusal names. {@link #upgradeSchema()} makes them again under its own lock.
   */
  public void refuseUpgradeBeforeAnyStep() {
    try (RunLock lock = RunLock.acquire(dataSource, kind)) {
      refuseIfUnsupported(state());
      requireValidHistory(true);
      refuseBeforeAnyStep(hasLastStepsSchemaWithoutHistory());
    }
  }

  /**
   * For {@code bin/start-uc-server --check-schema}: prints the database's schema version and what
   * {@link #upgradeSchema()} would do with each pending step, and whether the schema allows the
   * upgrade, running the same checks on the schema as it would. It does not test the database
   * user's privileges or the run lock. Changes nothing and takes no run lock, so it can run while
   * servers of the previous release still serve. A step of this build that failed counts as
   * pending, since the upgrade deletes its record once the step's schema check passes.
   *
   * @return 0 when the schema allows the upgrade, 1 when it would refuse
   */
  int checkSchema(PrintStream out) {
    return checkSchema(out, ConsoleTable.detect());
  }

  /** {@link #checkSchema(PrintStream)} printing in {@code style}. */
  int checkSchema(PrintStream out, ConsoleTable style) {
    try {
      refuseIfUnsupported(state());
      requireValidHistory(true);
      String recorded = recordedVersion();
      List<String> pending = pendingSteps();
      out.println(
          "Schema: version "
              + (recorded == null ? "none" : recorded)
              + " "
              + style.arrow()
              + " "
              + latestVersion()
              + (pending.isEmpty()
                  ? " (no pending steps)"
                  : " (%d pending step%s)"
                      .formatted(pending.size(), pending.size() == 1 ? "" : "s")));
      Map<String, String> descriptions = descriptions();
      List<String> running = new ArrayList<>();
      List<List<String>> steps = new ArrayList<>();
      SchemaSnapshot schema;
      try {
        schema =
            simulate(
                pending,
                hasLastStepsSchemaWithoutHistory(),
                (step, runs) -> {
                  steps.add(
                      List.of(
                          "V" + step,
                          descriptions.get(step),
                          runs ? "will run" : "already applied, recorded only"));
                  if (runs) {
                    refuseTakenNames(step);
                    running.add(step);
                  }
                });
      } finally {
        if (!steps.isEmpty()) {
          out.println();
          out.print(style.table(List.of("Step", "What it does", "Status"), steps, List.of()));
        }
      }
      SchemaSnapshot expected = expected(latestVersion());
      if (!schema.equals(expected)) {
        throw new IllegalStateException(
            "The database schema differs from the schema of version "
                + latestVersion()
                + ":\n"
                + differences(schema, expected));
      }
      // After the schema comparison, so a schema that differs is reported as such.
      refuseExpansions(running);
      refuseDuplicates(running, style);
      out.println();
      out.println(
          style.ok()
              + " The schema allows the upgrade: --upgrade-schema would run the steps above.");
      return 0;
    } catch (IllegalStateException e) {
      out.println();
      out.println(shown(e));
      out.println();
      out.println(style.error() + " The schema does not allow the upgrade.");
      return 1;
    }
  }

  /** The declared unique-key step with version {@code step}, or null when there is none. */
  UniqueKeyMigration declaredStep(String step) {
    return javaSteps.stream()
        .filter(m -> m instanceof UniqueKeyMigration && step.equals(m.getVersion().getVersion()))
        .map(UniqueKeyMigration.class::cast)
        .findFirst()
        .orElse(null);
  }

  /**
   * The unique keys that the running steps {@code runningSteps} add or lower-case under, and that
   * existing rows can break.
   *
   * <ul>
   *   <li>Only a table and columns the database has now count: a key on what an earlier pending
   *       step creates is left out, before a SQL step's key is required to have a declaration. The
   *       0.7.0 baseline is left out too.
   *   <li>Each key is judged by the columns that the running steps lower-case up to it, in step
   *       order and, inside a declared step, in key order.
   *   <li>That includes a unique index that is already there or that an earlier step or key adds:
   *       it is checked under the lower-casing declaration's fix column, and refused, naming the
   *       index, when the declaration has none. See {@link UniqueKeys#groups}.
   * </ul>
   */
  private List<UniqueKeys.Target> uniqueKeys(List<String> runningSteps) {
    SchemaSnapshot current = SchemaSnapshot.of(dataSource, track);
    // table -> its columns that a running step has lower-cased so far
    Map<String, Set<String>> lowercased = new HashMap<>();
    Map<List<Object>, UniqueKeys.Target> targets = new LinkedHashMap<>();
    for (String step : runningSteps) {
      String previous = previousStep(step);
      if (previous.equals(EMPTY_BASELINE_VERSION)) {
        continue;
      }
      SchemaSnapshot before = expected(previous);
      SchemaSnapshot after = expected(step);
      UniqueKeyMigration declared = declaredStep(step);
      if (declared == null) {
        List<UniqueKeys.Added> breakable =
            UniqueKeys.uniqueIndexesAdded(before, after).stream()
                .filter(added -> current.hasColumns(added.table(), added.columns()))
                .toList();
        for (UniqueKeyMigration.Key key :
            UniqueKeys.declared(breakable, UniqueKeys.declarationsOf(track, step), track, step)) {
          addTarget(targets, current, step, key, after, lowercased);
        }
        continue;
      }
      // The unique indexes there are when a key of the step runs, by name.
      Map<String, UniqueKeys.Added> indexes = new LinkedHashMap<>(UniqueKeys.uniqueIndexes(before));
      for (UniqueKeyMigration.Key key : declared.keys()) {
        lowercased.computeIfAbsent(key.table(), t -> new HashSet<>()).addAll(key.lowercase());
        for (Map.Entry<String, UniqueKeys.Added> index : indexes.entrySet()) {
          UniqueKeys.Added covering = index.getValue();
          if (covering.table().equals(key.table())
              && !Collections.disjoint(covering.columns(), key.lowercase())
              && current.hasColumns(covering.table(), covering.columns())) {
            if (key.fix() == null || !covering.columns().contains(key.fix())) {
              throw new IllegalStateException(
                  "Schema step "
                      + step
                      + " lower-cases "
                      + String.join(", ", key.lowercase())
                      + " of "
                      + key.table()
                      + ", which the unique index "
                      + index.getKey()
                      + " covers, and does not declare a fix column and validator for that"
                      + " index.");
            }
            addTarget(
                targets,
                current,
                step,
                new UniqueKeyMigration.Key(
                    covering.table(),
                    covering.columns(),
                    List.of(),
                    key.fix(),
                    key.validator(),
                    null),
                after,
                lowercased);
          }
        }
        if (key.unique()) {
          addTarget(targets, current, step, key, after, lowercased);
          indexes.put(
              key.table() + "." + key.constraintName(),
              new UniqueKeys.Added(key.table(), key.columns()));
        }
      }
    }
    return List.copyOf(targets.values());
  }

  /**
   * Adds {@code key}, judged by the columns of {@code lowercased} that it covers, unless its table
   * and columns do not exist yet or the same key is already there.
   */
  private static void addTarget(
      Map<List<Object>, UniqueKeys.Target> targets,
      SchemaSnapshot current,
      String step,
      UniqueKeyMigration.Key key,
      SchemaSnapshot after,
      Map<String, Set<String>> lowercased) {
    if (!current.hasColumns(key.table(), key.columns())) {
      return;
    }
    UniqueKeyMigration.Key judged =
        key.lowercasing(
            key.columns().stream()
                .filter(lowercased.getOrDefault(key.table(), Set.of())::contains)
                .toList());
    targets.putIfAbsent(
        List.of(judged.table(), judged.columns(), judged.lowercase()),
        new UniqueKeys.Target(step, judged, after.primaryKey(judged.table())));
  }

  /**
   * The keys of {@code targets} that rows break, with how many groups and rows. Reads in a
   * transaction that it rolls back, and set read-only where the database honors that: a check
   * changes nothing.
   */
  private List<UniqueKeys.Duplicates> duplicates(List<UniqueKeys.Target> targets) {
    List<UniqueKeys.Duplicates> found = new ArrayList<>();
    if (targets.isEmpty()) {
      return found;
    }
    Connection connection = null;
    boolean autoCommit = true;
    boolean readOnly = false;
    try {
      connection = dataSource.getConnection();
      autoCommit = connection.getAutoCommit();
      readOnly = connection.isReadOnly();
      // PostgreSQL ignores setReadOnly in auto-commit mode, so the transaction comes first.
      connection.setAutoCommit(false);
      // A pool that tests connections with its own query (hibernate.hikari.connectionTestQuery)
      // hands this one out in a transaction, and PostgreSQL refuses setReadOnly inside one.
      connection.rollback();
      connection.setReadOnly(true);
      for (UniqueKeys.Target target : targets) {
        UniqueKeys.Duplicates duplicates = UniqueKeys.count(connection, target);
        if (duplicates.groups() > 0) {
          found.add(duplicates);
        }
      }
      return found;
    } catch (SQLException e) {
      throw new IllegalStateException(
          "Could not check the unique keys of the pending steps: " + e.getMessage(), e);
    } finally {
      if (connection != null) {
        try {
          connection.rollback();
          connection.setReadOnly(readOnly);
        } catch (SQLException | RuntimeException e) {
          LOGGER.warn("Could not end the duplicate check's transaction; closing its connection", e);
          RunLock.closeUnderlying(dataSource, connection);
        }
        RunLock.restoreAutoCommit(dataSource, connection, autoCommit);
        RunLock.close(connection);
      }
    }
  }

  /**
   * Throws when a value that a running declared step lower-cases in place would be longer than its
   * column once lower-cased ({@code İ} becomes two characters), naming each column. Without this
   * the step would fail after the steps before it committed. The width is the column's just before
   * the step, since an earlier step may widen it.
   */
  private void refuseExpansions(List<String> runningSteps) {
    SchemaSnapshot current = SchemaSnapshot.of(dataSource, track);
    List<UniqueKeys.Expansion> found = new ArrayList<>();
    try (Connection connection = dataSource.getConnection()) {
      DatabaseKind kind = DatabaseKind.of(connection);
      for (String step : runningSteps) {
        UniqueKeyMigration declared = declaredStep(step);
        String previous = previousStep(step);
        if (declared == null || previous.equals(EMPTY_BASELINE_VERSION)) {
          continue;
        }
        SchemaSnapshot before = expected(previous);
        for (UniqueKeyMigration.Key key : declared.keys()) {
          for (String column : key.lowercase()) {
            int width = before.columnSize(key.table(), column);
            // A column that an earlier pending step creates has no rows yet.
            if (width < 0 || !current.hasColumns(key.table(), List.of(column))) {
              continue;
            }
            UniqueKeys.Expansion expansion =
                UniqueKeys.expansion(connection, kind, key.table(), column, width);
            if (expansion != null) {
              found.add(expansion);
            }
          }
        }
      }
    } catch (SQLException e) {
      throw new IllegalStateException(
          "Could not check the lengths of the names that the pending steps lower-case: "
              + e.getMessage(),
          e);
    }
    if (found.isEmpty()) {
      return;
    }
    StringBuilder message =
        new StringBuilder("Existing values would be too long for their column once lower-cased:\n");
    for (UniqueKeys.Expansion e : found) {
      message
          .append("  ")
          .append(e.table())
          .append(".")
          .append(e.column())
          .append(" (")
          .append(e.width())
          .append(" characters): ")
          .append(e.values())
          .append(" value(s), the first ")
          .append(ConsoleTable.oneLine(e.example()))
          .append("\n    Fix: ")
          .append(shortenAdvice(e.table(), e.column()))
          .append("\n");
    }
    throw new IllegalStateException(
        message
            + "  Make these changes, then upgrade again. Renaming through the API needs a running"
            + " server; stop every server only for the SQL changes and for the upgrade. On MySQL,"
            + " ids are binary(16): read one with HEX(id) and write it as UNHEX(<that id>).");
  }

  /**
   * What to do about a value that is too long once lower-cased, in a table that {@code
   * --fix-duplicates} does not repair: it renames only the rows of a unique key that two rows
   * break. The advice is one the previous release can carry out: its update requests rename a
   * catalog, schema, volume, registered model, credential or external location, but a function, a
   * table or view carries only an owner, and a user's email cannot be changed.
   */
  private static String shortenAdvice(String table, String column) {
    String update =
        "shorten the row with UPDATE "
            + table
            + " SET "
            + column
            + " = <shorter value> WHERE id = <its id>, found with SELECT id FROM "
            + table
            + " WHERE "
            + column
            + " = <the value above>";
    return switch (table) {
      case "uc_dependencies" ->
          "recreate the view that names it with a shorter name (a dependency row changes only when"
              + " its view is recreated).";
      case "uc_staging_tables" ->
          "the API cannot rename a staging table, so "
              + update
              + ", which leaves every other staging table as it is; a client that still holds the"
              + " old name can no longer commit that staging table.";
      case "os_shared_data_objects" ->
          "rename the Unity Catalog object it names, then remove it from the share and add it"
              + " again.";
      case "uc_functions" ->
          "the previous release cannot rename a function: drop it and create it again with a"
              + " shorter name, or "
              + update
              + ".";
      case "uc_tables" ->
          "the previous release cannot rename a table or view: create it again with a shorter name"
              + " and restore its grants and the views that depend on it, or "
              + update
              + ", then recreate the views that depend on it and, in each share that includes it,"
              + " remove it and add it again.";
      case "uc_users" ->
          "the previous release cannot change a user's email: "
              + update
              + ", then give the new address to what names the old one, with UPDATE <table> SET"
              + " <column> = <shorter value> WHERE <column> = <the value above> for "
              + emailReferences()
              + " (on MySQL compare BINARY <column>, so that a user who has the address in another"
              + " case keeps their rows), and rotate the token signing key before you start the"
              + " servers, as after --fix-duplicates renames an email.";
      default -> "rename it with the previous release.";
    };
  }

  /**
   * The columns that a rename of an email carries over to ({@link UniqueKeys#EMAIL_REFERENCES}),
   * grouped by the tables that share the same columns, such as "owner, created_by of a, b; ...".
   */
  private static String emailReferences() {
    Map<String, List<String>> columnsByTable = new LinkedHashMap<>();
    for (UniqueKeys.Reference reference : UniqueKeys.EMAIL_REFERENCES) {
      columnsByTable
          .computeIfAbsent(reference.table(), t -> new ArrayList<>())
          .add(reference.column());
    }
    Map<String, List<String>> tablesByColumns = new LinkedHashMap<>();
    columnsByTable.forEach(
        (table, columns) ->
            tablesByColumns
                .computeIfAbsent(String.join(", ", columns), c -> new ArrayList<>())
                .add(table));
    return tablesByColumns.entrySet().stream()
        .map(e -> e.getKey() + " of " + String.join(", ", e.getValue()))
        .collect(Collectors.joining("; "));
  }

  /** Throws when rows break a unique key of one of the running steps, naming each. */
  private void refuseDuplicates(List<String> runningSteps, ConsoleTable style) {
    List<UniqueKeys.Duplicates> found = duplicates(uniqueKeys(runningSteps));
    if (found.isEmpty()) {
      return;
    }
    throw new DuplicatesRefused(
        duplicatesMessage(found, new ConsoleTable(false)), duplicatesMessage(found, style));
  }

  /**
   * The refusal of an upgrade that would leave duplicates: plain for logs, styled for the screen.
   */
  private static final class DuplicatesRefused extends IllegalStateException {
    private final String styled;

    DuplicatesRefused(String plain, String styled) {
      super(plain);
      this.styled = styled;
    }
  }

  /** What an exception says on the operator's screen: the styled text where there is one. */
  private static String shown(RuntimeException e) {
    return e instanceof DuplicatesRefused refused ? refused.styled : e.getMessage();
  }

  private static String duplicatesMessage(List<UniqueKeys.Duplicates> found, ConsoleTable style) {
    StringBuilder message = new StringBuilder();
    List<String> steps = found.stream().map(d -> d.target().step()).distinct().toList();
    for (String step : steps) {
      List<List<String>> rows = new ArrayList<>();
      for (UniqueKeys.Duplicates d : found) {
        if (d.target().step().equals(step)) {
          rows.add(
              List.of(
                  d.target().key().label(), String.valueOf(d.groups()), String.valueOf(d.rows())));
        }
      }
      message
          .append(style.error())
          .append(" Step V")
          .append(step)
          .append(" would leave existing rows that break a unique key\n")
          .append(
              style.table(
                  List.of("unique key", "duplicate groups", "rows involved"), rows, List.of(1, 2)))
          .append(examples(found, step));
    }
    return message + "  Fix: stop all servers, then run bin/start-uc-server --fix-duplicates";
  }

  /**
   * The first groups of each key of {@code step}, one line per group: the key's fix column and the
   * ids of its rows, so that an operator can rename them with the previous release's API.
   */
  private static String examples(List<UniqueKeys.Duplicates> found, String step) {
    StringBuilder lines = new StringBuilder();
    for (UniqueKeys.Duplicates d : found) {
      if (!d.target().step().equals(step)) {
        continue;
      }
      lines.append("  ").append(d.target().key().label()).append(", first groups:\n");
      for (List<UniqueKeys.Row> group : d.examples()) {
        lines.append("    ").append(d.target().key().fix()).append(" ");
        lines.append(
            group.stream()
                .map(
                    row ->
                        ConsoleTable.oneLine(row.fixValue())
                            + " (id "
                            + DuplicateFixer.show(row.id())
                            + ")")
                .collect(Collectors.joining(", ")));
        lines.append("\n");
      }
      if (d.groups() > d.examples().size()) {
        lines.append("    and ").append(d.groups() - d.examples().size()).append(" more groups\n");
      }
    }
    return lines.toString();
  }

  /**
   * For {@code bin/start-uc-server --fix-duplicates}: under the run lock, walks the groups of rows
   * that break a unique key of a pending step, and renames the rows the operator picks (read from
   * {@code in}). Returns the number of groups still left, 0 when the upgrade can go on.
   */
  int fixDuplicates(InputStream in, PrintStream out) {
    return fixDuplicates(reader(in), out, ConsoleTable.detect());
  }

  /** {@link #fixDuplicates(InputStream, PrintStream)} printing in {@code style}. */
  int fixDuplicates(InputStream in, PrintStream out, ConsoleTable style) {
    return fixDuplicates(reader(in), out, style);
  }

  /** The reader of the operator's answers, which every track's fix reads from. */
  private static BufferedReader reader(InputStream in) {
    return new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
  }

  private int fixDuplicates(BufferedReader in, PrintStream out, ConsoleTable style) {
    try (RunLock lock = RunLock.acquire(dataSource, kind)) {
      refuseIfUnsupported(state());
      requireValidHistory(true);
      List<String> running = new ArrayList<>();
      simulate(
          pendingSteps(),
          hasLastStepsSchemaWithoutHistory(),
          (step, runs) -> {
            if (runs) {
              running.add(step);
            }
          });
      List<UniqueKeys.Target> targets = uniqueKeys(running);
      List<UniqueKeys.Target> broken =
          duplicates(targets).stream().map(UniqueKeys.Duplicates::target).toList();
      if (broken.isEmpty()) {
        out.println(style.ok() + " No unique key of the pending steps is broken by existing rows.");
        return 0;
      }
      new DuplicateFixer(dataSource, kind, in, out, style).run(broken, targets);
      long left = duplicates(targets).stream().mapToLong(UniqueKeys.Duplicates::groups).sum();
      out.println();
      out.println();
      if (left == 0) {
        out.println(style.ok() + " No duplicates are left. Next, either:");
        out.println("  " + style.bullet() + " run bin/start-uc-server --upgrade-schema, or");
        out.println(
            "  "
                + style.bullet()
                + " redeploy with Helm (its upgrade-schema init container runs it)");
      } else {
        out.println(
            style.error() + " " + left + " group(s) are left: run this command again to fix them.");
      }
      return (int) left;
    }
  }

  private Map<String, String> descriptions() {
    Map<String, String> descriptions = new HashMap<>();
    for (MigrationInfo m : resolvedSteps(flyway().load().info())) {
      descriptions.put(m.getVersion().getVersion(), m.getDescription());
    }
    return descriptions;
  }

  /**
   * For server start, which changes nothing: throws unless the database is at this build's last
   * step, Flyway's validation passes (no failed step, edited step or step missing below the
   * recorded version), and the schema is the one the steps' effect files add up to. The message
   * names what brings the database there. Takes no run lock.
   */
  public void requireCurrentSchema() {
    SchemaState state = state();
    refuseIfUnsupported(state);
    if (state == SchemaState.EMPTY) {
      throw new IllegalStateException(
          "The database has no "
              + track.displayName()
              + " schema yet"
              + track.requiredBy()
              + ". Set it up with bin/start-uc-server --upgrade-schema, then start the server.");
    }
    if (state != SchemaState.CURRENT) {
      String recorded = recordedVersion();
      throw new IllegalStateException(
          "The database's "
              + track.displayName()
              + " schema is at version "
              + (recorded == null ? "none" : recorded)
              + ", and this release needs version "
              + latestVersion()
              + ". Stop every server of the previous release, run bin/start-uc-server"
              + " --upgrade-schema with this release, then start the server."
              + (state == SchemaState.UNVERSIONED
                  ? " The database has "
                      + track.tablePrefix()
                      + "* tables but no "
                      + track.historyTable()
                      + ": bin/start-uc-server --check-schema shows what the upgrade would do with"
                      + " them."
                  : ""));
    }
    requireValidHistory(false);
    requireLastStepsSchema(", then start the server");
  }

  /**
   * For server start, before Hibernate connects, which creates a missing H2 database file: throws
   * when {@code hibernateProperties} names an H2 database file that does not exist, so that a
   * mistyped path is not taken for a new database.
   */
  public static void requireH2DatabaseExists(Properties hibernateProperties) {
    Properties properties = new Properties();
    properties.putAll(hibernateProperties);
    if (!openH2OnlyIfItExists(properties)) {
      return;
    }
    try (SchemaMigrator ignored = fromHibernateProperties(properties)) {
      // Opening it is the check.
    } catch (RuntimeException e) {
      if (isH2DatabaseNotFound(e)) {
        throw new IllegalStateException(
            "The H2 database file that hibernate.connection.url names is not found. Check the"
                + " configuration; to set up a new database there, run bin/start-uc-server"
                + " --upgrade-schema, then start the server. In a source checkout, the quickstart's"
                + " sample database is built by build/sbt buildSampleDatabase (or by starting the"
                + " server with bin/start-uc-server when build/sbt is there).",
            e);
      }
      throw e;
    }
  }

  /**
   * Whether pending {@code step} runs on a database with {@code schema}: true when the schema is
   * the one before the step, false when it is the schema of the step or of a later step (it already
   * has the step's change: a run that stopped before the step's record, or a database without
   * schema history at a later step, such as an adoption that stopped after recording some steps or
   * a database that Hibernate set up or updated), and for a first step whose earlier run stopped
   * part way (the schema history exists and holds part of its schema) true, since the first step
   * skips what is already there.
   *
   * @throws IllegalStateException when the schema is neither, naming the differences
   */
  private boolean runs(String step, SchemaSnapshot schema) {
    String previous = previousStep(step);
    SchemaSnapshot before = expected(previous);
    SchemaSnapshot after = expected(step);
    if (schema.equals(before)) {
      return true;
    }
    List<String> steps = steps();
    if (steps.subList(steps.indexOf(step), steps.size()).stream()
        .anyMatch(later -> schema.equals(expected(later)))) {
      return false;
    }
    if (previous.equals(EMPTY_BASELINE_VERSION)
        && tableNamesLowerCase().contains(track.historyTable())
        && isLeftByAStoppedRun(step, schema, after)) {
      return true;
    }
    String nearer =
        schema.differencesFrom(before).lines().count()
                <= schema.differencesFrom(after).lines().count()
            ? previous
            : step;
    throw new IllegalStateException(
        "The database schema is neither the schema of version "
            + previous
            + " nor that of version "
            + step
            + ", so schema step "
            + step
            + " can't run. It differs from version "
            + nearer
            + " in:\n"
            + differences(schema, expected(nearer))
            + "\nRepair these differences (see docs/server/upgrades.md) or restore the backup,"
            + " then run bin/start-uc-server --upgrade-schema again."
            + (track != SchemaTrack.UNITY_CATALOG
                    || tableNamesLowerCase().contains(track.historyTable())
                ? ""
                : " A database from a release before "
                    + ADOPTED_RELEASE
                    + " must be started once on a "
                    + ADOPTED_RELEASE
                    + " server first (see docs/server/upgrades.md, \"Repairing a database from"
                    + " before 0.7.0\")."));
  }

  /**
   * Whether {@code schema} is what a run of first step {@code step} that stopped part way leaves,
   * and a rerun completes into {@code after}: some of its tables, each whole except for the indexes
   * that the step creates in statements of their own. The step creates each table and index only if
   * it does not exist, so it can't add what a table lacks.
   */
  private boolean isLeftByAStoppedRun(String step, SchemaSnapshot schema, SchemaSnapshot after) {
    if (!after.entries().containsAll(schema.entries())) {
      return false;
    }
    Set<String> tables =
        schema.entries().stream()
            .filter(e -> e.startsWith("table "))
            .map(e -> e.substring("table ".length()))
            .collect(Collectors.toSet());
    Set<String> ownIndexes = indexesCreatedSeparately(step);
    return after.entries().stream()
        .filter(e -> !schema.entries().contains(e) && tables.contains(tableOf(e)))
        .allMatch(e -> e.startsWith("index ") && ownIndexes.contains(e.split(" ")[1]));
  }

  /** The table of a schema entry: the first part of its second word. */
  private static String tableOf(String entry) {
    String object = entry.split(" ")[1];
    int dot = object.indexOf('.');
    return dot < 0 ? object : object.substring(0, dot);
  }

  /**
   * The indexes, as {@code table.index}, that {@code step}'s script creates in a {@code CREATE
   * INDEX} statement of their own.
   */
  private Set<String> indexesCreatedSeparately(String step) {
    Matcher m = CREATE_INDEX.matcher(stepScript(step));
    Set<String> indexes = new HashSet<>();
    while (m.find()) {
      indexes.add(m.group(2).toLowerCase(Locale.ROOT) + "." + m.group(1).toLowerCase(Locale.ROOT));
    }
    return indexes;
  }

  /**
   * The text of {@code step}'s SQL script, from the first of the step locations that has it; for a
   * {@link UniqueKeyMigration} the {@code ALTER TABLE} statements that add its keys, for any other
   * Java migration step an empty string.
   */
  private String stepScript(String step) {
    String script = Objects.requireNonNull(stepScriptNames().get(step), step);
    if (!script.endsWith(".sql")) {
      UniqueKeyMigration declared = declaredStep(step);
      return declared == null ? "" : String.join(";\n", declared.statements());
    }
    for (String location : locations) {
      String path = location.replaceFirst("^classpath:", "") + "/" + script;
      try (InputStream in = SchemaMigrator.class.getClassLoader().getResourceAsStream(path)) {
        if (in != null) {
          return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    throw new IllegalStateException("This build has no script " + script + " for its step " + step);
  }

  private static final Pattern CONSTRAINT = Pattern.compile("(?i)\\bconstraint\\s+(\\w+)");

  private static final Pattern NAMED_CHECK_CONSTRAINT =
      Pattern.compile("(?i)\\bconstraint\\s+(\\w+)\\s+check\\b");

  private static final Pattern DROP_CONSTRAINT =
      Pattern.compile("(?i)\\bdrop\\s+constraint\\s+(if\\s+exists\\s+)?(\\w+)");

  private static final Pattern STATEMENT_TABLE =
      Pattern.compile(
          "(?i)\\b(?:alter|create)\\s+table\\s+(?:if\\s+not\\s+exists\\s+)?(?:only\\s+)?(\\w+)");

  /**
   * A constraint as {@code table.name}, in lower case: PostgreSQL and MySQL name a constraint per
   * table, so another application's table can have a constraint of the same name.
   */
  private static String constraintKey(String table, String name) {
    return table.toLowerCase(Locale.ROOT) + "." + name.toLowerCase(Locale.ROOT);
  }

  /**
   * Goes through the pending steps as {@link #upgradeSchema()} would on {@code schema} of the
   * database, without running them, and returns the schema after them. {@code onStep} gets each
   * step and whether it runs. Refuses when a step that runs drops a constraint by name, without
   * {@code IF EXISTS}, that is not there on the table it alters, for instance because it was
   * renamed: the step would fail. A constraint is there when the table has it, or an earlier step
   * that runs creates it: by name, or, for a CHECK that a step adds to a table without naming it,
   * under the name that PostgreSQL gives it, which starts with the table's name.
   */
  private SchemaSnapshot simulate(
      List<String> pending, boolean adopted, BiConsumer<String, Boolean> onStep) {
    SchemaSnapshot schema = SchemaSnapshot.of(dataSource, track);
    Set<String> available = pending.isEmpty() ? new HashSet<>() : constraintKeys();
    Set<String> mysqlCheckConstraints =
        pending.isEmpty() || kind != DatabaseKind.MYSQL
            ? new HashSet<>()
            : mysqlCheckConstraintKeys();
    Set<String> existingTables = pending.isEmpty() ? Set.of() : tableNamesLowerCase();
    Set<String> checkedTables = new HashSet<>();
    for (String step : pending) {
      boolean runs = !adopted && runs(step, schema);
      onStep.accept(step, runs);
      if (!runs) {
        continue; // its change is already in the database, and so are its names
      }
      for (JavaMigration migration : javaSteps) {
        if (migration instanceof DropRangeCheckMigration drop
            && step.equals(migration.getVersion().getVersion())
            && existingTables.contains(drop.table())) {
          String droppedKey = constraintKey(drop.table(), drop.verifySingleMatch(dataSource, kind));
          available.remove(droppedKey);
          mysqlCheckConstraints.remove(droppedKey);
        }
      }
      // One entry per statement (a step's statements do not contain a semicolon otherwise).
      String[] statements = stepScript(step).replaceAll("(?m)--.*$", "").split(";");
      Set<String> required = new TreeSet<>();
      Set<String> dropped = new HashSet<>();
      for (String statement : statements) {
        String table = statementTable(statement);
        Matcher m = DROP_CONSTRAINT.matcher(statement);
        while (m.find()) {
          String name = m.group(2).toLowerCase(Locale.ROOT);
          dropped.add(constraintKey(table, name));
          if (m.group(1) == null) {
            required.add(constraintKey(table, name));
          }
        }
      }
      for (String key : required) {
        int dot = key.indexOf('.');
        String table = key.substring(0, dot);
        String name = key.substring(dot + 1);
        boolean unnamedCheck =
            name.endsWith("_check")
                && checkedTables.contains(table)
                && name.startsWith(table + "_");
        if (!available.contains(key) && !unnamedCheck) {
          throw new IllegalStateException(
              "Schema step "
                  + step
                  + " drops the constraint "
                  + name
                  + ", but the database has no constraint of that name on the table "
                  + table
                  + ", for instance because it was renamed. Restore the name, or restore the"
                  + " backup, then run the command again.");
        }
      }
      SchemaSnapshot after = expected(step);
      Set<String> added = new HashSet<>(after.entries());
      added.removeAll(expected(previousStep(step)).entries());
      added.stream()
          .filter(e -> e.startsWith("check "))
          .forEach(e -> checkedTables.add(e.split(" ")[1].toLowerCase(Locale.ROOT)));
      available.removeAll(dropped);
      mysqlCheckConstraints.removeAll(dropped);
      for (String statement : statements) {
        String table = statementTable(statement);
        boolean alterTable = statement.trim().regionMatches(true, 0, "ALTER TABLE", 0, 11);
        String stripped = DROP_CONSTRAINT.matcher(statement).replaceAll("");
        Set<String> createdChecks = new HashSet<>();
        Matcher checkMatcher = NAMED_CHECK_CONSTRAINT.matcher(stripped);
        while (checkMatcher.find()) {
          createdChecks.add(checkMatcher.group(1).toLowerCase(Locale.ROOT));
        }
        Matcher created = CONSTRAINT.matcher(stripped);
        while (created.find()) {
          String name = created.group(1).toLowerCase(Locale.ROOT);
          boolean isCheck = createdChecks.contains(name);
          String key = constraintKey(table, name);
          String holder =
              alterTable
                  ? existingConstraintHolder(available, mysqlCheckConstraints, table, name, isCheck)
                  : null;
          if (holder != null) {
            String conflict =
                holder.equals(table.toLowerCase(Locale.ROOT))
                    ? ", which already has a constraint of that name."
                    : ", but table " + holder + " already has a constraint of that name.";
            throw new IllegalStateException(
                "Schema step "
                    + step
                    + " creates the constraint "
                    + name
                    + " on table "
                    + table
                    + conflict
                    + " Rename the existing constraint, or restore the backup, then run the command"
                    + " again.");
          }
          available.add(key);
          if (isCheck && kind == DatabaseKind.MYSQL) {
            mysqlCheckConstraints.add(key);
          }
        }
      }
      schema = after;
    }
    return schema;
  }

  /** The table that {@code statement} alters or creates, or an empty name. */
  private static String statementTable(String statement) {
    Matcher m = STATEMENT_TABLE.matcher(statement);
    return m.find() ? m.group(1) : "";
  }

  /**
   * Returns the lower-case owning table name if {@code name} is already taken according to this
   * database's constraint namespace (per-table on PostgreSQL, schema-wide on H2, and schema-wide
   * among CHECK constraints on MySQL), or {@code null} when free.
   */
  private String existingConstraintHolder(
      Set<String> available,
      Set<String> mysqlCheckConstraints,
      String table,
      String name,
      boolean isCheck) {
    String lowerTable = table.toLowerCase(Locale.ROOT);
    if (available.contains(constraintKey(lowerTable, name))) {
      return lowerTable;
    }
    if (kind == DatabaseKind.POSTGRESQL || (kind == DatabaseKind.MYSQL && !isCheck)) {
      return null;
    }
    Set<String> scope = kind == DatabaseKind.MYSQL ? mysqlCheckConstraints : available;
    String suffix = "." + name.toLowerCase(Locale.ROOT);
    return scope.stream()
        .filter(k -> k.endsWith(suffix))
        .map(k -> k.substring(0, k.indexOf('.')))
        .sorted()
        .findFirst()
        .orElse(null);
  }

  /** The constraints in the database's schema, as {@link #constraintKey}s. */
  private Set<String> constraintKeys() {
    String sql =
        switch (kind) {
          case H2 ->
              "SELECT TABLE_NAME, CONSTRAINT_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS"
                  + " WHERE CONSTRAINT_SCHEMA = SCHEMA()";
          case POSTGRESQL ->
              "SELECT t.relname, c.conname FROM pg_constraint c JOIN pg_class t"
                  + " ON t.oid = c.conrelid JOIN pg_namespace n ON n.oid = c.connamespace"
                  + " WHERE n.nspname = current_schema()";
          case MYSQL ->
              "SELECT TABLE_NAME, CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS"
                  + " WHERE CONSTRAINT_SCHEMA = DATABASE()";
        };
    return queryConstraintKeys(sql);
  }

  /** MySQL CHECK constraints in the database's schema, as {@link #constraintKey}s. */
  private Set<String> mysqlCheckConstraintKeys() {
    return queryConstraintKeys(
        "SELECT TABLE_NAME, CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS"
            + " WHERE CONSTRAINT_SCHEMA = DATABASE() AND CONSTRAINT_TYPE = 'CHECK'");
  }

  private Set<String> queryConstraintKeys(String sql) {
    Set<String> keys = new HashSet<>();
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(sql)) {
      while (rs.next()) {
        keys.add(constraintKey(rs.getString(1), rs.getString(2)));
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Could not read the schema's names: " + e.getMessage(), e);
    }
    return keys;
  }

  /**
   * Refuses when a name that pending {@code step} gives an index or a constraint is taken by an
   * object that is not the track's (not on one of its tables): the step would then skip creating
   * its index, as it creates indexes only if they don't exist, or fail part way. The names that
   * clash are those the database shares between tables: H2's index names and constraint names in a
   * schema, PostgreSQL's names of the schema's tables, views, sequences and indexes, and MySQL's
   * foreign key and CHECK constraint names in a database.
   */
  private void refuseTakenNames(String step) {
    Set<String> added = new HashSet<>(expected(step).entries());
    added.removeAll(expected(previousStep(step)).entries());
    Set<String> tables = namesOf(added, "table ");
    Set<String> indexes = namesOf(added, "index ");
    Set<String> foreignKeys = namesOf(added, "fk ");
    Set<String> constraints = new HashSet<>();
    String script = stepScript(step);
    Matcher m = CONSTRAINT.matcher(script);
    while (m.find()) {
      constraints.add(m.group(1).toLowerCase(Locale.ROOT));
    }
    Set<String> checkConstraints = new HashSet<>();
    Matcher checkMatcher = NAMED_CHECK_CONSTRAINT.matcher(script);
    while (checkMatcher.find()) {
      checkConstraints.add(checkMatcher.group(1).toLowerCase(Locale.ROOT));
    }
    // The tables the schema check reads.
    Set<String> schemaTables = tableNamesLowerCase();
    String sql =
        switch (kind) {
          case H2 ->
              "SELECT 'index', INDEX_NAME, TABLE_NAME FROM INFORMATION_SCHEMA.INDEXES"
                  + " WHERE INDEX_SCHEMA = SCHEMA() UNION ALL SELECT 'constraint',"
                  + " CONSTRAINT_NAME, TABLE_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS"
                  + " WHERE CONSTRAINT_SCHEMA = SCHEMA() UNION ALL SELECT 'view', TABLE_NAME,"
                  + " NULL FROM INFORMATION_SCHEMA.TABLES"
                  + " WHERE TABLE_SCHEMA = SCHEMA() AND TABLE_TYPE = 'VIEW'"
                  + " UNION ALL SELECT 'synonym', SYNONYM_NAME, NULL"
                  + " FROM INFORMATION_SCHEMA.SYNONYMS WHERE SYNONYM_SCHEMA = SCHEMA()";
          case POSTGRESQL ->
              "SELECT CASE c.relkind WHEN 'r' THEN 'table' WHEN 'p' THEN 'partitioned table' WHEN"
                  + " 'v' THEN 'view' WHEN 'm' THEN 'view' WHEN 'S' THEN 'sequence' WHEN 'i' THEN"
                  + " 'index' WHEN 'I' THEN 'index' ELSE 'relation' END, c.relname, t.relname FROM"
                  + " pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace LEFT JOIN pg_index x"
                  + " ON x.indexrelid = c.oid LEFT JOIN pg_class t ON t.oid = x.indrelid WHERE"
                  + " n.nspname = current_schema()"
                  // A type that is not a relation's row type, which shares the names of tables.
                  + " UNION ALL SELECT 'type', y.typname, NULL FROM pg_type y"
                  + " JOIN pg_namespace m ON m.oid = y.typnamespace"
                  + " WHERE m.nspname = current_schema() AND y.typrelid = 0"
                  + " AND y.typcategory <> 'A'";
          case MYSQL ->
              "SELECT 'foreign key', CONSTRAINT_NAME, TABLE_NAME"
                  + " FROM information_schema.TABLE_CONSTRAINTS"
                  + " WHERE CONSTRAINT_SCHEMA = DATABASE() AND CONSTRAINT_TYPE = 'FOREIGN KEY'"
                  + " UNION ALL SELECT 'check constraint', CONSTRAINT_NAME, TABLE_NAME"
                  + " FROM information_schema.TABLE_CONSTRAINTS"
                  + " WHERE CONSTRAINT_SCHEMA = DATABASE() AND CONSTRAINT_TYPE = 'CHECK'"
                  + " UNION ALL SELECT 'view', TABLE_NAME, NULL FROM information_schema.TABLES"
                  + " WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'VIEW'";
        };
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(sql)) {
      while (rs.next()) {
        String holder = rs.getString(1);
        String name = rs.getString(2).toLowerCase(Locale.ROOT);
        String table = rs.getString(3);
        // The track's only: one of its tables, or an index or constraint on one. A view or a
        // sequence has no owning table and is never skipped, and neither is an object on a table
        // that the schema check doesn't read, such as a partitioned table on PostgreSQL.
        String owner = table != null ? table : holder.equals("table") ? name : "";
        if (track.isSchemaTable(owner) && schemaTables.contains(owner.toLowerCase(Locale.ROOT))) {
          continue; // the track's own: the schema check covers it
        }
        boolean taken =
            switch (kind) {
              case H2 ->
                  (holder.equals("index")
                          ? indexes
                          : holder.equals("view") || holder.equals("synonym")
                              ? tables
                              : constraints)
                      .contains(name);
              case POSTGRESQL ->
                  holder.equals("type")
                      ? tables.contains(name)
                      : indexes.contains(name) || tables.contains(name);
              case MYSQL ->
                  (holder.equals("view")
                          ? tables
                          : holder.equals("check constraint") ? checkConstraints : foreignKeys)
                      .contains(name);
            };
        if (taken) {
          throw new IllegalStateException(
              "Schema step "
                  + step
                  + " creates a table, index or constraint named "
                  + name
                  + ", but the "
                  + holder
                  + " "
                  + name
                  + (table == null ? "" : " on table " + table.toLowerCase(Locale.ROOT))
                  + " already has that name"
                  + (kind == DatabaseKind.MYSQL ? " in the database" : " in the schema")
                  + ", which is not "
                  + track.displayName()
                  + "'s. Rename it"
                  + (SchemaTrack.isAnyTracksTable(owner)
                      ? ""
                      : ", or give Unity Catalog a schema of its own")
                  + ", then run the command again.");
        }
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Could not read the schema's names: " + e.getMessage(), e);
    }
  }

  /** The names of {@code entries} of a kind ({@code "index "}, {@code "fk "}), not generated. */
  private static Set<String> namesOf(Set<String> entries, String kindPrefix) {
    return entries.stream()
        .filter(e -> e.startsWith(kindPrefix))
        .map(e -> e.split(" ")[1].substring(e.split(" ")[1].indexOf('.') + 1))
        .filter(name -> !name.endsWith("_*"))
        .collect(Collectors.toSet());
  }

  /**
   * Whether the database has no applied step in its schema history (no history table, an empty one,
   * or one holding only Flyway's baseline row, as a run leaves that stopped before step 1's record)
   * and the schema of this build's last step, exactly: what Hibernate's update builds from the
   * entities on a new database, with one of the track's tables. Every step is then recorded without
   * running.
   */
  private boolean hasLastStepsSchemaWithoutHistory() {
    String recorded = recordedVersion();
    boolean noAppliedStep = recorded == null || recorded.equals(EMPTY_BASELINE_VERSION);
    return noAppliedStep
        && tableNamesLowerCase().stream().anyMatch(track::isSchemaTable)
        && SchemaSnapshot.of(dataSource, track).equals(expected(latestVersion()));
  }

  /** The step before {@code step} in this build, {@value #EMPTY_BASELINE_VERSION} for the first. */
  private String previousStep(String step) {
    String previous = EMPTY_BASELINE_VERSION;
    for (String s : steps()) {
      if (s.equals(step)) {
        return previous;
      }
      previous = s;
    }
    throw new IllegalArgumentException("Not a step of this build: " + step);
  }

  /** This build's steps after the recorded version. */
  private List<String> pendingSteps() {
    String recorded = recordedVersion();
    return steps().stream()
        .filter(
            step ->
                recorded == null
                    || MigrationVersion.fromVersion(step)
                            .compareTo(MigrationVersion.fromVersion(recorded))
                        > 0)
        .toList();
  }

  /**
   * Deletes the schema history's record of {@code step} as a failed step, if it has one, so that
   * the step is tried again. Plain SQL: Flyway's repair would also rewrite the other records'
   * checksums.
   */
  private void deleteFailedRecord(String step) {
    if (!tableNamesLowerCase().contains(track.historyTable())) {
      return;
    }
    Connection connection = null;
    Boolean autoCommit = null;
    try {
      connection = dataSource.getConnection();
      // The caller's pool may not commit by itself, and a rollback would keep the record. The
      // previous setting is restored, for a pool that does not reset it.
      autoCommit = connection.getAutoCommit();
      connection.setAutoCommit(true);
      String q = connection.getMetaData().getIdentifierQuoteString();
      try (PreparedStatement delete =
          connection.prepareStatement(
              "DELETE FROM %1$s%2$s%1$s WHERE %1$ssuccess%1$s = false AND %1$sversion%1$s = ?"
                  .formatted(q, track.historyTable()))) {
        delete.setString(1, step);
        if (delete.executeUpdate() > 0) {
          LOGGER.info("Deleted the record of failed schema step {}; it is tried again", step);
        }
      }
    } catch (SQLException e) {
      throw new IllegalStateException(
          "Could not delete the record of a failed schema step: " + e.getMessage(), e);
    } finally {
      // Cleanup never replaces the outcome of the DELETE: both calls log and swallow failures.
      if (connection != null) {
        if (autoCommit != null) {
          RunLock.restoreAutoCommit(dataSource, connection, autoCommit);
        }
        RunLock.close(connection);
      }
    }
  }

  /**
   * Throws unless Flyway's validation of the schema history passes: no failed step (also a newer
   * release's), no edited step (checksum), no step missing below the recorded version. With {@code
   * upgrading}, steps after the recorded version may be pending and may have failed: the upgrade
   * runs them. A failed step that is not one of this build's pending steps, such as a newer
   * release's, or whose script changed since it failed, is still refused: a published step is never
   * changed, and a fix for a failed step ships as a new step.
   */
  private void requireValidHistory(boolean upgrading) {
    if (!tableNamesLowerCase().contains(track.historyTable())) {
      return;
    }
    FluentConfiguration configuration = flyway();
    Set<String> retried = upgrading ? Set.copyOf(pendingSteps()) : Set.of();
    // Flyway ignores a newer release's steps (future) unless told otherwise. Nothing is ignored
    // but, for an upgrade, the steps it is about to run (pending).
    configuration.ignoreMigrationPatterns(upgrading ? "*:pending" : "");
    Flyway flyway = configuration.load();
    // Flyway reports a failed step before it compares checksums, so an edit to it goes unreported.
    Set<String> edited =
        Arrays.stream(flyway.info().all())
            .filter(
                m ->
                    m.getVersion() != null
                        && retried.contains(m.getVersion().getVersion())
                        && m.getState().isFailed()
                        && !Objects.equals(m.getAppliedChecksum(), m.getResolvedChecksum()))
            .map(m -> m.getVersion().getVersion())
            .collect(Collectors.toSet());
    String errors =
        flyway.validateWithResult().invalidMigrations.stream()
            .filter(
                m ->
                    !(m.errorDetails.errorCode == CoreErrorCode.FAILED_VERSIONED_MIGRATION
                        && retried.contains(m.version)
                        && !edited.contains(m.version)))
            .map(
                m ->
                    m.errorDetails.errorMessage
                        + (m.errorDetails.errorCode == CoreErrorCode.FAILED_VERSIONED_MIGRATION
                                && edited.contains(m.version)
                            ? "\nIts script differs from the one that failed (checksum), so it is"
                                + " not tried again. A published step is never changed: a fix for"
                                + " a failed step ships as a new step. Run the release whose step"
                                + " failed, or restore the backup."
                            : ""))
            .collect(Collectors.joining("\n"));
    if (!errors.isEmpty()) {
      throw new IllegalStateException(
          "The database's schema history does not match this release's schema steps: "
              + errors
              // --upgrade-schema and --check-schema refuse the same history, so they are no advice.
              + "\nRun the release that applied the steps, or restore the backup.");
    }
  }

  /**
   * Classifies the database against this build's steps. Changes nothing and does not take the run
   * lock, so a run in progress can change the answer. A step that failed counts as not applied.
   */
  SchemaState state() {
    Set<String> tables = tableNamesLowerCase();
    if (tables.contains(track.historyTable())) {
      String recorded = recordedVersion();
      if (recorded == null) {
        return SchemaState.PENDING;
      }
      int cmp =
          MigrationVersion.fromVersion(recorded)
              .compareTo(MigrationVersion.fromVersion(latestVersion()));
      if (cmp == 0) {
        return SchemaState.CURRENT;
      }
      return cmp > 0 ? SchemaState.AHEAD : SchemaState.PENDING;
    }
    // Other tables (Casbin's, another application's) don't count: the steps run alongside them.
    return tables.stream().anyMatch(track::isSchemaTable)
        ? SchemaState.UNVERSIONED
        : SchemaState.EMPTY;
  }

  /**
   * The highest version the schema history records as applied, {@code null} without one. A step
   * that failed does not count; Flyway's own {@code current()} counts it.
   */
  String recordedVersion() {
    if (!tableNamesLowerCase().contains(track.historyTable())) {
      return null;
    }
    return recordedVersion(flyway().load().info());
  }

  private static String recordedVersion(MigrationInfoService info) {
    return Arrays.stream(info.applied())
        .filter(m -> !m.getState().isFailed() && m.getVersion() != null)
        .map(MigrationInfo::getVersion)
        .max(MigrationVersion::compareTo)
        .map(MigrationVersion::getVersion)
        .orElse(null);
  }

  String latestVersion() {
    List<String> steps = steps();
    return steps.get(steps.size() - 1);
  }

  /** This build's steps, by version, oldest first. */
  List<String> steps() {
    return List.copyOf(stepScriptNames().keySet());
  }

  /**
   * The name of each step's script (Flyway's MigrationInfo#getScript), by version, oldest first.
   */
  private Map<String, String> stepScriptNames() {
    if (stepScriptNames == null) {
      // Assigned only once complete, so that a failed read is tried again.
      Map<String, String> names = new LinkedHashMap<>();
      resolvedSteps(flyway().load().info()).stream()
          .sorted(Comparator.comparing(MigrationInfo::getVersion))
          .forEach(m -> names.put(m.getVersion().getVersion(), m.getScript()));
      stepScriptNames = names;
    }
    return stepScriptNames;
  }

  /** The versioned steps that this build has. */
  private static List<MigrationInfo> resolvedSteps(MigrationInfoService info) {
    return Arrays.stream(info.all())
        .filter(
            m -> m.getState().isResolved() && m.getVersion() != null && !m.getType().isSynthetic())
        .toList();
  }

  /**
   * The schema that this build's steps up to {@code version} leave, added up from their effect
   * files ({@code schema-effects/<database>/V<step>.txt} for Unity Catalog's); {@link
   * SchemaSnapshot#NONE} for version 0.
   *
   * @throws IllegalStateException when an effect file is missing or does not fit
   */
  SchemaSnapshot expected(String version) {
    return expectedSchemas.computeIfAbsent(version, this::addUpEffects);
  }

  private SchemaSnapshot addUpEffects(String version) {
    MigrationVersion upTo = MigrationVersion.fromVersion(version);
    SchemaSnapshot schema = SchemaSnapshot.NONE;
    for (String step : steps()) {
      if (MigrationVersion.fromVersion(step).compareTo(upTo) > 0) {
        break;
      }
      String path = track.effectsFolder() + "/" + kind.folder() + "/V" + step + ".txt";
      try (InputStream in = SchemaMigrator.class.getClassLoader().getResourceAsStream(path)) {
        if (in == null) {
          throw new IllegalStateException(
              "This build has no effect file "
                  + path
                  + " for schema step "
                  + step
                  + ": it is incomplete. Use a release build of Unity Catalog.");
        }
        schema =
            schema.with(new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList());
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      } catch (IllegalArgumentException e) {
        throw new IllegalStateException("The effect file " + path + " " + e.getMessage(), e);
      }
    }
    return schema;
  }

  /**
   * Throws for a database that {@link #upgradeSchema()} must not change, or a build with a
   * repeatable step.
   */
  private void refuseIfUnsupported(SchemaState state) {
    String repeatable =
        Arrays.stream(flyway().load().info().all())
            // Only this build's steps: the history may record steps of another build.
            .filter(
                m ->
                    m.getState().isResolved()
                        && m.getVersion() == null
                        && !m.getType().isSynthetic())
            .map(MigrationInfo::getScript)
            .findFirst()
            .orElse(null);
    if (repeatable != null) {
      throw new IllegalStateException(
          "This build has a repeatable schema step, which is not supported: " + repeatable);
    }
    String refusal =
        switch (state) {
          case AHEAD ->
              "The schema is newer than this release (version "
                  + recordedVersion()
                  + ", this release ends at "
                  + latestVersion()
                  + "). Run the newer release.";
          default -> null;
        };
    if (refusal != null) {
      throw new IllegalStateException(refusal);
    }
  }

  /**
   * Throws unless the database is at this build's last step: recorded as applied, Flyway's
   * validation passes, and the schema is the one the steps' effect files add up to.
   */
  private void requireCurrent() {
    SchemaState state = state();
    if (state != SchemaState.CURRENT) {
      throw new IllegalStateException(
          "The database schema is " + state + "; this release needs version " + latestVersion());
    }
    requireValidHistory(false);
    requireLastStepsSchema("");
  }

  /**
   * Throws unless the schema is the one that the steps' effect files add up to for this build's
   * last step, naming the differences and then {@code then}.
   */
  private void requireLastStepsSchema(String then) {
    SchemaSnapshot schema = SchemaSnapshot.of(dataSource, track);
    SchemaSnapshot expected = expected(latestVersion());
    if (!schema.equals(expected)) {
      throw new IllegalStateException(
          "The database schema differs from the schema of version "
              + latestVersion()
              + ":\n"
              + differences(schema, expected)
              + "\nRepair these differences (see docs/server/upgrades.md) or restore the backup"
              + then
              + ".");
    }
  }

  /**
   * {@code schema}'s differences from {@code expected}. Each missing index that another table's
   * index of the same name took (see {@link #indexClashHint}) gets that clash appended.
   */
  private String differences(SchemaSnapshot schema, SchemaSnapshot expected) {
    String differences = schema.differencesFrom(expected);
    if (kind == DatabaseKind.MYSQL) {
      return differences; // its index names are per table: no clash
    }
    try (Connection connection = dataSource.getConnection()) {
      StringBuilder out = new StringBuilder();
      for (String line : differences.split("\n")) {
        out.append(line);
        Matcher m = MISSING_INDEX.matcher(line);
        String hint = m.find() ? indexClashHint(connection, m.group(2), m.group(1)) : null;
        out.append(hint == null ? "" : " (" + hint + ")").append('\n');
      }
      return out.toString().stripTrailing();
    } catch (SQLException e) {
      throw new IllegalStateException("Could not check the schema's indexes: " + e.getMessage(), e);
    }
  }

  private static final Pattern MISSING_INDEX = Pattern.compile("^missing index (\\w+)\\.(\\w+)");

  /**
   * For the index {@code index} missing on {@code table}: when a table that is not the track's has
   * an index of that name, the clash: "index idx on other_app, so ... could not create it on uc_x
   * ...". {@code null} when the index is missing for another reason.
   */
  private String indexClashHint(Connection connection, String index, String table)
      throws SQLException {
    DatabaseMetaData metaData = connection.getMetaData();
    List<String> others = new ArrayList<>();
    try (ResultSet rs =
        metaData.getTables(
            connection.getCatalog(),
            exactPattern(metaData, connection.getSchema()),
            null,
            new String[] {"TABLE"})) {
      while (rs.next()) {
        others.add(rs.getString("TABLE_NAME"));
      }
    }
    for (String other : others) {
      if (!track.isSchemaTable(other)
          && indexNames(metaData, connection, other).contains(index.toLowerCase(Locale.ROOT))) {
        return "index "
            + index
            + " is used by table "
            + other
            + ", so it could not be created on "
            + table
            + ": restore the backup (on a new install, drop the "
            + track.tablePrefix()
            + "* tables and "
            + track.historyTable()
            + "),"
            + " then rename that index"
            + (SchemaTrack.isAnyTracksTable(other) ? "" : " or give Unity Catalog its own schema")
            + ", and run the command again";
      }
    }
    return null;
  }

  private static Set<String> indexNames(
      DatabaseMetaData metaData, Connection connection, String table) throws SQLException {
    Set<String> names = new HashSet<>();
    try (ResultSet rs =
        metaData.getIndexInfo(
            connection.getCatalog(), connection.getSchema(), table, false, false)) {
      while (rs.next()) {
        String name = rs.getString("INDEX_NAME");
        if (name != null) {
          names.add(name.toLowerCase(Locale.ROOT));
        }
      }
    }
    return names;
  }

  private Set<String> tableNamesLowerCase() {
    Set<String> tables = new HashSet<>();
    try (Connection connection = dataSource.getConnection()) {
      DatabaseMetaData metaData = connection.getMetaData();
      try (ResultSet rs =
          metaData.getTables(
              connection.getCatalog(),
              exactPattern(metaData, connection.getSchema()),
              null,
              new String[] {"TABLE"})) {
        while (rs.next()) {
          tables.add(rs.getString("TABLE_NAME").toLowerCase(Locale.ROOT));
        }
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Could not list the database's tables: " + e.getMessage(), e);
    }
    return tables;
  }

  /**
   * {@code name} as a metadata search pattern that matches only itself: {@code _} and {@code %} are
   * wildcards there, so the schema {@code uc_a} would also match {@code ucxa}.
   */
  static String exactPattern(DatabaseMetaData metaData, String name) throws SQLException {
    if (name == null) {
      return null;
    }
    String escape = metaData.getSearchStringEscape();
    return name.replace(escape, escape + escape)
        .replace("_", escape + "_")
        .replace("%", escape + "%");
  }

  @Override
  public void close() {
    if (ownedPool != null) {
      ownedPool.close();
    }
  }

  /**
   * One lock per database for a whole migration run, so two runs never run the steps at the same
   * time; Flyway's own lock is released between steps. PostgreSQL takes {@code pg_advisory_lock} on
   * a fixed key (advisory locks are per database), MySQL {@code GET_LOCK} on a name derived from
   * the database's (MySQL's locks are per server). The lock is held on one connection until {@link
   * #close()}. H2 takes no lock: it locks its database file to one process.
   */
  static final class RunLock implements AutoCloseable {

    /** Any fixed key; Flyway's own advisory lock uses a different one. */
    private static final long POSTGRES_KEY = 0x75635f6d69677261L; // "uc_migra"

    /**
     * The lock calls of one database: the try that returns at once, the blocking one, the unlock.
     */
    private record LockCalls(String tryLock, String lock, String unlock) {

      static final LockCalls POSTGRESQL =
          new LockCalls(
              "SELECT pg_try_advisory_lock(" + POSTGRES_KEY + ")",
              "SELECT true FROM pg_advisory_lock(" + POSTGRES_KEY + ")",
              "SELECT pg_advisory_unlock(" + POSTGRES_KEY + ")");

      static final LockCalls MYSQL =
          new LockCalls(
              "SELECT GET_LOCK(?, 0)", "SELECT GET_LOCK(?, -1)", "SELECT RELEASE_LOCK(?)");
    }

    /**
     * H2 has no lock call, and only one process opens its database, so runs in this process take
     * turns by database URL: servers on one in-memory database start in one process.
     */
    private static final Map<String, ReentrantLock> H2_LOCKS = new ConcurrentHashMap<>();

    private final DataSource dataSource;
    private final Connection connection; // null on H2
    private final String unlockSql;
    private final String lockName; // null except on MySQL
    private final ReentrantLock h2Lock; // null except on H2
    private final boolean autoCommit;

    private RunLock(
        DataSource dataSource,
        Connection connection,
        String unlockSql,
        String lockName,
        ReentrantLock h2Lock,
        boolean autoCommit) {
      this.dataSource = dataSource;
      this.connection = connection;
      this.unlockSql = unlockSql;
      this.lockName = lockName;
      this.h2Lock = h2Lock;
      this.autoCommit = autoCommit;
    }

    /**
     * Blocks until this run holds the lock, logging once when another run holds it. Throws when the
     * database fails the lock call or does not grant the lock, so the run never starts unlocked.
     */
    static RunLock acquire(DataSource dataSource, DatabaseKind kind) {
      if (kind == DatabaseKind.H2) {
        String url;
        try (Connection connection = dataSource.getConnection()) {
          url = connection.getMetaData().getURL();
        } catch (SQLException e) {
          throw new IllegalStateException(
              "Could not connect to the database: " + e.getMessage(), e);
        }
        ReentrantLock lock = H2_LOCKS.computeIfAbsent(url, u -> new ReentrantLock());
        lock.lock();
        return new RunLock(dataSource, null, null, null, lock, true);
      }
      LockCalls calls = kind == DatabaseKind.POSTGRESQL ? LockCalls.POSTGRESQL : LockCalls.MYSQL;
      Connection connection = null;
      boolean autoCommit = true;
      try {
        connection = dataSource.getConnection();
        autoCommit = connection.getAutoCommit();
        // Outside a transaction, so the run doesn't keep one open while it holds the lock.
        connection.setAutoCommit(true);
        String lockName =
            kind == DatabaseKind.MYSQL ? mysqlLockName(currentDatabase(connection)) : null;
        if (!isTrue(connection, calls.tryLock(), lockName)) {
          logWaiting();
          if (!isTrue(connection, calls.lock(), lockName)) {
            throw new SQLException("the database did not grant it");
          }
        }
        return new RunLock(dataSource, connection, calls.unlock(), lockName, null, autoCommit);
      } catch (SQLException e) {
        if (connection != null) {
          restoreAutoCommit(dataSource, connection, autoCommit);
        }
        close(connection);
        throw new IllegalStateException(
            "Could not take the schema migration lock: " + e.getMessage(), e);
      }
    }

    /**
     * Releases the lock. Throws when the release fails, so the command stops instead of finishing
     * with the lock state unknown. The database connection underneath is then closed too, which
     * ends its session and so releases the lock; closing a pooled connection only returns it.
     */
    @Override
    public void close() {
      if (h2Lock != null) {
        h2Lock.unlock();
        return;
      }
      if (connection == null) {
        return;
      }
      try {
        if (!isTrue(connection, unlockSql, lockName)) {
          throw new SQLException("the database did not hold it for this run");
        }
        restoreAutoCommit(dataSource, connection, autoCommit);
      } catch (SQLException e) {
        closeUnderlying(dataSource, connection);
        throw new IllegalStateException(
            "Could not release the schema migration lock: "
                + e.getMessage()
                + ". The database releases it when the connection closes; run the command again.",
            e);
      } finally {
        close(connection);
      }
    }

    /**
     * Puts back the connection's auto-commit setting, for a pool that does not reset it. If that
     * fails, closes the schema migration's database connection underneath, so the pool does not
     * hand it out again with the wrong setting.
     */
    static void restoreAutoCommit(
        DataSource dataSource, Connection connection, boolean autoCommit) {
      try {
        connection.setAutoCommit(autoCommit);
      } catch (SQLException | RuntimeException e) {
        LOGGER.warn("Could not restore the connection's auto-commit setting; closing it", e);
        closeUnderlying(dataSource, connection);
      }
    }

    private static void logWaiting() {
      LOGGER.info("Another run is migrating the schema; waiting for it to finish.");
    }

    private static byte[] currentDatabase(Connection connection) throws SQLException {
      try (Statement statement = connection.createStatement();
          ResultSet rs = statement.executeQuery("SELECT HEX(DATABASE())")) {
        String database = rs.next() ? rs.getString(1) : null;
        if (database == null) {
          throw new SQLException("the connection has no current database");
        }
        return HexFormat.of().parseHex(database);
      }
    }

    /**
     * Builds the MySQL lock name used by earlier builds in SQL. It must stay identical across
     * releases so servers of different versions exclude each other.
     */
    static String mysqlLockName(byte[] database) throws SQLException {
      try {
        byte[] digest = MessageDigest.getInstance("SHA-1").digest(database);
        return "uc_migrate." + HexFormat.of().formatHex(digest);
      } catch (NoSuchAlgorithmException e) {
        throw new SQLException("SHA-1 is unavailable", e);
      }
    }

    /**
     * Runs a lock call and returns whether it returned true (MySQL's 1). A NULL result throws
     * (MySQL's error result); a false result returns false.
     */
    private static boolean isTrue(Connection connection, String sql, String lockName)
        throws SQLException {
      try (Statement statement =
          lockName == null ? connection.createStatement() : connection.prepareStatement(sql)) {
        ResultSet result;
        if (lockName == null) {
          result = statement.executeQuery(sql);
        } else {
          PreparedStatement prepared = (PreparedStatement) statement;
          prepared.setString(1, lockName);
          result = prepared.executeQuery();
        }
        try (ResultSet rs = result) {
          if (!rs.next()) {
            return false;
          }
          boolean value = rs.getBoolean(1);
          if (rs.wasNull()) {
            throw new SQLException("the lock call returned NULL");
          }
          return value;
        }
      }
    }

    /**
     * Discards the schema migration's database connection and makes a best effort to end its
     * database session. A Hikari pool evicts it, so it is not handed out again, also when the
     * caller's DataSource wraps the pool and the connection can be unwrapped to Hikari's own. For
     * any other pool, or a connection that cannot be unwrapped to Hikari's own, the connection is
     * aborted, and closed directly when that left it open (a driver's abort may do nothing, as H2's
     * does).
     */
    static void closeUnderlying(DataSource dataSource, Connection connection) {
      boolean evicted = false;
      try {
        // Hikari ignores an eviction of a connection that is not its own, so a wrapped connection
        // is unwrapped first. The class-name check only has to be right when it says yes: a name
        // that does not match (for example under shading) means abort instead of evict.
        if (dataSource.isWrapperFor(HikariDataSource.class)) {
          Connection own = hikariConnection(connection);
          if (own.getClass().getName().startsWith("com.zaxxer.hikari.")) {
            dataSource.unwrap(HikariDataSource.class).evictConnection(own);
            evicted = true;
          }
        }
      } catch (SQLException | RuntimeException e) {
        LOGGER.warn("Could not evict the schema migration's database connection from its pool", e);
      }
      try {
        if (!evicted) {
          connection.abort(Runnable::run);
        }
      } catch (SQLException | RuntimeException e) {
        LOGGER.warn("Could not abort the schema migration's database connection", e);
      }
      // Also after an eviction: Hikari closes an evicted connection asynchronously, so the session
      // would stay open until it does.
      // On H2 the pool keeps a connection that was closed directly: H2's abort does nothing and
      // its closed-connection error does not make Hikari drop it. So a wrapper that cannot unwrap
      // to Hikari's connection leaves the pool with that connection on H2.
      try {
        if (!connection.unwrap(Connection.class).isClosed()) {
          connection.unwrap(Connection.class).close();
        }
      } catch (SQLException | RuntimeException e) {
        LOGGER.warn(
            "Could not close the schema migration's database connection; a lock it holds stays held"
                + " until that database session ends",
            e);
      }
    }

    /** Hikari's own connection behind a wrapper, or the connection itself when there is none. */
    private static Connection hikariConnection(Connection connection) throws SQLException {
      return !connection.getClass().getName().startsWith("com.zaxxer.hikari.")
              && connection.isWrapperFor(ProxyConnection.class)
          ? connection.unwrap(ProxyConnection.class)
          : connection;
    }

    private static void close(Connection connection) {
      try {
        if (connection != null) {
          connection.close();
        }
      } catch (SQLException | RuntimeException e) {
        // A pool may throw on a connection it evicted.
        LOGGER.debug("Could not close the schema migration's database connection", e);
      }
    }
  }
}
