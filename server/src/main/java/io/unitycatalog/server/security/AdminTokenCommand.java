package io.unitycatalog.server.security;

import com.auth0.jwt.algorithms.Algorithm;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.UnityCatalogServer;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.migrate.SchemaMigrator;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.security.SecurityContext.Issuers;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Date;
import java.util.Properties;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.slf4j.LoggerFactory;

/**
 * Prints an admin token signed with the server's key, for creating the first users and grants:
 * {@code bin/uc --auth_token "$(bin/uc-admin-token)" user list}. It reads the key the server signs
 * with, from the token signing key file setting or {@code etc/conf}, and writes no key or token
 * files. Run it with the server's environment, which can hold that setting.
 *
 * <p>With {@code --scim-principal <email> --idp <name> --lifetime <ISO-8601 duration>}, it prints
 * an IdP's SCIM token instead, accepted only on the SCIM API. It opens the server's database, as
 * {@code bin/start-uc-server --upgrade-schema} does, but refuses one that the upgrade has not
 * brought to this release's schema, and marks that user as the IdP's principal, which can then no
 * longer sign in. Disabling the user stops the token until the user is enabled again.
 */
public final class AdminTokenCommand {

  private static final Path CONFIGURATION_FOLDER = Path.of("etc", "conf");
  private static final String USAGE =
      "Usage: bin/uc-admin-token [--scim-principal <email> --idp <name> --lifetime <ISO-8601"
          + " duration>]";

  // The width of the users table's idp_name column.
  private static final int MAX_IDP_NAME_LENGTH = 255;

  private AdminTokenCommand() {}

  public static void main(String[] args) throws Exception {
    if (args.length == 1 && args[0].equals("--help")) {
      System.out.println(USAGE);
      return;
    }
    // Logs go to the CLI log file, or nowhere when there is none (as in a Helm pod), so standard
    // output holds only the token.
    Path logConfig = CONFIGURATION_FOLDER.resolve("cli.log4j2.properties");
    if (Files.exists(logConfig)) {
      Configurator.initialize(null, logConfig.toString());
    } else {
      Configurator.setRootLevel(Level.OFF);
    }
    try {
      ServerProperties serverProperties =
          new ServerProperties(UnityCatalogServer.SERVER_PROPERTIES_FILE);
      if (args.length == 0) {
        run(serverProperties, CONFIGURATION_FOLDER, System.out);
        return;
      }
      // Checks the options before it opens the database.
      ScimTokenOptions.parse(args);
      Path hibernateFile = CONFIGURATION_FOLDER.resolve("hibernate.properties");
      if (!Files.isRegularFile(hibernateFile)) {
        throw new IllegalArgumentException(
            "The configuration file "
                + hibernateFile.toAbsolutePath()
                + " is not found: run bin/uc-admin-token in the Unity Catalog folder, the one that"
                + " holds etc/conf.");
      }
      // Only reads the key: a missing key is an error here, not a reason to generate one.
      Algorithm algorithm =
          SecurityConfiguration.loadExisting(serverProperties, CONFIGURATION_FOLDER).algorithmRSA();
      System.out.println(
          createScimToken(
              args,
              algorithm,
              HibernateConfigurator.setupHibernateProperties(serverProperties, hibernateFile)));
    } catch (IllegalArgumentException | IllegalStateException | BaseException e) {
      // One line, not a stack trace: a missing key, one this user cannot read, or bad options.
      System.err.println("uc-admin-token: " + e.getMessage());
      System.exit(1);
    } catch (RuntimeException e) {
      // The connection pool's or Hibernate's, whose message can be generic, as for a failed
      // session factory. The logger is got only here, after logging is set up above.
      LoggerFactory.getLogger(AdminTokenCommand.class).error("bin/uc-admin-token failed", e);
      System.err.println("bin/uc-admin-token failed: " + messageWithRootCause(e));
      System.exit(1);
    }
  }

  // Prints one admin token, signed with the key the server uses, to out.
  static void run(ServerProperties serverProperties, Path configurationFolder, PrintStream out) {
    // Only reads the key: a missing key is an error here, not a reason to generate one.
    SecurityConfiguration securityConfiguration =
        SecurityConfiguration.loadExisting(serverProperties, configurationFolder);
    out.println(
        SecurityContext.createServiceToken(
            securityConfiguration.algorithmRSA(), "server", Issuers.INTERNAL));
  }

  /** {@code e}'s message, followed by that of its deepest cause with a different message. */
  private static String messageWithRootCause(Throwable e) {
    String rootMessage = null;
    for (Throwable cause = e.getCause(); cause != null; cause = cause.getCause()) {
      if (cause.getMessage() != null && !cause.getMessage().equals(e.getMessage())) {
        rootMessage = cause.getMessage();
      }
    }
    return rootMessage == null ? e.getMessage() : e.getMessage() + " (cause: " + rootMessage + ")";
  }

  /**
   * Marks the user that {@code --scim-principal} names as the principal of the IdP that {@code
   * --idp} names, and returns its SCIM token, which expires after {@code --lifetime}.
   *
   * @throws IllegalArgumentException for options it can't mint a token from
   * @throws BaseException when the user is missing, is the admin user, or is already the principal
   *     of another IdP
   */
  public static String createScimToken(String[] args, Algorithm algorithm, UserRepository users) {
    return createScimToken(ScimTokenOptions.parse(args), algorithm, users);
  }

  /**
   * The same, on the database of {@code hibernateProperties}, which it opens without changing its
   * schema.
   *
   * @throws IllegalStateException when the database is in memory, is a missing H2 file, or is one
   *     that server start would refuse: it has schema steps to apply first, belongs to a newer
   *     release, or has an invalid schema history or a schema that differs from the steps
   */
  public static String createScimToken(
      String[] args, Algorithm algorithm, Properties hibernateProperties) {
    ScimTokenOptions options = ScimTokenOptions.parse(args);
    Properties properties = new Properties();
    properties.putAll(hibernateProperties);
    // Hibernate's update would add the columns of steps not applied yet, which then make the
    // upgrade's steps fail.
    properties.setProperty("hibernate.hbm2ddl.auto", "none");
    // Before the database is opened: H2 creates a missing database file when it connects.
    SchemaMigrator.requireH2DatabaseExists(properties);
    try (SchemaMigrator migrator = SchemaMigrator.fromHibernateProperties(properties)) {
      if (migrator.isInMemory()) {
        throw new IllegalStateException(
            "The configured database is in memory, so bin/uc-admin-token can't reach the server's"
                + " users: the server sets up an in-memory database itself.");
      }
      // The check that server start makes, so a database the server refuses gets no principal.
      migrator.requireCurrentSchema();
    }
    try (HibernateConfigurator database = new HibernateConfigurator(properties)) {
      return createScimToken(
          options,
          algorithm,
          new UserRepository(/* repositories= */ null, database.getSessionFactory()));
    }
  }

  private static String createScimToken(
      ScimTokenOptions options, Algorithm algorithm, UserRepository users) {
    User principal = users.setIdpName(options.email(), options.idpName());
    return SecurityContext.createScimToken(
        algorithm,
        "server",
        Issuers.INTERNAL,
        principal.getId(),
        options.idpName(),
        options.expiresAt());
  }

  private record ScimTokenOptions(String email, String idpName, Date expiresAt) {

    static ScimTokenOptions parse(String[] args) {
      String email = null;
      String idpName = null;
      String lifetime = null;
      for (int i = 0; i < args.length; i += 2) {
        if (i + 1 == args.length || args[i + 1].isBlank()) {
          throw new IllegalArgumentException(args[i] + " needs a value. " + USAGE);
        }
        switch (args[i]) {
          case "--scim-principal" -> email = args[i + 1];
          case "--idp" -> idpName = args[i + 1];
          case "--lifetime" -> lifetime = args[i + 1];
          default ->
              throw new IllegalArgumentException("Unknown option: " + args[i] + ". " + USAGE);
        }
      }
      if (email == null) {
        throw new IllegalArgumentException(
            "--scim-principal is required with --idp and --lifetime. " + USAGE);
      }
      if (idpName == null) {
        throw new IllegalArgumentException("--idp is required with --scim-principal. " + USAGE);
      }
      if (idpName.equals(IdentityUtils.ADMIN_OWNER)) {
        throw new IllegalArgumentException(
            "--idp can't be admin: that name is the owner of the admin's users and groups.");
      }
      if (lifetime == null) {
        throw new IllegalArgumentException(
            "--lifetime is required with --scim-principal. " + USAGE);
      }
      if (idpName.length() > MAX_IDP_NAME_LENGTH) {
        throw new IllegalArgumentException(
            "--idp is too long: it is "
                + idpName.length()
                + " characters, and the limit is "
                + MAX_IDP_NAME_LENGTH
                + ".");
      }
      return new ScimTokenOptions(email, idpName, expiryAfter(lifetime));
    }

    /**
     * The expiry of a token minted now with {@code lifetime}, checked before the user is marked.
     */
    private static Date expiryAfter(String lifetime) {
      Duration duration;
      try {
        duration = Duration.parse(lifetime);
      } catch (DateTimeParseException e) {
        duration = null;
      }
      if (duration == null || duration.compareTo(Duration.ofSeconds(1)) < 0) {
        throw new IllegalArgumentException(
            "--lifetime must be an ISO-8601 duration of at least 1 second, such as P90D: "
                + lifetime);
      }
      try {
        return Date.from(Instant.now().plus(duration));
      } catch (DateTimeException | ArithmeticException | IllegalArgumentException e) {
        // Instant.plus or Date.from: an expiry beyond what they can hold.
        throw new IllegalArgumentException("--lifetime is too long: " + lifetime);
      }
    }
  }
}
