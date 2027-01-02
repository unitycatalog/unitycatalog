package io.unitycatalog.server.security;

import com.auth0.jwt.JWT;
import com.auth0.jwt.JWTCreator;
import com.auth0.jwt.algorithms.Algorithm;
import io.unitycatalog.server.auth.decorator.UnityAccessUtil;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.UUID;
import lombok.Getter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SecurityContext {

  public interface Issuers {
    String INTERNAL = "internal";
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(SecurityContext.class);

  private final Path serviceTokenFile;

  @Getter private final Algorithm algorithm;
  @Getter private final String serviceName;
  @Getter private final String localIssuer;

  public SecurityContext(
      Path configurationFolder,
      SecurityConfiguration securityConfiguration,
      String serviceName,
      String localIssuer) {
    this.serviceName = serviceName;
    this.localIssuer = localIssuer;

    serviceTokenFile = configurationFolder.resolve("token.txt");

    algorithm = securityConfiguration.algorithmRSA();

    deleteServiceTokenFile(securityConfiguration.getPrivateKeyFile());
  }

  /**
   * Creates an access token for the user with {@code userId} and {@code principalEmail}. The id
   * ties the token to that user row: another user who takes the email later is refused, even in the
   * same second, which the token's whole-second issue time cannot tell apart.
   */
  public String createAccessToken(String principalEmail, UUID userId, Duration ttl) {
    return accessTokenBuilder(principalEmail, ttl)
        .withClaim(JwtClaim.USER_ID.key(), userId.toString())
        .sign(algorithm);
  }

  /**
   * Creates an access token that names no user row, like those issued before tokens carried the
   * user id. It is accepted for the user who has the email if the token was issued after that user
   * was created or last changed email.
   */
  public String createAccessToken(String principalEmail, Duration ttl) {
    return accessTokenBuilder(principalEmail, ttl).sign(algorithm);
  }

  private JWTCreator.Builder accessTokenBuilder(String principalEmail, Duration ttl) {
    Instant expiresAt = Instant.now().plus(ttl);
    return JWT.create()
        .withSubject(serviceName)
        .withIssuer(localIssuer)
        .withIssuedAt(new Date())
        .withExpiresAt(Date.from(expiresAt))
        .withJWTId(UUID.randomUUID().toString())
        .withClaim(JwtClaim.TOKEN_TYPE.key(), JwtTokenType.ACCESS.name())
        .withClaim(JwtClaim.SUBJECT.key(), principalEmail);
  }

  public String createServiceToken() {
    return createServiceToken(algorithm, serviceName, localIssuer);
  }

  /** Creates an admin service token. It has no expiry, so it is valid while the key is. */
  static String createServiceToken(Algorithm algorithm, String serviceName, String localIssuer) {
    return JWT.create()
        .withSubject(serviceName)
        .withIssuer(localIssuer)
        .withIssuedAt(new Date())
        .withJWTId(UUID.randomUUID().toString())
        .withClaim(JwtClaim.TOKEN_TYPE.key(), JwtTokenType.SERVICE.name())
        .withClaim(JwtClaim.SUBJECT.key(), UnityAccessUtil.BOOTSTRAP_ADMIN_EMAIL)
        .sign(algorithm);
  }

  // Earlier versions wrote an admin token that does not expire to token.txt in the configuration
  // folder, so remove that plaintext copy; bin/uc-admin-token prints an admin token when needed.
  // Removing the file does not revoke copies; changing the signing key does. A file it cannot
  // delete is left in place with a warning, so a configuration folder the server cannot write to
  // does not stop startup. A signing key file that is itself named token.txt is kept.
  private void deleteServiceTokenFile(Path signingKeyFile) {
    try {
      if (Files.exists(serviceTokenFile) && Files.isSameFile(serviceTokenFile, signingKeyFile)) {
        LOGGER.warn("Keeping {}: it is the token signing key file.", serviceTokenFile);
        return;
      }
      if (Files.deleteIfExists(serviceTokenFile)) {
        LOGGER.warn(
            "Deleted {}: the server no longer writes an admin token, and bin/uc-admin-token"
                + " prints one. Copies of the deleted token stay valid until the signing key"
                + " changes.",
            serviceTokenFile);
      }
    } catch (IOException e) {
      LOGGER.warn(
          "Cannot delete {}, which holds an admin token that does not expire; delete it: {}",
          serviceTokenFile,
          e.toString());
    }
  }
}
