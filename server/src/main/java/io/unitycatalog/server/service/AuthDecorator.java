package io.unitycatalog.server.service;

import static io.unitycatalog.server.security.SecurityContext.Issuers.INTERNAL;

import com.auth0.jwt.JWT;
import com.auth0.jwt.JWTVerifier;
import com.auth0.jwt.interfaces.Claim;
import com.auth0.jwt.interfaces.DecodedJWT;
import com.linecorp.armeria.common.Cookie;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.RequestHeaders;
import com.linecorp.armeria.server.DecoratingHttpServiceFunction;
import com.linecorp.armeria.server.HttpService;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.netty.util.AttributeKey;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.exception.AuthorizationException;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.TokenRevocationRepository;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.model.UserLink;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.security.IdentityProvider;
import io.unitycatalog.server.security.JwtClaim;
import io.unitycatalog.server.security.JwtTokenType;
import io.unitycatalog.server.security.SecurityContext;
import io.unitycatalog.server.security.SubjectClaim;
import io.unitycatalog.server.utils.JwksOperations;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.WildcardAllowlist;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.commons.lang3.EnumUtils;
import org.hibernate.SessionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Simple JWT access-token authorization decorator.
 *
 * <p>This decorator accepts an Authorization header with a Bearer token, or a UC_TOKEN cookie when
 * no Bearer token is present. Cookie requests other than GET, HEAD, and OPTIONS require
 * X-Requested-With: XMLHttpRequest. The token is verified to be from the "internal" issuer and the
 * token signature is checked against the internal issuer key. The token must carry a known {@code
 * type}, and an {@code ACCESS} or {@code SCIM} token must carry an expiry; the bootstrap {@code
 * SERVICE} token has none. The token's user must be enabled. A {@code SCIM} token, an IdP's token
 * from {@code bin/uc-admin-token}, is accepted only on the SCIM API, and names its user by id; that
 * user must have an IdP name, and only a SCIM token is accepted for a user with one. If all these
 * checks pass, the request is allowed to continue.
 *
 * <p>In {@code external} authentication mode the decorator also accepts an access token from a
 * configured identity provider, by its issuer (exact, or a pattern with {@code *}): the signature
 * (the issuer's JWKS), expiry and audience are checked, and the token's subject claim finds the
 * user linked to it. The first call links the enabled row with the token's {@code email}, if the
 * admin or this IdP owns it, or creates the row, owned by this IdP and with no grants, if no row
 * has that email; later calls match the link only. The server's own ACCESS tokens are refused; its
 * SERVICE and SCIM tokens still work.
 *
 * <p>The decoded token is also added to the request attributes so it can be referenced by the
 * request if needed.
 */
public class AuthDecorator implements DecoratingHttpServiceFunction {

  private static final Logger LOGGER = LoggerFactory.getLogger(AuthDecorator.class);
  private final UserRepository userRepository;
  private final TokenRevocationRepository tokenRevocationRepository;
  private final SessionFactory sessionFactory;

  public static final String UC_TOKEN_KEY = "UC_TOKEN";

  private static final String BEARER_PREFIX = "Bearer ";

  private static final String EMAIL_CLAIM = "email";
  private static final String EMAIL_VERIFIED_CLAIM = "email_verified";

  /** The only paths that accept a SCIM token. */
  private static final String SCIM_PATH_PREFIX = "/api/1.0/unity-control/scim2/";

  private static final Set<HttpMethod> SAFE_METHODS =
      Set.of(HttpMethod.GET, HttpMethod.HEAD, HttpMethod.OPTIONS);

  public static final AttributeKey<DecodedJWT> DECODED_JWT_ATTR =
      AttributeKey.valueOf(DecodedJWT.class, "DECODED_JWT_ATTR");

  /** The email of the user an identity provider's token is linked to; its {@code sub} isn't one. */
  public static final AttributeKey<String> PRINCIPAL_EMAIL_ATTR =
      AttributeKey.valueOf(String.class, "PRINCIPAL_EMAIL_ATTR");

  private final JwksOperations jwksOperations;
  private final boolean isExternalAuthentication;
  private final boolean isAcceptingInternalTokens;
  // Empty in internal mode. The issuers without a * by issuer, the others with their pattern.
  private final Map<String, IdentityProvider> identityProvidersByIssuer;
  private final Map<IdentityProvider, WildcardAllowlist> identityProvidersByPattern;

  public AuthDecorator(
      SecurityContext securityContext,
      Repositories repositories,
      ServerProperties serverProperties) {
    this.jwksOperations =
        new JwksOperations(
            securityContext,
            serverProperties.getAllowedJwksUris(),
            serverProperties.getJwksCacheSize());
    this.userRepository = repositories.getUserRepository();
    this.tokenRevocationRepository = repositories.getTokenRevocationRepository();
    this.sessionFactory = repositories.getSessionFactory();
    this.isExternalAuthentication = serverProperties.isExternalAuthentication();
    this.isAcceptingInternalTokens = serverProperties.isAcceptingInternalTokens();
    List<IdentityProvider> identityProviders =
        isExternalAuthentication ? serverProperties.getIdentityProviders() : List.of();
    // A HashMap, so a token without an issuer finds none.
    this.identityProvidersByIssuer =
        identityProviders.stream()
            .filter(provider -> provider.issuer().indexOf('*') < 0)
            .collect(Collectors.toMap(IdentityProvider::issuer, Function.identity()));
    this.identityProvidersByPattern =
        identityProviders.stream()
            .filter(provider -> provider.issuer().indexOf('*') >= 0)
            .collect(
                Collectors.toMap(
                    Function.identity(),
                    provider -> WildcardAllowlist.forAllowedIssuers(provider.issuer())));
  }

  @Override
  public HttpResponse serve(HttpService delegate, ServiceRequestContext ctx, HttpRequest req)
      throws Exception {
    LOGGER.debug("AuthDecorator checking {}", req.path());

    String authorizationHeader = req.headers().get(HttpHeaderNames.AUTHORIZATION);
    String authorizationCookie =
        req.headers().cookies().stream()
            .filter(c -> c.name().equals(UC_TOKEN_KEY))
            .map(Cookie::value)
            .findFirst()
            .orElse(null);

    DecodedJWT decodedJWT =
        JWT.decode(
            getAccessTokenFromCookieOrAuthHeader(
                authorizationHeader, authorizationCookie, req.headers()));

    String issuer = decodedJWT.getIssuer();
    String keyId = decodedJWT.getKeyId();
    String alg = decodedJWT.getAlgorithm();

    LOGGER.debug("Validating access-token for issuer: {} and keyId: {}", issuer, keyId);

    IdentityProvider identityProvider = identityProviderOf(issuer);
    if (identityProvider != null) {
      decodedJWT = jwksOperations.verifierForIssuerAndKey(issuer, keyId, alg).verify(decodedJWT);
      User user = linkedUser(identityProvider, decodedJWT);
      ctx.setAttr(DECODED_JWT_ATTR, decodedJWT);
      ctx.setAttr(PRINCIPAL_EMAIL_ATTR, user.getEmail());
      return delegate.serve(ctx, req);
    }

    if (!INTERNAL.equals(issuer)) {
      throw new AuthorizationException(ErrorCode.PERMISSION_DENIED, "Invalid access token.");
    }

    // Internal tokens don't need audience validation
    JWTVerifier jwtVerifier = jwksOperations.verifierForIssuerAndKey(issuer, keyId, alg);
    DecodedJWT verifiedJWT = jwtVerifier.verify(decodedJWT);
    JwtTokenType type = validateTypeAndExpiry(verifiedJWT);
    // In external mode people and machines send their IdP's tokens; only the bootstrap admin's
    // SERVICE token and IdP principals' SCIM tokens come from this server.
    if (isExternalAuthentication && !isAcceptingInternalTokens && type == JwtTokenType.ACCESS) {
      throw new AuthorizationException(
          ErrorCode.UNAUTHENTICATED,
          "Access tokens from this server are not accepted in external authentication mode; send"
              + " the identity provider's access token.");
    }
    boolean isScimToken = type == JwtTokenType.SCIM;
    if (isScimToken && !ctx.path().startsWith(SCIM_PATH_PREFIX)) {
      throw new AuthorizationException(
          ErrorCode.PERMISSION_DENIED,
          "A SCIM token is accepted only under " + SCIM_PATH_PREFIX + ".");
    }

    String subject = verifiedJWT.getSubject();
    UUID jti = parseJti(verifiedJWT);

    // A SCIM token names its principal by the user's id, other tokens by email.
    UserDAO userDAO = findUserUnlessRevoked(jti, subject, isScimToken);
    // The token may have expired, and its revocation row been purged, during the lookup above, so
    // check the expiry again. A purged row has expired, so this rejects it.
    jwtVerifier.verify(verifiedJWT);
    if (userDAO == null
        || userDAO.toUser().getState() != User.StateEnum.ENABLED
        // Only a SCIM token acts as an IdP principal, and a SCIM token only as one.
        || isScimToken != (userDAO.getIdpName() != null)) {
      throw new AuthorizationException(ErrorCode.PERMISSION_DENIED, "User not allowed: " + subject);
    }

    LOGGER.debug("Access allowed for subject: {}", subject);

    ctx.setAttr(DECODED_JWT_ATTR, verifiedJWT);

    return delegate.serve(ctx, req);
  }

  /**
   * Returns the block whose issuer is {@code issuer}, else the one whose issuer pattern matches it,
   * or null if there is none.
   *
   * @throws AuthorizationException if more than one pattern matches
   */
  private IdentityProvider identityProviderOf(String issuer) {
    IdentityProvider exact = identityProvidersByIssuer.get(issuer);
    if (exact != null || issuer == null) {
      return exact;
    }
    List<IdentityProvider> matching =
        identityProvidersByPattern.entrySet().stream()
            .filter(entry -> entry.getValue().isAllowed(issuer))
            .map(Map.Entry::getKey)
            .toList();
    if (matching.size() > 1) {
      throw new AuthorizationException(
          ErrorCode.UNAUTHENTICATED,
          "Access token's issuer matches more than one identity provider.");
    }
    return matching.isEmpty() ? null : matching.get(0);
  }

  /**
   * Returns the enabled user linked to a verified token of {@code identityProvider}. The first call
   * links the row with the token's {@code email}, or creates it if there is none; later calls use
   * the link only, whatever the token's email.
   */
  private User linkedUser(IdentityProvider identityProvider, DecodedJWT jwt) {
    if (jwt.getExpiresAt() == null) {
      throw new AuthorizationException(ErrorCode.UNAUTHENTICATED, "Access token has no expiry.");
    }
    String tokenType = identityProvider.tokenType();
    if (tokenType != null && !tokenType.equals(jwt.getType())) {
      throw new AuthorizationException(
          ErrorCode.UNAUTHENTICATED,
          String.format(
              "Access token type is %s, not %s",
              jwt.getType() == null ? "none" : jwt.getType(), tokenType));
    }
    // java-jwt returns null for a missing or empty aud.
    List<String> audience = jwt.getAudience();
    if (audience == null || !audience.contains(identityProvider.audience())) {
      throw new AuthorizationException(ErrorCode.UNAUTHENTICATED, "Invalid audience");
    }
    String requiredScope = identityProvider.requiredScope();
    if (requiredScope != null && !hasScope(jwt, requiredScope)) {
      throw new AuthorizationException(
          ErrorCode.UNAUTHENTICATED, "Access token lacks scope " + requiredScope);
    }
    SubjectClaim subjectClaim = identityProvider.subjectClaim();
    UserLink link = subjectClaim.linkOf(jwt.getIssuer(), jwt);
    if (link == null) {
      throw new AuthorizationException(
          ErrorCode.UNAUTHENTICATED,
          "Access token has no " + subjectClaim.claimNames() + " claim.");
    }
    User user = userRepository.findLinkedUser(link, jwt.getIssuedAtAsInstant());
    if (user == null) {
      user = linkOnFirstCall(identityProvider, jwt, link);
    }
    // An IdP principal acts only through its SCIM token, even if it was linked before it became
    // one.
    if (user.getState() != User.StateEnum.ENABLED || user.getIdpName() != null) {
      throw new AuthorizationException(
          ErrorCode.PERMISSION_DENIED, "User not allowed: " + user.getEmail());
    }
    return user;
  }

  /**
   * Links the enabled, unlinked row of a token that has no link yet: the row with the token's
   * {@code email}, or, for a machine's token with no email, the row whose external id is the link's
   * value. A concurrent first call may have linked the row first; then the link finds it.
   */
  private User linkOnFirstCall(IdentityProvider identityProvider, DecodedJWT jwt, UserLink link) {
    Instant issuedAt = jwt.getIssuedAtAsInstant();
    // A block with an issuer pattern covers many tenants, so it links only the users pinned to the
    // token's issuer.
    boolean requiresPin = identityProvider.isIssuerPattern();
    String email = jwt.getClaim(EMAIL_CLAIM).asString();
    if (email == null) {
      User machine =
          Optional.ofNullable(
                  userRepository.linkUserByExternalId(
                      identityProvider.name(), link.value(), link, issuedAt, requiresPin))
              .orElseGet(() -> userRepository.findLinkedUser(link, issuedAt));
      if (machine == null) {
        if (userRepository.isIssuedBeforeReactivationByExternalId(
            identityProvider.name(), link.value(), issuedAt)) {
          throw reactivatedSince();
        }
        if (requiresPin
            && userRepository.isNotPinnedToByExternalId(
                identityProvider.name(), link.value(), link.issuer())) {
          throw notPinned(link.value(), link.issuer());
        }
        throw new AuthorizationException(
            ErrorCode.UNAUTHENTICATED,
            "Access token has no email claim to link a user; add one in the identity provider.");
      }
      LOGGER.debug(
          "Linked machine {} to identity provider {}", link.value(), identityProvider.name());
      return machine;
    }
    // Only the first link reads it; an IdP that omits the claim still links.
    Claim emailVerified = jwt.getClaim(EMAIL_VERIFIED_CLAIM);
    if (!emailVerified.isMissing()
        && !Boolean.TRUE.equals(emailVerified.asBoolean())
        && !"true".equals(emailVerified.asString())) {
      throw new AuthorizationException(
          ErrorCode.UNAUTHENTICATED,
          "Access token's email is not verified; verify it in the identity provider.");
    }
    // Link the row with this email, or create it, owned by this IdP, if there is none; a pattern
    // block creates none, since it covers many tenants and links only pinned users. A concurrent
    // first call may have linked or created the row first; then the link finds it.
    String idpName = identityProvider.name();
    User user =
        Optional.ofNullable(userRepository.linkUser(idpName, email, link, issuedAt, requiresPin))
            .or(
                () ->
                    requiresPin
                        ? Optional.empty()
                        : Optional.ofNullable(
                            userRepository.createLinkedUser(idpName, email, link)))
            .orElseGet(() -> userRepository.findLinkedUser(link, issuedAt));
    if (user == null) {
      if (userRepository.isIssuedBeforeReactivation(idpName, email, issuedAt)) {
        throw reactivatedSince();
      }
      if (requiresPin
          && (!userRepository.hasUserWithEmail(email)
              || userRepository.isNotPinnedTo(idpName, email, link.issuer()))) {
        throw notPinned(email, link.issuer());
      }
      throw new AuthorizationException(ErrorCode.PERMISSION_DENIED, "User not allowed: " + email);
    }
    LOGGER.debug("Linked user {} to identity provider {}", email, identityProvider.name());
    return user;
  }

  private static AuthorizationException notPinned(String user, String issuer) {
    return new AuthorizationException(
        ErrorCode.PERMISSION_DENIED,
        String.format("User %s isn't pinned to issuer %s", user, issuer));
  }

  private static AuthorizationException reactivatedSince() {
    return new AuthorizationException(
        ErrorCode.UNAUTHENTICATED,
        "Access token was issued before this user was reactivated; get a new token.");
  }

  /**
   * Whether {@code scope} is in {@code scp} (an array or a space-separated string), in {@code
   * scope} (a space-separated string) or in {@code roles} (an array, where Entra puts application
   * permissions).
   */
  private static boolean hasScope(DecodedJWT jwt, String scope) {
    List<String> scp = jwt.getClaim("scp").asList(String.class);
    List<String> roles = jwt.getClaim("roles").asList(String.class);
    return (scp != null ? scp : spaceSeparated(jwt.getClaim("scp"))).contains(scope)
        || spaceSeparated(jwt.getClaim("scope")).contains(scope)
        || (roles != null && roles.contains(scope));
  }

  private static List<String> spaceSeparated(Claim claim) {
    String value = claim.asString();
    return value == null ? List.of() : List.of(value.split("\\s+"));
  }

  /**
   * Checks token revocation and looks up the user in one transaction. This runs on every
   * authenticated request, so sharing one session keeps the auth path to a single connection
   * checkout.
   *
   * @param jti the token's JWT ID
   * @param subject the token's subject: the user's email, or for a SCIM token the user's id
   * @param isScimToken whether {@code subject} is a user id
   * @return the user, or {@code null} if there is none
   * @throws AuthorizationException with {@code UNAUTHENTICATED} if the token has been revoked
   * @throws BaseException if the database fails, without the database's message, which the error
   *     handler logs with the cause
   */
  private UserDAO findUserUnlessRevoked(UUID jti, String subject, boolean isScimToken) {
    try {
      return TransactionManager.executeWithTransaction(
          sessionFactory,
          session -> {
            if (tokenRevocationRepository.isRevoked(session, jti)) {
              throw new AuthorizationException(
                  ErrorCode.UNAUTHENTICATED, "Access token has been revoked.");
            }
            return isScimToken
                ? userRepository.getUserById(session, subject)
                : userRepository.getUserByEmail(session, subject);
          },
          "Failed to authorize request",
          /* readOnly= */ true);
    } catch (AuthorizationException e) {
      throw e;
    } catch (BaseException e) {
      throw TokenRevocationRepository.withoutDatabaseMessage(e, "Failed to authorize request");
    }
  }

  /**
   * Returns the token's jti as a UUID. Tokens this server issues always carry a UUID jti, so a
   * missing or malformed one means the token is not one we issued.
   *
   * @param verifiedJWT a token whose signature has already been verified
   * @return the token's jti
   * @throws AuthorizationException with {@code UNAUTHENTICATED} if the jti is missing or not a UUID
   */
  static UUID parseJti(DecodedJWT verifiedJWT) {
    String jti = verifiedJWT.getId();
    if (jti != null) {
      try {
        return UUID.fromString(jti);
      } catch (IllegalArgumentException e) {
        LOGGER.debug("Access token has a non-UUID jti: {}", jti);
      }
    }
    throw new AuthorizationException(ErrorCode.UNAUTHENTICATED, "Invalid access token.");
  }

  /**
   * Rejects a token this server issued that has no known type, or a token other than a SERVICE
   * token with no expiry. Token exchange applies the same rule to internal subject tokens.
   *
   * @param jwt a token whose signature has already been verified
   * @return the token's type
   * @throws AuthorizationException with {@code UNAUTHENTICATED} if the type or expiry is not valid
   */
  static JwtTokenType validateTypeAndExpiry(DecodedJWT jwt) {
    JwtTokenType type =
        EnumUtils.getEnum(JwtTokenType.class, jwt.getClaim(JwtClaim.TOKEN_TYPE.key()).asString());
    if (type == null) {
      throw new AuthorizationException(
          ErrorCode.UNAUTHENTICATED,
          "Access token has a missing or unknown type. Get a new token from this server.");
    }
    if (type != JwtTokenType.SERVICE && jwt.getExpiresAt() == null) {
      throw new AuthorizationException(
          ErrorCode.UNAUTHENTICATED,
          "Access token has no expiry. Get a new token from this server.");
    }
    return type;
  }

  private String getAccessTokenFromCookieOrAuthHeader(
      String authorizationHeader, String authorizationCookie, RequestHeaders headers) {
    if (authorizationHeader != null && authorizationHeader.startsWith(BEARER_PREFIX)) {
      return authorizationHeader.substring(BEARER_PREFIX.length());
    }
    if (authorizationCookie != null) {
      validateCsrfHeader(headers);
      return authorizationCookie;
    }
    throw new AuthorizationException(ErrorCode.UNAUTHENTICATED, "No authorization found.");
  }

  /** Requires a header that browsers cannot send across origins without CORS preflight approval. */
  static void validateCsrfHeader(RequestHeaders headers) {
    if (!SAFE_METHODS.contains(headers.method())
        && !"XMLHttpRequest".equals(headers.get(HttpHeaderNames.X_REQUESTED_WITH))) {
      throw new AuthorizationException(
          ErrorCode.PERMISSION_DENIED, "Cookie requests require X-Requested-With: XMLHttpRequest");
    }
  }
}
