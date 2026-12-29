package io.unitycatalog.server.service;

import static io.unitycatalog.server.security.SecurityContext.Issuers.INTERNAL;

import com.auth0.jwt.JWT;
import com.auth0.jwt.JWTVerifier;
import com.auth0.jwt.exceptions.JWTDecodeException;
import com.auth0.jwt.exceptions.JWTVerificationException;
import com.auth0.jwt.interfaces.DecodedJWT;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.common.AggregatedHttpRequest;
import com.linecorp.armeria.common.Cookie;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.QueryParams;
import com.linecorp.armeria.common.ResponseHeaders;
import com.linecorp.armeria.common.ResponseHeadersBuilder;
import com.linecorp.armeria.common.annotation.Nullable;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.ExceptionHandlerFunction;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Post;
import com.linecorp.armeria.server.annotation.RequestConverter;
import com.linecorp.armeria.server.annotation.RequestConverterFunction;
import io.unitycatalog.control.model.AccessTokenType;
import io.unitycatalog.control.model.GrantType;
import io.unitycatalog.control.model.OAuthTokenExchangeForm;
import io.unitycatalog.control.model.OAuthTokenExchangeInfo;
import io.unitycatalog.control.model.TokenEndpointExtensionType;
import io.unitycatalog.control.model.TokenType;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.exception.GlobalExceptionHandler;
import io.unitycatalog.server.exception.OAuthInvalidRequestException;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.TokenRevocationRepository;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.security.JwtClaim;
import io.unitycatalog.server.security.JwtTokenType;
import io.unitycatalog.server.security.SecurityContext;
import io.unitycatalog.server.utils.JwksOperations;
import io.unitycatalog.server.utils.ServerProperties;
import java.lang.reflect.ParameterizedType;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AuthService implements RegisteredService {

  private static final Logger LOGGER = LoggerFactory.getLogger(AuthService.class);
  private final TokenExchangeSubjectTokenHandler tokenExchangeSubjectTokenHandler;

  private final SecurityContext securityContext;
  private final JwksOperations jwksOperations;
  private final ServerProperties serverProperties;
  private final TokenRevocationRepository tokenRevocationRepository;
  private final UserRepository userRepository;

  private static final String EMPTY_RESPONSE = "{}";

  @Override
  public ExceptionHandlerFunction exceptionHandler() {
    return GlobalExceptionHandler.INSTANCE;
  }

  public AuthService(
      SecurityContext securityContext,
      ServerProperties serverProperties,
      Repositories repositories) {
    this.securityContext = securityContext;
    this.jwksOperations =
        new JwksOperations(securityContext, serverProperties.getAllowedJwksUris());
    this.serverProperties = serverProperties;
    this.userRepository = repositories.getUserRepository();
    this.tokenExchangeSubjectTokenHandler = new TokenExchangeSubjectTokenHandler(userRepository);
    this.tokenRevocationRepository = repositories.getTokenRevocationRepository();
  }

  /**
   * OAuth token exchange.
   *
   * <p>Performs an OAuth token exchange for an access-token. Specifically this endpoint accepts a
   * "token-exchange" grant type (urn:ietf:params:oauth:grant-type:token-exchange) and along with
   * either an identity-token (urn:ietf:params:oauth:token-type:id_token) or a access-token
   * (urn:ietf:params:oauth:token-type:access_token), validates the token signature using OIDC
   * discovery and JWKs, and then creates a new access-token.
   *
   * <ul>
   *   <li>grant_type: urn:ietf:params:oauth:grant-type:token-exchange
   *   <li>requested_token_type: urn:ietf:params:oauth:token-type:access_token or
   *       urn:ietf:params:oauth:token-type:id_token
   *   <li>subject_token_type: urn:ietf:params:oauth:token-type:access_token
   *   <li>subject_token: The incoming token (typically from an identity provider)
   *   <li>actor_token_type: Not supported
   *   <li>actor_token: Not supported
   *   <li>scope: Not supported
   * </ul>
   *
   * <p>The issuer of the incoming token must be in the configured allowlist
   * (server.allowed-issuers) and the token must contain a valid audience claim matching the
   * configured audiences (server.audiences). Audience entries support exact match or wildcard
   * patterns with {@code *} (same rules as server.allowed-issuers). A single value of {@code *}
   * disables audience validation. Both configurations are required when token exchange runs with
   * authorization enabled.
   *
   * <p>Audience validation uses {@code server.audiences} only and runs here with issuer and
   * signature checks; a matching {@code azp} or {@code client_id} does not skip the allowlist. Use
   * {@code *} to disable audience checks. Principal resolution is then delegated to {@link
   * TokenExchangeSubjectTokenHandler} on the already-validated token. {@code id_token} subjects
   * resolve only from {@code email} (or {@code sub}). For {@code access_token} subjects without an
   * {@code email} claim, {@code externalId} from {@code azp} or {@code client_id} is tried before
   * {@code sub}.
   *
   * @param ext Specifies whether the issued token should be set as a cookie.
   * @param form The OAuth 2.0 token exchange request form.
   * @param request The HTTP request, checked for CSRF protection when issuing a cookie.
   * @return The token exchange response
   */
  @Post("/tokens")
  @com.linecorp.armeria.server.annotation.Blocking
  public HttpResponse grantToken(
      @Param("ext") Optional<TokenEndpointExtensionType> ext,
      @RequestConverter(ToOAuthTokenExchangeFormConverter.class) OAuthTokenExchangeForm form,
      HttpRequest request) {
    // Not the whole form: it includes the subject token.
    LOGGER.debug(
        "Got token exchange: grant_type={}, requested_token_type={}, subject_token_type={}",
        form.getGrantType(),
        form.getRequestedTokenType(),
        form.getSubjectTokenType());

    boolean isCookie = ext.orElse(null) == TokenEndpointExtensionType.COOKIE;
    if (isCookie) {
      AuthDecorator.validateCsrfHeader(request.headers());
    }

    if (GrantType.TOKEN_EXCHANGE != form.getGrantType()) {
      throw new OAuthInvalidRequestException(
          ErrorCode.INVALID_ARGUMENT, "Unsupported grant type: " + form.getGrantType());
    }

    if (TokenType.ACCESS_TOKEN != form.getRequestedTokenType()) {
      throw new OAuthInvalidRequestException(
          ErrorCode.INVALID_ARGUMENT,
          "Unsupported requested token type: " + form.getRequestedTokenType());
    }

    if (form.getSubjectTokenType() == null) {
      throw new OAuthInvalidRequestException(
          ErrorCode.INVALID_ARGUMENT, "Subject token type is required but was not specified");
    }

    if (form.getActorTokenType() != null) {
      throw new OAuthInvalidRequestException(
          ErrorCode.INVALID_ARGUMENT, "Actor tokens not currently supported");
    }

    boolean authorizationEnabled = this.serverProperties.isAuthorizationEnabled();
    if (!authorizationEnabled) {
      throw new OAuthInvalidRequestException(
          ErrorCode.INVALID_ARGUMENT, "Authorization is disabled");
    }

    DecodedJWT decodedJWT;
    try {
      decodedJWT = JWT.decode(form.getSubjectToken());
    } catch (JWTDecodeException e) {
      // The exception message quotes the decoded part of the submitted token, so keep it out.
      LOGGER.error("Token rejected: malformed token");
      throw new OAuthInvalidRequestException(
          ErrorCode.UNAUTHENTICATED, "Invalid token: malformed JWT");
    }

    String issuer = decodedJWT.getIssuer();

    // Validate issuer is in allowlist BEFORE fetching JWKS
    if (!serverProperties.getIssuerAllowlist().isAllowed(issuer)) {
      LOGGER.error("Token rejected: invalid issuer '{}'", issuer);
      throw new OAuthInvalidRequestException(ErrorCode.UNAUTHENTICATED, "Invalid issuer");
    }

    String keyId = decodedJWT.getKeyId();
    String alg = decodedJWT.getAlgorithm();

    LOGGER.debug("Validating token for issuer: {} and keyId: {}", issuer, keyId);

    try {
      JWTVerifier jwtVerifier = jwksOperations.verifierForIssuerAndKey(issuer, keyId, alg);
      decodedJWT = jwtVerifier.verify(decodedJWT);
      // This endpoint is not behind the auth decorator, so check revocation here. Otherwise, when
      // the issuer allowlist includes the internal issuer, a logged-out access token could be
      // exchanged for a fresh one. Only this server's tokens carry the UUID jti it records; an
      // external token's jti is not checked.
      if (INTERNAL.equals(issuer)) {
        if (tokenRevocationRepository.isRevoked(AuthDecorator.parseJti(decodedJWT))) {
          throw new OAuthInvalidRequestException(
              ErrorCode.UNAUTHENTICATED, "Token has been revoked");
        }
        // The token may have expired, and its revocation row been purged, during the lookup above,
        // so check the expiry again. A purged row has expired, so this rejects it.
        jwtVerifier.verify(decodedJWT);
      }
    } catch (JWTVerificationException e) {
      LOGGER.error("Token rejected: verification failed", e);
      throw new OAuthInvalidRequestException(
          ErrorCode.UNAUTHENTICATED, "Token verification failed", e);
    }

    validateAudience(decodedJWT);

    User principal =
        tokenExchangeSubjectTokenHandler.resolvePrincipal(form.getSubjectTokenType(), decodedJWT);
    // As on API calls, a token issued for the email's earlier holder must not be exchanged for a
    // fresh one. It is checked once, against the user the fresh token is issued for.
    if (INTERNAL.equals(issuer)) {
      Optional<UserDAO> holder = userRepository.findUser(UUID.fromString(principal.getId()));
      if (holder.isEmpty() || AuthDecorator.isTokenForAnotherUser(decodedJWT, holder.get())) {
        throw new OAuthInvalidRequestException(
            ErrorCode.UNAUTHENTICATED,
            "Token was issued before its user was created or changed email");
      }
    }

    LOGGER.debug("Validated. Creating access token for principal {}.", principal.getEmail());

    Duration accessTokenTimeout = serverProperties.getAccessTokenTimeout();
    String accessToken =
        securityContext.createAccessToken(
            principal.getEmail(), UUID.fromString(principal.getId()), accessTokenTimeout);

    OAuthTokenExchangeInfo tokenExchangeInfo =
        new OAuthTokenExchangeInfo()
            .accessToken(accessToken)
            .issuedTokenType(TokenType.ACCESS_TOKEN)
            .tokenType(AccessTokenType.BEARER)
            .expiresIn(accessTokenTimeout.getSeconds());

    // Set token as cookie if ext param is set to cookie
    ResponseHeadersBuilder responseHeaders = ResponseHeaders.builder(HttpStatus.OK);
    if (isCookie) {
      Duration cookieTimeout = serverProperties.getEffectiveCookieTimeout();
      Cookie cookie = createCookie(AuthDecorator.UC_TOKEN_KEY, accessToken, "/", cookieTimeout);
      responseHeaders.add(HttpHeaderNames.SET_COOKIE, cookie.toSetCookieHeader());
    }

    return HttpResponse.ofJson(responseHeaders.build(), tokenExchangeInfo);
  }

  private void validateAudience(DecodedJWT decodedJWT) {
    List<String> audiences = serverProperties.getAudiences();

    if (audiences.isEmpty()) {
      LOGGER.error("No audiences configured");
      throw new OAuthInvalidRequestException(
          ErrorCode.INVALID_ARGUMENT,
          "No audiences configured. Set server.audiences in server.properties");
    }

    if (serverProperties.isAudienceValidationDisabled()) {
      return;
    }

    if (serverProperties.getAudienceAllowlist().isAnyAllowed(decodedJWT.getAudience())) {
      return;
    }

    LOGGER.error("Token rejected: audience {} not in allowlist", decodedJWT.getAudience());
    throw new OAuthInvalidRequestException(ErrorCode.UNAUTHENTICATED, "Invalid audience");
  }

  @Post("/logout")
  @AuthorizeExpression("#principal != null")
  public HttpResponse logout(ServiceRequestContext ctx, HttpRequest request) {
    // Revoke the presented access token so it cannot be reused after logout. The auth decorator has
    // already verified this token and stored the decoded form on the request context. Only ACCESS
    // tokens represent a login session; the server's SERVICE token (the admin bootstrap credential
    // in token.txt) is not a session and is shared across callers, so logout leaves it untouched.
    DecodedJWT decodedJWT = ctx.attr(AuthDecorator.DECODED_JWT_ATTR);
    if (decodedJWT != null
        && JwtTokenType.ACCESS
            .name()
            .equals(decodedJWT.getClaim(JwtClaim.TOKEN_TYPE.key()).asString())) {
      // Retain the denylist entry until the token would have expired anyway. A null exp means the
      // token never expires, so revoke it permanently (cleanup never removes a null-expiry row).
      tokenRevocationRepository.revoke(
          AuthDecorator.parseJti(decodedJWT), decodedJWT.getExpiresAt());
    }

    return request.headers().cookies().stream()
        .filter(c -> c.name().equals(AuthDecorator.UC_TOKEN_KEY))
        .findFirst()
        .map(
            authorizationCookie -> {
              Cookie expiredCookie = createCookie(AuthDecorator.UC_TOKEN_KEY, "", "/", "PT0S");
              ResponseHeaders headers =
                  ResponseHeaders.builder()
                      .status(HttpStatus.OK)
                      .add(HttpHeaderNames.SET_COOKIE, expiredCookie.toSetCookieHeader())
                      .contentType(MediaType.JSON)
                      .build();
              // Armeria requires a non-empty response payload, so an empty JSON is sent
              return HttpResponse.of(headers, HttpData.ofUtf8(EMPTY_RESPONSE));
            })
        .orElse(HttpResponse.of(HttpStatus.OK, MediaType.JSON, EMPTY_RESPONSE));
  }

  private Cookie createCookie(String key, String value, String path, Duration maxAge) {
    return Cookie.secureBuilder(key, value).path(path).maxAge(maxAge.getSeconds()).build();
  }

  private Cookie createCookie(String key, String value, String path, String maxAge) {
    return createCookie(key, value, path, Duration.parse(maxAge));
  }

  // NOTE:
  // When specifying `application/x-www-form-urlencoded` as the content type in the OpenAPI schema,
  // the OpenAPI Generator does not create request models from the schema.
  // Moreover, directly accessing parameters from the body without a model causes issues with
  // Armeria, particularly when the `ext` query parameter is included.
  //
  // To resolve this, instead of redefining a request model solely for Armeria's parameter
  // injection,
  // a `RequestConverterFunction` for `OAuthTokenExchangeRequest` is implemented here.
  // This approach ensures a single model is used across both the `controlApi` and `cli` projects,
  // preserving the principle of a single source of truth.
  //
  // SEE:
  // - https://armeria.dev/docs/server-annotated-service/#getting-a-query-parameter
  // - https://armeria.dev/docs/server-annotated-service/#injecting-a-parameter-as-an-enum-type
  private static class ToOAuthTokenExchangeFormConverter implements RequestConverterFunction {
    private static final ObjectMapper mapper = new ObjectMapper();

    @Override
    public Object convertRequest(
        ServiceRequestContext ctx,
        AggregatedHttpRequest request,
        Class<?> expectedResultType,
        @Nullable ParameterizedType expectedParameterizedResultType) {
      MediaType contentType = request.contentType();
      if (expectedResultType == OAuthTokenExchangeForm.class
          && contentType != null
          && contentType.belongsTo(MediaType.FORM_DATA)) {
        Map<String, String> form = new HashMap<>();
        for (Map.Entry<String, String> param :
            QueryParams.fromQueryString(
                request.content(contentType.charset(StandardCharsets.UTF_8)))) {
          // Neither the key nor the values: the caller chose the key, and the values include the
          // subject token.
          if (form.put(param.getKey(), param.getValue()) != null) {
            throw new OAuthInvalidRequestException(
                ErrorCode.INVALID_ARGUMENT, "Malformed request body: duplicate form parameter");
          }
        }
        try {
          return mapper.convertValue(form, OAuthTokenExchangeForm.class);
        } catch (IllegalArgumentException e) {
          // The message of the Jackson failure quotes the submitted value and model class names.
          throw new OAuthInvalidRequestException(
              ErrorCode.INVALID_ARGUMENT,
              "Malformed request body: not the structure this endpoint accepts");
        }
      }
      return RequestConverterFunction.fallthrough();
    }
  }
}
