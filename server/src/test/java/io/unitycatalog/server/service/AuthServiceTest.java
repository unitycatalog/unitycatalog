package io.unitycatalog.server.service;

import static io.unitycatalog.server.security.SecurityContext.Issuers.INTERNAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.auth0.jwt.interfaces.DecodedJWT;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.Cookie;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import com.linecorp.armeria.common.RequestHeadersBuilder;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.base.auth.BaseAuthCRUDTest;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.BaseExceptionHandler;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.security.AdminTokenCommand;
import io.unitycatalog.server.security.JwtClaim;
import io.unitycatalog.server.security.JwtTokenType;
import io.unitycatalog.server.utils.JwksOperations;
import io.unitycatalog.server.utils.Names;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class AuthServiceTest extends BaseAuthCRUDTest {

  private static final String LOGOUT_ENDPOINT = "/api/1.0/unity-control/auth/logout";
  private static final String TOKEN_ENDPOINT = "/api/1.0/unity-control/auth/tokens";
  private static final String CATALOGS_ENDPOINT = "/api/2.1/unity-catalog/catalogs";
  private static final String ENABLED_USER_EMAIL = "test-user@example.com";
  private static final String EMPTY_RESPONSE = "{}";
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String OWNER_SCHEMA = "urn:unitycatalog:scim:schemas:extension:2.0:Owner";
  // Okta's SCIM 2.0 requests, from developer.okta.com/docs/api/openapi/okta-scim/guides/scim-20/.
  private static final String OKTA_CREATE_USER =
      """
      {"schemas":["urn:ietf:params:scim:schemas:core:2.0:User"],"userName":"test.user@okta.local",
      "name":{"givenName":"Test","familyName":"User"},
      "emails":[{"primary":true,"value":"test.user@okta.local","type":"work"}],
      "displayName":"Test User","locale":"en-US","externalId":"00ujl29u0le5T6Aj10h7","groups":[],
      "password":"1mz050nq","active":true}\
      """;
  private static final String OKTA_DEACTIVATE_USER =
      """
      {"schemas":["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
      "Operations":[{"op":"replace","value":{"active":false}}]}\
      """;

  private WebClient client;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    observabilityEnabled = true;
    // BaseServerTest turns stack traces on; use the default (off) to check none leak to callers.
    serverProperties.remove(Property.INCLUDE_STACK_TRACE_IN_ERROR.getKey());
    // Also accept this server's own tokens for exchange, so a test can check that a logged-out
    // token cannot be exchanged for a fresh one.
    serverProperties.setProperty(
        "server.allowed-issuers",
        serverProperties.getProperty("server.allowed-issuers") + "," + INTERNAL);
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    client = WebClient.builder(serverConfig.getServerUrl()).build();
  }

  @Test
  public void testLogout() throws Exception {
    // Logout with cookie should return status as 200 and empty ejson content
    RequestHeaders headersWithCookie = buildLogoutRequestHeader(true);

    AggregatedHttpResponse response = client.execute(headersWithCookie).aggregate().join();
    assertEquals(HttpStatus.OK, response.status());
    assertThat(response.contentUtf8()).isEqualTo(EMPTY_RESPONSE);
    TestUtils.assertHttpRequestMetric(
        serverConfig,
        observabilityServerConfig,
        "io.unitycatalog.server.service.AuthService",
        "logout",
        HttpStatus.OK.code(),
        1.0);

    // Logout without cookie should return 401 (no credentials provided)
    RequestHeaders headersWithoutCookie = buildLogoutRequestHeader(false);
    response = client.execute(headersWithoutCookie).aggregate().join();
    assertEquals(HttpStatus.UNAUTHORIZED, response.status());
  }

  @Test
  public void testCookieWritesRequireAjaxHeader() throws Exception {
    for (String requestedWith : List.of("", "fetch")) {
      RequestHeadersBuilder headers =
          RequestHeaders.builder(HttpMethod.POST, "/api/1.0/unity-control/scim2/Users")
              .add(HttpHeaderNames.COOKIE, "UC_TOKEN=" + securityContext.createServiceToken());
      if (!requestedWith.isEmpty()) {
        headers.add(HttpHeaderNames.X_REQUESTED_WITH, requestedWith);
      }
      AggregatedHttpResponse response = client.execute(headers.build()).aggregate().join();
      assertThat(response.status()).isEqualTo(HttpStatus.FORBIDDEN);
      JsonNode error = MAPPER.readTree(response.contentUtf8());
      assertThat(error.get("error_code").asText()).isEqualTo("PERMISSION_DENIED");
      assertThat(error.get("message").asText())
          .isEqualTo("Cookie requests require X-Requested-With: XMLHttpRequest");
      assertThat(response.headers().get(HttpHeaderNames.SET_COOKIE)).isNull();
    }

    RequestHeaders read =
        RequestHeaders.builder(HttpMethod.GET, "/api/1.0/unity-control/scim2/Me")
            .add(HttpHeaderNames.COOKIE, "UC_TOKEN=" + securityContext.createServiceToken())
            .build();
    assertThat(client.execute(read).aggregate().join().status()).isEqualTo(HttpStatus.OK);

    // An explicit bearer token takes precedence over cookies and needs no AJAX header.
    RequestHeaders bearer =
        RequestHeaders.builder(HttpMethod.POST, LOGOUT_ENDPOINT)
            .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + securityContext.createServiceToken())
            .add(HttpHeaderNames.COOKIE, "UC_TOKEN=invalid")
            .build();
    assertThat(client.execute(bearer).aggregate().join().status()).isEqualTo(HttpStatus.OK);

    RequestHeaders preflight =
        RequestHeaders.builder(HttpMethod.OPTIONS, LOGOUT_ENDPOINT)
            .add(HttpHeaderNames.ORIGIN, "https://other.example.com")
            .add(HttpHeaderNames.ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .add(HttpHeaderNames.ACCESS_CONTROL_REQUEST_HEADERS, "x-requested-with")
            .build();
    AggregatedHttpResponse response = client.execute(preflight).aggregate().join();
    assertThat(response.headers().get(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN)).isNull();
    assertThat(response.headers().get(HttpHeaderNames.ACCESS_CONTROL_ALLOW_CREDENTIALS)).isNull();
  }

  @Test
  public void testInvalidAccessTokenIsRejected() throws Exception {
    // A correctly signed access token is still rejected with 401 when it is expired, or when it
    // lacks the UUID jti that every token this server issues carries.
    Date inOneHour = Date.from(Instant.now().plus(Duration.ofHours(1)));
    String validJti = UUID.randomUUID().toString();
    List<String> tokens =
        List.of(
            signedAccessToken(
                "admin", Date.from(Instant.now().minus(Duration.ofHours(1))), validJti),
            signedAccessToken("admin", inOneHour, null),
            signedAccessToken("admin", inOneHour, "not-a-uuid"));
    for (String token : tokens) {
      assertThat(logout(token).status()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }
    TestUtils.assertHttpRequestMetric(
        serverConfig,
        observabilityServerConfig,
        "io.unitycatalog.server.service.AuthService",
        "logout",
        HttpStatus.UNAUTHORIZED.code(),
        3.0);
  }

  @Test
  public void testLogoutRevokesAccessTokenButNotServiceToken() throws IOException {
    // Logout (sent as a cookie) revokes the presented ACCESS token. Afterwards the token is
    // rejected both on an ordinary endpoint (sent as a bearer header) and by token exchange, which
    // is not behind the auth decorator and accepts this server's tokens (see setUpProperties).
    createEnabledUser(ENABLED_USER_EMAIL);
    String accessToken =
        signedAccessToken(
            ENABLED_USER_EMAIL,
            Date.from(Instant.now().plus(Duration.ofHours(1))),
            UUID.randomUUID().toString());
    assertThat(listCatalogs(accessToken).status()).as("list before").isEqualTo(HttpStatus.OK);
    assertThat(exchangeToken(accessToken).status()).as("exchange before").isEqualTo(HttpStatus.OK);
    assertThat(logout(accessToken).status()).as("logout").isEqualTo(HttpStatus.OK);
    assertThat(listCatalogs(accessToken).status())
        .as("list after")
        .isEqualTo(HttpStatus.UNAUTHORIZED);
    assertThat(exchangeToken(accessToken).status())
        .as("exchange after")
        .isEqualTo(HttpStatus.UNAUTHORIZED);

    // SERVICE tokens are long-lived machine credentials, not login sessions: logout must leave them
    // usable so it cannot brick the shipped admin credential.
    String serviceToken = securityContext.createServiceToken();
    assertThat(logout(serviceToken).status()).as("service logout").isEqualTo(HttpStatus.OK);
    assertThat(listCatalogs(serviceToken).status())
        .as("service list after")
        .isEqualTo(HttpStatus.OK);
  }

  @Test
  public void testTokenExchangeChecksTheJtiOfInternalTokensOnly() {
    // Only this server's tokens carry the UUID jti that logout records. An internal token without
    // one is rejected; an external identity provider's jti is never parsed, so a missing or opaque
    // one still exchanges.
    createEnabledUser(ENABLED_USER_EMAIL);
    Date inOneHour = Date.from(Instant.now().plus(Duration.ofHours(1)));
    for (String jti : Arrays.asList(null, "opaque-id")) {
      assertThat(exchangeToken(signedAccessToken(ENABLED_USER_EMAIL, inOneHour, jti)).status())
          .as("internal token, jti=" + jti)
          .isEqualTo(HttpStatus.UNAUTHORIZED);
      String externalToken =
          JWT.create()
              .withSubject(ENABLED_USER_EMAIL)
              .withIssuer(testIssuer)
              .withAudience(TEST_AUDIENCE)
              .withIssuedAt(new Date())
              .withKeyId(testIssuerKeyId)
              .withJWTId(jti)
              .sign(testIssuerAlgorithm);
      assertThat(exchangeToken(externalToken).status())
          .as("external token, jti=" + jti)
          .isEqualTo(HttpStatus.OK);
    }
  }

  @Test
  public void testTokenExchangeRejectsInternalTokenWithoutTypeOrExpiry() {
    // The auth decorator rejects an internal token with no type, or an ACCESS token with no
    // expiry. Token exchange accepts internal tokens too, so it must not trade them for a new one.
    createEnabledUser(ENABLED_USER_EMAIL);
    String untyped =
        JWT.create()
            .withSubject(ENABLED_USER_EMAIL)
            .withIssuer(INTERNAL)
            .withAudience(TEST_AUDIENCE)
            .withIssuedAt(new Date())
            .withExpiresAt(Date.from(Instant.now().plus(Duration.ofHours(1))))
            .withJWTId(UUID.randomUUID().toString())
            .sign(securityContext.getAlgorithm());
    String accessWithoutExpiry =
        JWT.create()
            .withSubject(ENABLED_USER_EMAIL)
            .withIssuer(INTERNAL)
            .withAudience(TEST_AUDIENCE)
            .withIssuedAt(new Date())
            .withJWTId(UUID.randomUUID().toString())
            .withClaim(JwtClaim.TOKEN_TYPE.key(), JwtTokenType.ACCESS.name())
            .sign(securityContext.getAlgorithm());
    assertThat(exchangeToken(untyped).status()).as("untyped").isEqualTo(HttpStatus.UNAUTHORIZED);
    assertThat(exchangeToken(accessWithoutExpiry).status())
        .as("access without expiry")
        .isEqualTo(HttpStatus.UNAUTHORIZED);
  }

  @Test
  public void testTokenVerificationFailureLeavesOutLibraryDetails() throws IOException {
    createEnabledUser(ENABLED_USER_EMAIL);
    String expired =
        signedAccessToken(
            ENABLED_USER_EMAIL,
            Date.from(Instant.now().minus(Duration.ofHours(1))),
            UUID.randomUUID().toString());
    String valid =
        signedAccessToken(
            ENABLED_USER_EMAIL,
            Date.from(Instant.now().plus(Duration.ofHours(1))),
            UUID.randomUUID().toString());
    String[] parts = valid.split("\\.");
    String badSignature = parts[0] + "." + parts[1] + "." + new StringBuilder(parts[2]).reverse();

    for (String token : Arrays.asList(expired, badSignature)) {
      AggregatedHttpResponse response = exchangeToken(token);

      assertThat(response.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
      assertThat(response.contentUtf8())
          .doesNotContain("expired on")
          .doesNotContain("SHA512withRSA");
      JsonNode body = MAPPER.readTree(response.contentUtf8());
      assertThat(body.get("error_code").asText()).isEqualTo("UNAUTHENTICATED");
      assertThat(body.get("message").asText()).isEqualTo("Token verification failed");
    }
  }

  @Test
  public void testRevocationDatabaseFailuresLeaveOutTheDatabaseMessage() throws IOException {
    createEnabledUser(ENABLED_USER_EMAIL);
    String accessToken =
        signedAccessToken(
            ENABLED_USER_EMAIL,
            Date.from(Instant.now().plus(Duration.ofHours(1))),
            UUID.randomUUID().toString());

    // Logout: the database rejects every revocation that has an expiry.
    runSql(
        "ALTER TABLE uc_token_revocations ADD CONSTRAINT logout_db_failure"
            + " CHECK (expires_at IS NULL)");
    try {
      assertServerErrorWithMessage(logout(accessToken), "Failed to revoke token");
    } finally {
      runSql("ALTER TABLE uc_token_revocations DROP CONSTRAINT logout_db_failure");
    }

    // Token exchange: the revocation table is gone, so the revocation check fails.
    runSql("ALTER TABLE uc_token_revocations RENAME TO uc_token_revocations_moved");
    try {
      assertServerErrorWithMessage(exchangeToken(accessToken), "Failed to check token revocation");
    } finally {
      runSql("ALTER TABLE uc_token_revocations_moved RENAME TO uc_token_revocations");
    }
  }

  /** The response is a 500 whose message is exactly {@code message}, without the database's. */
  private static void assertServerErrorWithMessage(AggregatedHttpResponse response, String message)
      throws IOException {
    assertThat(response.status()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
    JsonNode error = MAPPER.readTree(response.contentUtf8());
    assertThat(error.get("error_code").asText()).isEqualTo("INTERNAL");
    assertThat(error.get("message").asText()).isEqualTo(message);
    assertThat(error.has("stack_trace")).isFalse();
  }

  private AggregatedHttpResponse logout(String token) {
    return client.execute(buildLogoutRequestHeaderWithToken(token)).aggregate().join();
  }

  private AggregatedHttpResponse listCatalogs(String token) {
    RequestHeaders headers =
        RequestHeaders.builder()
            .method(HttpMethod.GET)
            .path(CATALOGS_ENDPOINT)
            .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + token)
            .build();
    return client.execute(headers).aggregate().join();
  }

  private RequestHeaders buildLogoutRequestHeader(boolean includeCookie) {
    RequestHeadersBuilder builder =
        RequestHeaders.builder()
            .method(HttpMethod.POST)
            .path(LOGOUT_ENDPOINT)
            .contentType(MediaType.JSON)
            .add(HttpHeaderNames.X_REQUESTED_WITH, "XMLHttpRequest");

    if (includeCookie) {
      builder.add(HttpHeaderNames.COOKIE, "UC_TOKEN=" + securityContext.createServiceToken());
    }

    return builder.build();
  }

  private RequestHeaders buildLogoutRequestHeaderWithToken(String token) {
    return RequestHeaders.builder()
        .method(HttpMethod.POST)
        .path(LOGOUT_ENDPOINT)
        .contentType(MediaType.JSON)
        .add(HttpHeaderNames.X_REQUESTED_WITH, "XMLHttpRequest")
        .add(HttpHeaderNames.COOKIE, "UC_TOKEN=" + token)
        .build();
  }

  /**
   * Creates an ACCESS token signed with this server's key. It carries the test audience so it can
   * also be used as a token-exchange subject.
   *
   * @param subject the {@code sub} claim
   * @param expiresAt the {@code exp} claim
   * @param jti the {@code jti} claim, or {@code null} to omit it
   * @return signed JWT string
   */
  private String signedAccessToken(String subject, Date expiresAt, String jti) {
    return JWT.create()
        .withSubject(subject)
        .withIssuer(INTERNAL)
        .withAudience(TEST_AUDIENCE)
        .withIssuedAt(new Date())
        .withExpiresAt(expiresAt)
        .withJWTId(jti)
        .withClaim(JwtClaim.TOKEN_TYPE.key(), JwtTokenType.ACCESS.name())
        .sign(securityContext.getAlgorithm());
  }

  /**
   * Creates a signed identity token.
   *
   * @param subject the principal asserted by the token (used as the {@code sub} claim)
   * @param issuer the token issuer
   * @param audience the token audience (may be null)
   * @param algorithm the signing algorithm
   * @param keyId the key ID for the JWT header
   * @return signed JWT string
   */
  private String createIdentityToken(
      String subject, String issuer, String audience, Algorithm algorithm, String keyId) {
    var builder =
        JWT.create()
            .withSubject(subject)
            .withIssuer(issuer)
            .withIssuedAt(new Date())
            .withKeyId(keyId)
            .withJWTId(UUID.randomUUID().toString());
    if (audience != null) {
      builder.withAudience(audience);
    }
    return builder.sign(algorithm);
  }

  private AggregatedHttpResponse exchangeToken(String identityToken) {
    return exchangeToken(
        identityToken,
        RequestHeaders.builder(HttpMethod.POST, TOKEN_ENDPOINT)
            .contentType(MediaType.FORM_DATA)
            .build());
  }

  private AggregatedHttpResponse exchangeToken(String identityToken, RequestHeaders headers) {
    String formBody =
        "grant_type=urn:ietf:params:oauth:grant-type:token-exchange"
            + "&requested_token_type=urn:ietf:params:oauth:token-type:access_token"
            + "&subject_token_type=urn:ietf:params:oauth:token-type:id_token"
            + "&subject_token="
            + identityToken;

    return client.execute(headers, HttpData.ofUtf8(formBody)).aggregate().join();
  }

  @Test
  public void testMalformedFormIsRejectedWithoutEchoingValues() throws Exception {
    String exchange =
        "grant_type=urn:ietf:params:oauth:grant-type:token-exchange"
            + "&requested_token_type=urn:ietf:params:oauth:token-type:access_token"
            + "&subject_token_type=urn:ietf:params:oauth:token-type:id_token";
    String structure = "Malformed request body: not the structure this endpoint accepts";
    // Each entry is a form body and the message the endpoint must answer with.
    Map<String, String> cases =
        Map.of(
            exchange + "&subject_token=LEAKME1&subject_token=LEAKME2",
            "Malformed request body: duplicate form parameter",
            "grant_type=LEAKME123",
            structure,
            exchange + "&subject_token=LEAKME1&unknown_field=LEAKME2",
            structure);

    RequestHeaders headers =
        RequestHeaders.builder(HttpMethod.POST, TOKEN_ENDPOINT)
            .contentType(MediaType.FORM_DATA)
            .build();
    for (Map.Entry<String, String> entry : cases.entrySet()) {
      AggregatedHttpResponse response =
          client.execute(headers, HttpData.ofUtf8(entry.getKey())).aggregate().join();

      assertThat(response.status()).as(entry.getKey()).isEqualTo(HttpStatus.BAD_REQUEST);
      JsonNode error = MAPPER.readTree(response.contentUtf8());
      assertThat(error.get("error_code").asText()).isEqualTo("INVALID_ARGUMENT");
      assertThat(error.get("message").asText()).isEqualTo(entry.getValue());
      assertThat(response.contentUtf8())
          .doesNotContain("LEAKME")
          .doesNotContainIgnoringCase("jackson")
          .doesNotContain("io.unitycatalog");
    }
  }

  @Test
  public void testUndecodableSubjectTokenIsNotEchoed() throws Exception {
    // Three parts, so it gets past the length check, but the first part is not JSON.
    String header =
        Base64.getUrlEncoder()
            .withoutPadding()
            .encodeToString("{\"x\":LEAKME123}".getBytes(StandardCharsets.UTF_8));

    AggregatedHttpResponse response = exchangeToken(header + ".e30.sig");

    assertThat(response.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
    JsonNode error = MAPPER.readTree(response.contentUtf8());
    assertThat(error.get("message").asText()).isEqualTo("Invalid token: malformed JWT");
    assertThat(response.contentUtf8()).doesNotContain("LEAKME123");
  }

  @Test
  public void testCookieLoginRequiresAjaxHeader() throws Exception {
    createEnabledUser(ENABLED_USER_EMAIL);
    String token =
        createIdentityToken(
            ENABLED_USER_EMAIL, testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId);
    RequestHeaders headers =
        RequestHeaders.builder(HttpMethod.POST, TOKEN_ENDPOINT + "?ext=cookie")
            .contentType(MediaType.FORM_DATA)
            .build();
    AggregatedHttpResponse rejected = exchangeToken(token, headers);
    assertThat(rejected.status()).isEqualTo(HttpStatus.FORBIDDEN);
    JsonNode error = MAPPER.readTree(rejected.contentUtf8());
    assertThat(error.get("error_code").asText()).isEqualTo("PERMISSION_DENIED");
    assertThat(error.get("message").asText())
        .isEqualTo("Cookie requests require X-Requested-With: XMLHttpRequest");
    assertThat(rejected.headers().get(HttpHeaderNames.SET_COOKIE)).isNull();

    AggregatedHttpResponse accepted =
        exchangeToken(
            token,
            headers.toBuilder().add(HttpHeaderNames.X_REQUESTED_WITH, "XMLHttpRequest").build());
    assertThat(accepted.status()).isEqualTo(HttpStatus.OK);
    Cookie cookie = Cookie.fromSetCookieHeader(accepted.headers().get(HttpHeaderNames.SET_COOKIE));
    assertThat(cookie.name()).isEqualTo("UC_TOKEN");
    assertThat(cookie.value())
        .isEqualTo(MAPPER.readTree(accepted.contentUtf8()).get("access_token").asText());
    assertThat(cookie.path()).isEqualTo("/");
    assertThat(cookie.maxAge()).isEqualTo(Duration.ofDays(1).getSeconds());
    assertThat(cookie.sameSite()).isEqualTo("Strict");
    assertThat(cookie.isSecure()).isTrue();
    assertThat(cookie.isHttpOnly()).isTrue();
  }

  /**
   * Also covers the token endpoint's interaction with the authorization gate: it is excluded from
   * the access decorators, so nothing sets a PayloadAuthorizer, and it binds its body with its own
   * {@code @RequestConverter} rather than the gate. Both together are why it still succeeds.
   */
  @Test
  public void testTokenExchangeWithCorrectIssuerAndAudience() throws IOException {
    createEnabledUser(ENABLED_USER_EMAIL);
    String token =
        createIdentityToken(
            ENABLED_USER_EMAIL, testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId);

    AggregatedHttpResponse response = exchangeToken(token);

    assertThat(response.status()).isEqualTo(HttpStatus.OK);

    JsonNode body = MAPPER.readTree(response.contentUtf8());
    assertThat(body.has("access_token")).isTrue();
    assertThat(body.get("access_token").asText()).isNotEmpty();
    assertThat(
            JWT.decode(body.get("access_token").asText())
                .getClaim(JwtClaim.SUBJECT.key())
                .asString())
        .isEqualTo(ENABLED_USER_EMAIL);
    assertThat(body.get("issued_token_type").asText())
        .isEqualTo("urn:ietf:params:oauth:token-type:access_token");
    assertThat(body.get("token_type").asText()).isEqualTo("Bearer");

    Duration expectedTtl = Duration.parse("PT24H");
    assertThat(body.get("expires_in").asLong()).isEqualTo(expectedTtl.getSeconds());

    DecodedJWT accessJwt = JWT.decode(body.get("access_token").asText());
    assertThat(accessJwt.getIssuedAt()).isNotNull();
    assertThat(accessJwt.getExpiresAt()).isNotNull();
    assertThat(accessJwt.getExpiresAt().toInstant())
        .isCloseTo(
            accessJwt.getIssuedAt().toInstant().plus(expectedTtl), within(2, ChronoUnit.SECONDS));
  }

  /**
   * Journey for the UC tokens the server accepts: a token from the exchange and the bootstrap
   * SERVICE token (no expiry) work; a token with a missing or unknown type, or an ACCESS token with
   * no expiry, gets 401; disabling the user refuses its still-valid token on the next request.
   */
  @Test
  public void testUcTokenChecksJourney() throws Exception {
    createEnabledUser(ENABLED_USER_EMAIL);
    String identityToken =
        createIdentityToken(
            ENABLED_USER_EMAIL, testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId);
    String accessToken =
        MAPPER.readTree(exchangeToken(identityToken).contentUtf8()).get("access_token").asText();
    assertThat(listCatalogs(accessToken).status()).isEqualTo(HttpStatus.OK);
    String serviceToken = securityContext.createServiceToken();
    assertThat(JWT.decode(serviceToken).getExpiresAt()).isNull();
    assertThat(listCatalogs(serviceToken).status()).isEqualTo(HttpStatus.OK);

    String typeMessage =
        "Access token has a missing or unknown type. Get a new token from this server.";
    Date expiresAt = Date.from(Instant.now().plus(Duration.ofMinutes(5)));
    Map<String, String> rejected =
        Map.of(
            ucSignedToken(null, expiresAt), typeMessage,
            ucSignedToken("BOGUS", expiresAt), typeMessage,
            ucSignedToken(JwtTokenType.ACCESS.name(), null),
                "Access token has no expiry. Get a new token from this server.");
    for (Map.Entry<String, String> entry : rejected.entrySet()) {
      AggregatedHttpResponse response = listCatalogs(entry.getKey());
      assertThat(response.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
      JsonNode error = MAPPER.readTree(response.contentUtf8());
      assertThat(error.get("error_code").asText()).isEqualTo("UNAUTHENTICATED");
      assertThat(error.get("message").asText()).isEqualTo(entry.getValue());
    }

    // The admin disables the user; the token it already holds is refused on the next request.
    JsonNode users = MAPPER.readTree(scim(HttpMethod.GET, "", null).contentUtf8());
    ObjectNode user = null;
    for (JsonNode resource : users.get("Resources")) {
      if (resource.get("emails").get(0).get("value").asText().equals(ENABLED_USER_EMAIL)) {
        user = (ObjectNode) resource;
      }
    }
    assertThat(user).isNotNull();
    user.put("active", false);
    String id = user.get("id").asText();
    assertThat(scim(HttpMethod.PUT, "/" + id, user.toString()).status()).isEqualTo(HttpStatus.OK);
    AggregatedHttpResponse refused = listCatalogs(accessToken);
    assertThat(refused.status()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(MAPPER.readTree(refused.contentUtf8()).get("message").asText())
        .isEqualTo("User not allowed: " + ENABLED_USER_EMAIL);
  }

  /**
   * An unknown key id is the caller's error: an exchanged IdP token gets 401, with no per-request
   * ERROR log and no WARN from the key lookup. It is sent twice so the path also hits the
   * rate-limited key refresh. A UC token's key id is ignored: the token is checked against the
   * server's own key.
   */
  @Test
  public void testUnknownSigningKeyIdIsUnauthenticated() throws Exception {
    createEnabledUser(ENABLED_USER_EMAIL);
    Logger logger = (Logger) LogManager.getLogger(BaseExceptionHandler.class);
    CapturingAppender appender = new CapturingAppender();
    appender.start();
    logger.addAppender(appender);
    Logger jwksLogger = (Logger) LogManager.getLogger(JwksOperations.class);
    Level previousJwksLevel = jwksLogger.getLevel();
    CapturingAppender jwksAppender = new CapturingAppender();
    jwksAppender.start();
    jwksLogger.addAppender(jwksAppender);
    Configurator.setLevel(jwksLogger.getName(), Level.DEBUG);
    try {
      for (int i = 0; i < 2; i++) {
        String identityToken =
            createIdentityToken(
                ENABLED_USER_EMAIL,
                testIssuer,
                TEST_AUDIENCE,
                testIssuerAlgorithm,
                "unknown-kid-" + i);
        AggregatedHttpResponse response = exchangeToken(identityToken);
        assertThat(response.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
        JsonNode error = MAPPER.readTree(response.contentUtf8());
        assertThat(error.get("error_code").asText()).isEqualTo("UNAUTHENTICATED");
        assertThat(error.get("message").asText()).isEqualTo("Unknown signing key");
      }
    } finally {
      logger.removeAppender(appender);
      appender.stop();
      jwksLogger.removeAppender(jwksAppender);
      Configurator.setLevel(jwksLogger.getName(), previousJwksLevel);
      jwksAppender.stop();
    }
    assertThat(appender.messages).doesNotContain("Request failed");
    assertThat(jwksAppender.messages).anyMatch(m -> m.startsWith("No usable signing key"));
    assertThat(jwksAppender.levels).allMatch(level -> level.isLessSpecificThan(Level.DEBUG));
  }

  /** A token signed with the server's key for the enabled user; null leaves the claim out. */
  private String ucSignedToken(String type, Date expiresAt) {
    var builder =
        JWT.create()
            .withIssuer(INTERNAL)
            .withExpiresAt(expiresAt)
            .withClaim(JwtClaim.SUBJECT.key(), ENABLED_USER_EMAIL);
    if (type != null) {
      builder.withClaim(JwtClaim.TOKEN_TYPE.key(), type);
    }
    return builder.sign(securityContext.getAlgorithm());
  }

  /**
   * Journey for an IdP's SCIM token: the admin creates the IdP principal, mints its token with
   * {@code bin/uc-admin-token}, and the IdP provisions a user with Okta's request. The token is
   * refused off the SCIM API, the principal can't sign in, and disabling it revokes the token.
   */
  @Test
  public void testIdpScimTokenJourney() throws Exception {
    // 1. The admin creates the IdP principal.
    AggregatedHttpResponse created =
        scim(
            HttpMethod.POST,
            "",
            "{\"displayName\":\"Okta"
                + " SCIM\",\"emails\":[{\"value\":\"okta-scim\",\"primary\":true}]}");
    assertThat(created.status()).isEqualTo(HttpStatus.CREATED);
    String principalId = MAPPER.readTree(created.contentUtf8()).get("id").asText();

    // 2. The admin mints its SCIM token, as bin/uc-admin-token does.
    String scimToken =
        AdminTokenCommand.createScimToken(
            new String[] {"--scim-principal", "okta-scim", "--idp", "okta", "--lifetime", "P90D"},
            securityContext.getAlgorithm(),
            new UserRepository(null, hibernateConfigurator.getSessionFactory()));
    DecodedJWT claims = JWT.decode(scimToken);
    assertThat(claims.getClaim(JwtClaim.TOKEN_TYPE.key()).asString()).isEqualTo("SCIM");
    assertThat(claims.getSubject()).isEqualTo(principalId);
    assertThat(claims.getClaim(JwtClaim.IDP.key()).asString()).isEqualTo("okta");
    assertThat(claims.getExpiresAt().toInstant())
        .isCloseTo(Instant.now().plus(Duration.ofDays(90)), within(1, ChronoUnit.MINUTES));

    // 3. Okta checks for the user, then creates it (Okta's SCIM 2.0 requests).
    AggregatedHttpResponse lookup =
        scimAs(
            scimToken,
            HttpMethod.GET,
            "?filter=userName%20eq%20%22test.user%40okta.local%22&startIndex=1&count=100",
            null);
    assertThat(lookup.status()).isEqualTo(HttpStatus.OK);
    assertThat(MAPPER.readTree(lookup.contentUtf8()).get("totalResults").asInt()).isZero();
    AggregatedHttpResponse oktaCreate = scimAs(scimToken, HttpMethod.POST, "", OKTA_CREATE_USER);
    assertThat(oktaCreate.status()).isEqualTo(HttpStatus.CREATED);
    assertThat(MAPPER.readTree(oktaCreate.contentUtf8()).get("emails").get(0).get("value").asText())
        .isEqualTo("test.user@okta.local");

    // 3b. With the SCIM token, not metastore OWNER, read the user, update it with Okta's PUT, then
    // deactivate it with Okta's PATCH and delete it (Okta itself never sends DELETE).
    String userId = MAPPER.readTree(oktaCreate.contentUtf8()).get("id").asText();
    assertThat(scimAs(scimToken, HttpMethod.GET, "/" + userId, null).status())
        .isEqualTo(HttpStatus.OK);
    AggregatedHttpResponse renamed =
        scimAs(
            scimToken,
            HttpMethod.PUT,
            "/" + userId,
            OKTA_CREATE_USER
                .replace("\"userName\"", "\"id\":\"" + userId + "\",\"userName\"")
                .replace("Test User", "Renamed User"));
    assertThat(renamed.status()).isEqualTo(HttpStatus.OK);
    assertThat(MAPPER.readTree(renamed.contentUtf8()).get("displayName").asText())
        .isEqualTo("Renamed User");
    assertThat(scimAs(scimToken, HttpMethod.PATCH, "/" + userId, OKTA_DEACTIVATE_USER).status())
        .isEqualTo(HttpStatus.OK);
    assertThat(scimAs(scimToken, HttpMethod.DELETE, "/" + userId, null).status())
        .isEqualTo(HttpStatus.OK);

    // 3c. The SCIM token reads the discovery documents Okta checks, which a plain user can't.
    createEnabledUser(ENABLED_USER_EMAIL);
    String plainUserToken =
        securityContext.createAccessToken(ENABLED_USER_EMAIL, Duration.ofDays(1));
    for (String path : List.of("/ServiceProviderConfig", "/ResourceTypes", "/Schemas")) {
      assertThat(discoveryAs(scimToken, path).status()).as(path).isEqualTo(HttpStatus.OK);
      assertThat(discoveryAs(plainUserToken, path).status())
          .as(path)
          .isEqualTo(HttpStatus.FORBIDDEN);
    }

    // 4. The token is refused off the SCIM API.
    AggregatedHttpResponse catalogs = listCatalogs(scimToken);
    assertThat(catalogs.status()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(MAPPER.readTree(catalogs.contentUtf8()).get("message").asText())
        .isEqualTo("A SCIM token is accepted only under /api/1.0/unity-control/scim2/.");

    // 5. The IdP principal can't sign in.
    assertExchangeRejectedAsInvalid(
        "email=okta-scim",
        createIdentityToken(
            "okta-scim", testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId));

    // 6. The admin disables the principal (Okta's deactivate request); its token stops working.
    assertThat(scim(HttpMethod.PATCH, "/" + principalId, OKTA_DEACTIVATE_USER).status())
        .isEqualTo(HttpStatus.OK);
    AggregatedHttpResponse disabled = scimAs(scimToken, HttpMethod.GET, "", null);
    assertThat(disabled.status()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(MAPPER.readTree(disabled.contentUtf8()).get("message").asText())
        .isEqualTo("User not allowed: " + principalId);
  }

  /** {@code bin/uc-admin-token} refuses SCIM options it can't mint a token from. */
  @Test
  public void testScimTokenMintRefusals() {
    UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
    String usage =
        "Usage: bin/uc-admin-token [--scim-principal <email> --idp <name> --lifetime <ISO-8601"
            + " duration>]";
    Map<List<String>, String> refusals =
        Map.of(
            List.of("--scim-principal", "okta-scim", "--idp", "okta"),
            "--lifetime is required with --scim-principal. " + usage,
            List.of("--scim-principal", "okta-scim", "--lifetime", "P90D"),
            "--idp is required with --scim-principal. " + usage,
            List.of("--idp", "okta", "--lifetime", "P90D"),
            "--scim-principal is required with --idp and --lifetime. " + usage,
            List.of("--scim-principal", "okta-scim", "--idp", "okta", "--lifetime", "90 days"),
            "--lifetime must be an ISO-8601 duration of at least 1 second, such as P90D: 90 days",
            List.of("--scim-principal", "okta-scim", "--idp", "okta", "--lifetime", "-P1D"),
            "--lifetime must be an ISO-8601 duration of at least 1 second, such as P90D: -P1D",
            List.of("--scim-principal", "okta-scim", "--idp"),
            "--idp needs a value. " + usage,
            List.of("--scim-principal", "okta-scim", "--idp", "a".repeat(256), "--lifetime", "P1D"),
            "--idp is too long: it is 256 characters, and the limit is 255.",
            List.of("--kid", "x"),
            "Unknown option: --kid. " + usage);
    refusals.forEach(
        (args, message) ->
            assertThatThrownBy(
                    () ->
                        AdminTokenCommand.createScimToken(
                            args.toArray(String[]::new), securityContext.getAlgorithm(), users))
                .as(String.join(" ", args))
                .isInstanceOf(RuntimeException.class)
                .hasMessage(message));

    // An IdP principal must be a user the admin owns, so that only the admin manages it.
    users.createUser(
        CreateUser.builder()
            .name("Okta user")
            .email("okta-owned@okta.local")
            .owner("okta")
            .build());
    assertThatThrownBy(
            () ->
                AdminTokenCommand.createScimToken(
                    new String[] {
                      "--scim-principal",
                      "okta-owned@okta.local",
                      "--idp",
                      "entra",
                      "--lifetime",
                      "P90D"
                    },
                    securityContext.getAlgorithm(),
                    users))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "okta-owned@okta.local is managed by identity provider okta; the SCIM principal must be"
                + " a user the admin owns");
    assertThat(users.getUserByEmail("okta-owned@okta.local").getIdpName()).isNull();

    // "admin" names the admin as a row owner, so it can't be an IdP.
    assertThatThrownBy(
            () ->
                AdminTokenCommand.createScimToken(
                    new String[] {
                      "--scim-principal", "entra-scim", "--idp", "admin", "--lifetime", "P90D"
                    },
                    securityContext.getAlgorithm(),
                    users))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "--idp can't be admin: that name is the owner of the admin's users and groups.");

    // The lifetime is checked before the user is marked: empty, zero, too short, or an expiry out
    // of range.
    createEnabledUser("okta-scim");
    Map.of(
            "",
            "--lifetime needs a value. " + usage,
            "PT0S",
            "--lifetime must be an ISO-8601 duration of at least 1 second, such as P90D: PT0S",
            "PT0.5S",
            "--lifetime must be an ISO-8601 duration of at least 1 second, such as P90D: PT0.5S",
            "PT9223372036854775807S",
            "--lifetime is too long: PT9223372036854775807S",
            "P200000000000D",
            "--lifetime is too long: P200000000000D")
        .forEach(
            (lifetime, message) ->
                assertThatThrownBy(
                        () ->
                            AdminTokenCommand.createScimToken(
                                new String[] {
                                  "--scim-principal",
                                  "okta-scim",
                                  "--idp",
                                  "okta",
                                  "--lifetime",
                                  lifetime
                                },
                                securityContext.getAlgorithm(),
                                users))
                    .as(lifetime)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message));
    assertThat(users.getUserByEmail("okta-scim").getIdpName()).isNull();
  }

  /**
   * A SCIM token can't PUT, PATCH or DELETE an IdP principal, its own or another IdP's, so one IdP
   * can't lock out or revive another; the admin still can. A principal the admin created is not
   * found for the token.
   */
  @Test
  public void testScimTokenCannotChangeIdpPrincipals() throws Exception {
    UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
    createEnabledUser("okta-scim");
    createEnabledUser("entra-scim");
    String okta = mintScimToken(users, "okta-scim", "okta");
    String entra = mintScimToken(users, "entra-scim", "entra");
    String oktaId = JWT.decode(okta).getSubject();
    String entraId = JWT.decode(entra).getSubject();
    String reactivate = OKTA_DEACTIVATE_USER.replace("false", "true");
    Map<String, String> principalIds = Map.of("okta-scim", oktaId, "entra-scim", entraId);
    // A refused DELETE must leave the target's grants as they are.
    for (String email : principalIds.keySet()) {
      assertThat(grantOnMetastore(email, HttpMethod.PATCH, grantBody(email)).status())
          .isEqualTo(HttpStatus.OK);
    }
    for (String token : List.of(okta, entra)) {
      for (Map.Entry<String, String> principal : principalIds.entrySet()) {
        String email = principal.getKey();
        String id = principal.getValue();
        for (AggregatedHttpResponse response : principalChanges(token, id, email)) {
          assertThat(response.status()).as(email).isEqualTo(HttpStatus.NOT_FOUND);
          assertThat(MAPPER.readTree(response.contentUtf8()).get("message").asText())
              .isEqualTo("User not found: " + id);
        }
      }
    }
    assertThat(users.getUserByEmail("entra-scim").getState()).isEqualTo(User.StateEnum.ENABLED);
    assertThat(users.getUserByEmail("okta-scim").getName()).isNotEqualTo("Renamed");
    for (String email : principalIds.keySet()) {
      assertThat(grantOnMetastore(email, HttpMethod.GET, null).contentUtf8())
          .as(email)
          .contains("CREATE SHARE");
    }

    // The admin disables Okta's principal; Entra's token can't revive it.
    assertThat(scim(HttpMethod.PATCH, "/" + oktaId, OKTA_DEACTIVATE_USER).status())
        .isEqualTo(HttpStatus.OK);
    assertThat(scimAs(entra, HttpMethod.PATCH, "/" + oktaId, reactivate).status())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(scimAs(okta, HttpMethod.GET, "", null).status()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(scimAs(entra, HttpMethod.GET, "", null).status()).isEqualTo(HttpStatus.OK);

    // The admin's DELETE clears the grants.
    assertThat(scim(HttpMethod.DELETE, "/" + oktaId, null).status()).isEqualTo(HttpStatus.OK);
    AggregatedHttpResponse grants = grantOnMetastore("okta-scim", HttpMethod.GET, null);
    assertThat(grants.status()).isEqualTo(HttpStatus.OK);
    assertThat(grants.contentUtf8()).doesNotContain("CREATE SHARE");
  }

  /**
   * A SCIM token can't deactivate or delete a user that becomes an IdP principal while the request
   * waits for the row lock: the principal check has to hold on the locked row.
   */
  @Test
  public void testScimTokenCannotChangeAUserMarkedConcurrently() throws Exception {
    UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
    createEnabledUser("okta-scim");
    String okta = mintScimToken(users, "okta-scim", "okta");
    for (HttpMethod method : List.of(HttpMethod.PATCH, HttpMethod.DELETE)) {
      String email = "entra-scim-" + Names.lower(method.name());
      // Okta's own user, so the request passes the owner check before it waits for the lock.
      assertThat(
              scimAs(
                      okta,
                      HttpMethod.POST,
                      "",
                      String.format(
                          "{\"displayName\":\"Entra\",\"emails\":[{\"value\":\"%s\","
                              + "\"primary\":true}]}",
                          email))
                  .status())
          .isEqualTo(HttpStatus.CREATED);
      String entraId = users.getUserByEmail(email).getId();
      String body = method == HttpMethod.PATCH ? OKTA_DEACTIVATE_USER : null;
      ExecutorService executor = Executors.newSingleThreadExecutor();
      AggregatedHttpResponse response;
      try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
        session.beginTransaction();
        session
            .createNativeMutationQuery(
                "UPDATE uc_users SET idp_name = 'entra' WHERE email = :email")
            .setParameter("email", email)
            .executeUpdate();
        Future<AggregatedHttpResponse> pending =
            executor.submit(() -> scimAs(okta, method, "/" + entraId, body));
        Thread.sleep(2000);
        session.getTransaction().commit();
        response = pending.get(30, TimeUnit.SECONDS);
      } finally {
        executor.shutdownNow();
      }
      assertThat(response.status()).as(method.name()).isEqualTo(HttpStatus.FORBIDDEN);
      assertThat(users.getUserByEmail(email).getIdpName()).isEqualTo("entra");
      assertThat(users.getUserByEmail(email).getState()).isEqualTo(User.StateEnum.ENABLED);
    }
  }

  /**
   * A SCIM token relinks only the users its IdP owns: it can change the external id that token
   * exchange resolves an OAuth client to, and the email, of its own user, but the admin's user is
   * not found for it, so it can't take that user over.
   */
  @Test
  public void testScimTokenRelinksOnlyItsOwnUsers() throws Exception {
    UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
    createEnabledUser("victim@example.com");
    String victimId = users.getUserByEmail("victim@example.com").getId();
    createEnabledUser("okta-scim");
    String okta = mintScimToken(users, "okta-scim", "okta");

    // Okta creates a user, then sends its full-object PUT with the same values: 200.
    AggregatedHttpResponse oktaCreate = scimAs(okta, HttpMethod.POST, "", OKTA_CREATE_USER);
    String oktaUserId = MAPPER.readTree(oktaCreate.contentUtf8()).get("id").asText();
    String oktaPut =
        OKTA_CREATE_USER.replace("\"userName\"", "\"id\":\"" + oktaUserId + "\",\"userName\"");
    assertThat(scimAs(okta, HttpMethod.PUT, "/" + oktaUserId, oktaPut).status())
        .isEqualTo(HttpStatus.OK);

    // Okta changes the external id, then the email, of its own user: 200.
    AggregatedHttpResponse relink =
        scimAs(
            okta,
            HttpMethod.PUT,
            "/" + oktaUserId,
            oktaPut.replace("00ujl29u0le5T6Aj10h7", "00ujl29u0le5T6Aj10h8"));
    assertThat(relink.status()).isEqualTo(HttpStatus.OK);
    assertThat(users.getUser(oktaUserId).getExternalId()).isEqualTo("00ujl29u0le5T6Aj10h8");
    assertThat(
            scimAs(
                    okta,
                    HttpMethod.PUT,
                    "/" + oktaUserId,
                    oktaPut.replace(
                        "\"value\":\"test.user@okta.local\"", "\"value\":\"renamed@okta.local\""))
                .status())
        .isEqualTo(HttpStatus.OK);
    // A PUT doesn't store a new email.
    // TODO(#2207): #2207 lets a PUT change the email; flip this assertion when it merges.
    assertThat(users.getUser(oktaUserId).getEmail()).isEqualTo("test.user@okta.local");

    // A PUT or a PATCH on the admin's user is not found for Okta, whatever the body.
    String put =
        "{\"schemas\":[\"urn:ietf:params:scim:schemas:core:2.0:User\"],\"id\":\""
            + victimId
            + "\",\"userName\":\"victim@example.com\",\"externalId\":\"attacker-client\","
            + "\"emails\":[{\"primary\":true,\"value\":\"victim@example.com\"}],"
            + "\"displayName\":\"Test User\",\"active\":true}";
    String patch =
        "{\"schemas\":[\"urn:ietf:params:scim:api:messages:2.0:PatchOp\"],\"Operations\":["
            + "{\"op\":\"replace\",\"value\":{\"externalId\":\"attacker-client\"}}]}";
    for (AggregatedHttpResponse response :
        List.of(
            scimAs(okta, HttpMethod.PUT, "/" + victimId, put),
            scimAs(okta, HttpMethod.PATCH, "/" + victimId, patch))) {
      assertThat(response.status()).isEqualTo(HttpStatus.NOT_FOUND);
      assertThat(MAPPER.readTree(response.contentUtf8()).get("message").asText())
          .isEqualTo("User not found: " + victimId);
    }
    User victim = users.getUser(victimId);
    assertThat(victim.getExternalId()).isNull();
    assertThat(victim.getEmail()).isEqualTo("victim@example.com");
  }

  /** A PUT that renames and deactivates the user, a deactivating PATCH, and a DELETE. */
  private List<AggregatedHttpResponse> principalChanges(String token, String id, String email) {
    String put =
        "{\"schemas\":[\"urn:ietf:params:scim:schemas:core:2.0:User\"],\"id\":\"%s\","
            + "\"userName\":\"%s\",\"emails\":[{\"primary\":true,\"value\":\"%s\"}],"
            + "\"displayName\":\"Renamed\",\"active\":false}";
    return List.of(
        scimAs(token, HttpMethod.PUT, "/" + id, String.format(put, id, email, email)),
        scimAs(token, HttpMethod.PATCH, "/" + id, OKTA_DEACTIVATE_USER),
        scimAs(token, HttpMethod.DELETE, "/" + id, null));
  }

  /**
   * Each IdP sees and changes only the users it created; the admin sees every user with its owner
   * and can't change an IdP's user. An email taken on the other side is a conflict.
   */
  @Test
  public void testScimUsersAreChangedOnlyByTheirOwner() throws Exception {
    UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
    createEnabledUser("okta-scim");
    createEnabledUser("entra-scim");
    String okta = mintScimToken(users, "okta-scim", "okta");
    String entra = mintScimToken(users, "entra-scim", "entra");
    createEnabledUser(ENABLED_USER_EMAIL);

    AggregatedHttpResponse created = scimAs(okta, HttpMethod.POST, "", OKTA_CREATE_USER);
    assertThat(created.status()).isEqualTo(HttpStatus.CREATED);
    JsonNode oktaUser = MAPPER.readTree(created.contentUtf8());
    String id = oktaUser.get("id").asText();
    assertThat(oktaUser.get(OWNER_SCHEMA).get("owner").asText()).isEqualTo("okta");

    // Okta sees only its user; Entra sees none; the admin sees all, with their owners.
    assertThat(userEmails(scimAs(okta, HttpMethod.GET, "", null)))
        .containsExactly("test.user@okta.local");
    assertThat(userEmails(scimAs(entra, HttpMethod.GET, "", null))).isEmpty();
    JsonNode adminList = MAPPER.readTree(scim(HttpMethod.GET, "", null).contentUtf8());
    Map<String, String> owners = new java.util.HashMap<>();
    adminList
        .get("Resources")
        .forEach(
            user ->
                owners.put(
                    user.get("userName").asText(), user.get(OWNER_SCHEMA).get("owner").asText()));
    assertThat(owners)
        .containsEntry("test.user@okta.local", "okta")
        .containsEntry(ENABLED_USER_EMAIL, "admin")
        .containsEntry("okta-scim", "admin");

    // Another IdP's user, or the admin's, is not found for an IdP.
    for (AggregatedHttpResponse response :
        List.of(
            scimAs(entra, HttpMethod.GET, "/" + id, null),
            scimAs(
                okta,
                HttpMethod.GET,
                "/" + users.getUserByEmail(ENABLED_USER_EMAIL).getId(),
                null))) {
      assertThat(response.status()).isEqualTo(HttpStatus.NOT_FOUND);
    }
    for (AggregatedHttpResponse response : principalChanges(entra, id, "test.user@okta.local")) {
      assertThat(response.status()).isEqualTo(HttpStatus.NOT_FOUND);
      assertThat(MAPPER.readTree(response.contentUtf8()).get("message").asText())
          .isEqualTo("User not found: " + id);
    }
    // The admin can't change Okta's user.
    for (AggregatedHttpResponse response :
        principalChanges(securityContext.createServiceToken(), id, "test.user@okta.local")) {
      assertThat(response.status()).isEqualTo(HttpStatus.FORBIDDEN);
      assertThat(MAPPER.readTree(response.contentUtf8()).get("message").asText())
          .isEqualTo("User test.user@okta.local is managed by identity provider okta");
    }
    User unchanged = users.getUserByEmail("test.user@okta.local");
    assertThat(unchanged.getState()).isEqualTo(User.StateEnum.ENABLED);
    assertThat(unchanged.getName()).isEqualTo("Test User");

    // Emails stay unique across the admin and every IdP.
    assertThat(
            scimAs(
                    okta,
                    HttpMethod.POST,
                    "",
                    OKTA_CREATE_USER
                        .replace("test.user@okta.local", ENABLED_USER_EMAIL)
                        .replace("00ujl29u0le5T6Aj10h7", "00ujl29u0le5T6Aj10h8"))
                .status())
        .isEqualTo(HttpStatus.CONFLICT);

    // A SCIM token that names no IdP, or "admin", is refused rather than taken for the admin.
    String principalId = JWT.decode(okta).getSubject();
    for (String idp : java.util.Arrays.asList(null, "admin")) {
      String token =
          JWT.create()
              .withIssuer(INTERNAL)
              .withExpiresAt(Date.from(Instant.now().plus(Duration.ofMinutes(5))))
              .withJWTId(UUID.randomUUID().toString())
              .withClaim(JwtClaim.TOKEN_TYPE.key(), JwtTokenType.SCIM.name())
              .withClaim(JwtClaim.SUBJECT.key(), principalId)
              .withClaim(JwtClaim.IDP.key(), idp)
              .sign(securityContext.getAlgorithm());
      for (AggregatedHttpResponse response :
          List.of(
              scimAs(token, HttpMethod.GET, "", null),
              scimAs(
                  token,
                  HttpMethod.POST,
                  "",
                  OKTA_CREATE_USER
                      .replace("test.user@okta.local", "no-idp@okta.local")
                      .replace("00ujl29u0le5T6Aj10h7", "00ujl29u0le5T6Aj10h9")))) {
        assertThat(response.status()).as(idp).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(MAPPER.readTree(response.contentUtf8()).get("message").asText())
            .isEqualTo("The SCIM token does not name a valid IdP.");
      }
    }
    assertThatThrownBy(() -> users.getUserByEmail("no-idp@okta.local"))
        .isInstanceOf(BaseException.class);
  }

  private static List<String> userEmails(AggregatedHttpResponse list) throws IOException {
    assertThat(list.status()).isEqualTo(HttpStatus.OK);
    List<String> emails = new java.util.ArrayList<>();
    JsonNode resources = MAPPER.readTree(list.contentUtf8()).get("Resources");
    if (resources != null) {
      resources.forEach(user -> emails.add(user.get("userName").asText()));
    }
    return emails;
  }

  /**
   * Journey for two IdPs, Okta and Entra, each with its own SCIM token: each provisions a user and
   * pushes a group, and sees only its own. The admin adds a member to Okta's group, and Okta's next
   * push keeps it. The admin can't change Okta's user, and a name the other IdP took is a conflict.
   * Okta's requests are from developer.okta.com/docs/api/openapi/okta-scim/guides/scim-20/.
   */
  @Test
  public void testTwoIdpOwnershipJourney() throws Exception {
    // 1. The admin creates each IdP's principal and mints its SCIM token.
    UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
    createEnabledUser("okta-scim");
    createEnabledUser("entra-scim");
    String okta = mintScimToken(users, "okta-scim", "okta");
    String entra = mintScimToken(users, "entra-scim", "entra");
    createEnabledUser(ENABLED_USER_EMAIL);
    String adminMemberId = users.getUserByEmail(ENABLED_USER_EMAIL).getId();

    // 2. Each IdP provisions its user.
    AggregatedHttpResponse lookup =
        scimAs(
            okta,
            HttpMethod.GET,
            "?filter=userName%20eq%20%22test.user%40okta.local%22&startIndex=1&count=100",
            null);
    assertThat(MAPPER.readTree(lookup.contentUtf8()).get("totalResults").asInt()).isZero();
    AggregatedHttpResponse oktaUser = scimAs(okta, HttpMethod.POST, "", OKTA_CREATE_USER);
    assertThat(oktaUser.status()).isEqualTo(HttpStatus.CREATED);
    String oktaUserId = MAPPER.readTree(oktaUser.contentUtf8()).get("id").asText();
    AggregatedHttpResponse entraUser =
        scimAs(
            entra,
            HttpMethod.POST,
            "",
            "{\"schemas\":[\"urn:ietf:params:scim:schemas:core:2.0:User\"],"
                + "\"userName\":\"entra.user@entra.local\",\"displayName\":\"Entra User\","
                + "\"emails\":[{\"primary\":true,\"value\":\"entra.user@entra.local\"}],"
                + "\"active\":true}");
    assertThat(entraUser.status()).isEqualTo(HttpStatus.CREATED);
    String entraUserId = MAPPER.readTree(entraUser.contentUtf8()).get("id").asText();

    // 3. Each IdP pushes a group: Okta creates it, then adds its user.
    AggregatedHttpResponse oktaGroup =
        groupsAs(
            okta,
            HttpMethod.POST,
            "",
            "{\"schemas\":[\"urn:ietf:params:scim:schemas:core:2.0:Group\"],"
                + "\"displayName\":\"Test SCIMv2\",\"members\":[]}");
    assertThat(oktaGroup.status()).isEqualTo(HttpStatus.CREATED);
    String groupId = MAPPER.readTree(oktaGroup.contentUtf8()).get("id").asText();
    assertThat(
            groupsAs(
                    okta,
                    HttpMethod.PATCH,
                    "/" + groupId,
                    "{\"schemas\":[\"urn:ietf:params:scim:api:messages:2.0:PatchOp\"],"
                        + "\"Operations\":[{\"op\":\"add\",\"path\":\"members\",\"value\":"
                        + "[{\"value\":\""
                        + oktaUserId
                        + "\",\"display\":\"test.user@okta.local\"}]}]}")
                .status())
        .isEqualTo(HttpStatus.OK);
    assertThat(
            groupsAs(
                    entra,
                    HttpMethod.POST,
                    "",
                    "{\"displayName\":\"Entra Group\",\"members\":[{\"value\":\""
                        + entraUserId
                        + "\"}]}")
                .status())
        .isEqualTo(HttpStatus.CREATED);

    // 4. Each IdP sees only its own users and groups.
    assertThat(userEmails(scimAs(okta, HttpMethod.GET, "", null)))
        .containsExactly("test.user@okta.local");
    assertThat(userEmails(scimAs(entra, HttpMethod.GET, "", null)))
        .containsExactly("entra.user@entra.local");
    assertThat(groupNames(groupsAs(okta, HttpMethod.GET, "", null))).containsExactly("Test SCIMv2");
    assertThat(groupNames(groupsAs(entra, HttpMethod.GET, "", null)))
        .containsExactly("Entra Group");
    assertThat(groupsAs(entra, HttpMethod.GET, "/" + groupId, null).status())
        .isEqualTo(HttpStatus.NOT_FOUND);

    // 5. The admin adds its own member to Okta's group.
    assertThat(
            groupsAs(
                    securityContext.createServiceToken(),
                    HttpMethod.PATCH,
                    "/" + groupId,
                    "{\"schemas\":[\"urn:ietf:params:scim:api:messages:2.0:PatchOp\"],"
                        + "\"Operations\":[{\"op\":\"add\",\"path\":\"members\",\"value\":"
                        + "[{\"value\":\""
                        + adminMemberId
                        + "\"}]}]}")
                .status())
        .isEqualTo(HttpStatus.OK);

    // 6. Okta pushes the group again, replacing its members (a custom app's PUT): the admin's
    // member stays, and Okta still sees only its own.
    assertThat(
            groupsAs(
                    okta,
                    HttpMethod.PUT,
                    "/" + groupId,
                    "{\"schemas\":[\"urn:ietf:params:scim:schemas:core:2.0:Group\"],\"id\":\""
                        + groupId
                        + "\",\"displayName\":\"Test SCIMv2\",\"members\":[{\"value\":\""
                        + oktaUserId
                        + "\",\"display\":\"test.user@okta.local\"}]}")
                .status())
        .isEqualTo(HttpStatus.OK);
    JsonNode adminView =
        MAPPER.readTree(
            groupsAs(securityContext.createServiceToken(), HttpMethod.GET, "/" + groupId, null)
                .contentUtf8());
    assertThat(memberValues(adminView.get("members")))
        .containsExactlyInAnyOrder(oktaUserId, adminMemberId);
    assertThat(adminView.get(OWNER_SCHEMA).get("owner").asText()).isEqualTo("okta");
    assertThat(memberValues(adminView.get(OWNER_SCHEMA).get("adminMembers")))
        .containsExactly(adminMemberId);
    assertThat(memberValues(adminView.get(OWNER_SCHEMA).get("idpMembers")))
        .containsExactly(oktaUserId);
    JsonNode oktaView =
        MAPPER.readTree(groupsAs(okta, HttpMethod.GET, "/" + groupId, null).contentUtf8());
    assertThat(memberValues(oktaView.get("members"))).containsExactly(oktaUserId);

    // 7. The admin can't change Okta's user.
    AggregatedHttpResponse adminPut =
        scim(
            HttpMethod.PUT,
            "/" + oktaUserId,
            OKTA_CREATE_USER
                .replace("\"userName\"", "\"id\":\"" + oktaUserId + "\",\"userName\"")
                .replace("Test User", "Renamed User"));
    assertThat(adminPut.status()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(MAPPER.readTree(adminPut.contentUtf8()).get("message").asText())
        .isEqualTo("User test.user@okta.local is managed by identity provider okta");

    // 8. A name the other IdP took is a conflict.
    assertThat(groupsAs(entra, HttpMethod.POST, "", "{\"displayName\":\"Test SCIMv2\"}").status())
        .isEqualTo(HttpStatus.CONFLICT);
    assertThat(scimAs(entra, HttpMethod.POST, "", OKTA_CREATE_USER).status())
        .isEqualTo(HttpStatus.CONFLICT);
  }

  private static List<String> groupNames(AggregatedHttpResponse list) throws IOException {
    assertThat(list.status()).isEqualTo(HttpStatus.OK);
    List<String> names = new java.util.ArrayList<>();
    JsonNode resources = MAPPER.readTree(list.contentUtf8()).get("Resources");
    if (resources != null) {
      resources.forEach(group -> names.add(group.get("displayName").asText()));
    }
    return names;
  }

  private static List<String> memberValues(JsonNode members) {
    List<String> values = new java.util.ArrayList<>();
    members.forEach(member -> values.add(member.get("value").asText()));
    return values;
  }

  /** Calls the SCIM groups endpoint with {@code token}. */
  private AggregatedHttpResponse groupsAs(
      String token, HttpMethod method, String path, String body) {
    return scimCall(token, method, "/api/1.0/unity-control/scim2/Groups" + path, body);
  }

  private String mintScimToken(UserRepository users, String email, String idp) {
    return AdminTokenCommand.createScimToken(
        new String[] {"--scim-principal", email, "--idp", idp, "--lifetime", "P1D"},
        securityContext.getAlgorithm(),
        users);
  }

  private static String grantBody(String email) {
    return "{\"changes\":[{\"principal\":\"" + email + "\",\"add\":[\"CREATE SHARE\"]}]}";
  }

  /** Reads or changes a principal's grants on the metastore as the admin. */
  private AggregatedHttpResponse grantOnMetastore(String email, HttpMethod method, String body) {
    RequestHeaders headers =
        RequestHeaders.builder(
                method,
                "/api/2.1/unity-catalog/permissions/metastore/metastore"
                    + (body == null ? "?principal=" + email : ""))
            .contentType(MediaType.JSON)
            .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + securityContext.createServiceToken())
            .build();
    return client
        .execute(headers, body == null ? HttpData.empty() : HttpData.ofUtf8(body))
        .aggregate()
        .join();
  }

  /** Calls the SCIM users endpoint as the admin. */
  private AggregatedHttpResponse scim(HttpMethod method, String path, String body) {
    return scimAs(securityContext.createServiceToken(), method, path, body);
  }

  /** Reads a SCIM discovery document with {@code token}. */
  private AggregatedHttpResponse discoveryAs(String token, String path) {
    return client
        .execute(
            RequestHeaders.builder(HttpMethod.GET, "/api/1.0/unity-control/scim2" + path)
                .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + token)
                .build())
        .aggregate()
        .join();
  }

  /** Calls the SCIM users endpoint with {@code token}, as Okta does. */
  private AggregatedHttpResponse scimAs(String token, HttpMethod method, String path, String body) {
    return scimCall(token, method, "/api/1.0/unity-control/scim2/Users" + path, body);
  }

  private AggregatedHttpResponse scimCall(
      String token, HttpMethod method, String path, String body) {
    RequestHeaders headers =
        RequestHeaders.builder(method, path)
            .contentType(MediaType.parse("application/scim+json"))
            .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + token)
            .build();
    return client
        .execute(headers, body == null ? HttpData.empty() : HttpData.ofUtf8(body))
        .aggregate()
        .join();
  }

  @Test
  public void testTokenExchangeDebugLogOmitsSubjectToken() {
    createEnabledUser(ENABLED_USER_EMAIL);
    String token =
        createIdentityToken(
            ENABLED_USER_EMAIL, testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId);
    Logger logger = (Logger) LogManager.getLogger(AuthService.class);
    Level previousLevel = logger.getLevel();
    CapturingAppender appender = new CapturingAppender();
    appender.start();
    logger.addAppender(appender);
    Configurator.setLevel(logger.getName(), Level.DEBUG);
    try {
      assertThat(exchangeToken(token).status()).isEqualTo(HttpStatus.OK);
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previousLevel);
      appender.stop();
    }
    assertThat(appender.messages)
        .contains(
            "Got token exchange: grant_type=urn:ietf:params:oauth:grant-type:token-exchange,"
                + " requested_token_type=urn:ietf:params:oauth:token-type:access_token,"
                + " subject_token_type=urn:ietf:params:oauth:token-type:id_token");
    assertThat(String.join("\n", appender.messages)).doesNotContain(token);
  }

  @Test
  public void testTokenExchangeWithCorrectIssuerAndWrongAudience() {
    String token =
        createIdentityToken(
            ENABLED_USER_EMAIL, testIssuer, "wrong-audience", testIssuerAlgorithm, testIssuerKeyId);

    AggregatedHttpResponse response = exchangeToken(token);

    // The JWT verifier rejects the audience claim → 401 Unauthorized
    assertThat(response.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
  }

  @Test
  public void testTokenExchangeWithWrongIssuerAndCorrectAudience() throws NoSuchAlgorithmException {
    // Generate a separate RSA keypair to simulate a foreign identity provider
    KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
    keyPairGenerator.initialize(2048);
    var foreignKeyPair = keyPairGenerator.generateKeyPair();
    Algorithm foreignAlgorithm =
        Algorithm.RSA512(
            (RSAPublicKey) foreignKeyPair.getPublic(), (RSAPrivateKey) foreignKeyPair.getPrivate());
    String foreignKeyId = UUID.randomUUID().toString();

    String token =
        createIdentityToken(
            ENABLED_USER_EMAIL,
            "https://evil-issuer.example.com",
            TEST_AUDIENCE,
            foreignAlgorithm,
            foreignKeyId);

    AggregatedHttpResponse response = exchangeToken(token);

    // The issuer is not in the allowlist → 403 Forbidden
    assertThat(response.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
  }

  @Test
  public void testTokenExchangeRejectsDisallowedPrincipals() throws Exception {
    // The reserved "admin" principal (the internal service-token, metastore-OWNER identity) must
    // never be exchangeable, including a case variant such as "ADMIN" that a case-insensitive
    // database collation would resolve back to the admin user; and a correctly-signed token for
    // any non-enabled user must fail closed. All return the same generic INVALID_ARGUMENT.
    for (String subject : List.of("admin", "ADMIN", "nobody@example.com")) {
      assertExchangeRejectedAsInvalid(
          "sub=" + subject,
          createIdentityToken(
              subject, testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId));
    }

    // The principal is taken from the "email" claim (falling back to "sub"), so an opaque subject
    // paired with email=admin must be rejected just like sub=admin.
    String emailAdminToken =
        JWT.create()
            .withSubject("opaque-subject-id")
            .withIssuer(testIssuer)
            .withAudience(TEST_AUDIENCE)
            .withIssuedAt(new Date())
            .withKeyId(testIssuerKeyId)
            .withJWTId(UUID.randomUUID().toString())
            .withClaim(JwtClaim.EMAIL.key(), "admin")
            .sign(testIssuerAlgorithm);
    assertExchangeRejectedAsInvalid("email=admin", emailAdminToken);
    TestUtils.assertHttpRequestMetric(
        serverConfig,
        observabilityServerConfig,
        "io.unitycatalog.server.service.AuthService",
        "grantToken",
        HttpStatus.BAD_REQUEST.code(),
        4.0);
  }

  private void assertExchangeRejectedAsInvalid(String description, String token)
      throws IOException {
    AggregatedHttpResponse response = exchangeToken(token);
    assertThat(response.status()).as(description).isEqualTo(HttpStatus.BAD_REQUEST);
    JsonNode error = MAPPER.readTree(response.contentUtf8());
    assertThat(error.get("error_code").asText()).as(description).isEqualTo("INVALID_ARGUMENT");
    assertThat(error.has("access_token")).as(description).isFalse();
    assertThat(error.has("stack_trace")).as(description).isFalse();
  }

  @Test
  public void testScimErrorsReturnTheirStatusAsValidJson() throws Exception {
    String scimUsersPath = "/api/1.0/unity-control/scim2/Users";
    String userJson =
        "{\"displayName\":\"test\",\"emails\":[{\"value\":\"scim-dup@test.com\",\"primary\":true}]}";
    RequestHeaders headers =
        RequestHeaders.builder()
            .method(HttpMethod.POST)
            .path(scimUsersPath)
            .contentType(MediaType.JSON)
            .add(HttpHeaderNames.X_REQUESTED_WITH, "XMLHttpRequest")
            .add(HttpHeaderNames.COOKIE, "UC_TOKEN=" + securityContext.createServiceToken())
            .build();

    // First create succeeds
    AggregatedHttpResponse first =
        client.execute(headers, HttpData.ofUtf8(userJson)).aggregate().join();
    assertThat(first.status().code()).isEqualTo(201);
    TestUtils.assertHttpRequestMetric(
        serverConfig,
        observabilityServerConfig,
        "io.unitycatalog.server.service.Scim2UserService",
        "createScimUser",
        HttpStatus.CREATED.code(),
        1.0);

    // Second create triggers Scim2RuntimeException wrapping ResourceConflictException
    AggregatedHttpResponse second =
        client.execute(headers, HttpData.ofUtf8(userJson)).aggregate().join();
    assertThat(second.status()).isEqualTo(HttpStatus.CONFLICT);
    TestUtils.assertHttpRequestMetric(
        serverConfig,
        observabilityServerConfig,
        "io.unitycatalog.server.service.Scim2UserService",
        "createScimUser",
        HttpStatus.CONFLICT.code(),
        1.0);

    // Verify the SCIM error response is a valid JSON object (not double-serialized)
    // with the expected SCIM error fields
    String body = second.contentUtf8();
    JsonNode json = MAPPER.readTree(body);
    assertThat(json.isObject()).as("Expected JSON object but got: " + body).isTrue();
    assertThat(json.has("schemas")).isTrue();
    assertThat(json.get("status").asText()).isEqualTo("409");
    assertThat(json.has("detail")).isTrue();
    assertThat(json.get("detail").asText()).contains("already exists");

    // A different SCIM error keeps its own status rather than collapsing to 409
    String noPrimaryEmailJson =
        "{\"displayName\":\"test\",\"emails\":[{\"value\":\"scim-np@test.com\",\"primary\":false}]}";
    AggregatedHttpResponse noPrimary =
        client.execute(headers, HttpData.ofUtf8(noPrimaryEmailJson)).aggregate().join();
    assertThat(noPrimary.status()).isEqualTo(HttpStatus.PRECONDITION_FAILED);
    assertThat(MAPPER.readTree(noPrimary.contentUtf8()).get("status").asText()).isEqualTo("412");
  }

  @Test
  public void testEmailsAreLowercaseWhateverTheCaseSent() throws Exception {
    String usersPath = "/api/1.0/unity-control/scim2/Users";
    RequestHeaders post = scimHeaders(HttpMethod.POST, usersPath);
    String mixed = "Mixed.Case@Test.com";
    AggregatedHttpResponse created =
        client.execute(post, HttpData.ofUtf8(scimUserJson(mixed))).aggregate().join();
    assertThat(created.status()).isEqualTo(HttpStatus.CREATED);
    assertThat(MAPPER.readTree(created.contentUtf8()).get("userName").asText())
        .isEqualTo("mixed.case@test.com");

    // The same address in another case is the same user.
    assertThat(
            client
                .execute(post, HttpData.ofUtf8(scimUserJson("MIXED.case@TEST.com")))
                .aggregate()
                .join()
                .status())
        .isEqualTo(HttpStatus.CONFLICT);

    // A filter finds the user whatever case it names, on userName and on emails.value.
    for (String filter :
        List.of(
            "userName eq \"" + mixed.toUpperCase() + "\"",
            "emails.value sw \"MIXED.\"",
            "emails[value eq \"" + mixed + "\"]",
            "urn:ietf:params:scim:schemas:core:2.0:User:userName eq \"" + mixed + "\"",
            "urn:ietf:params:scim:schemas:core:2.0:User:emails.value eq \"" + mixed + "\"")) {
      AggregatedHttpResponse listed =
          client
              .execute(
                  scimHeaders(
                      HttpMethod.GET,
                      usersPath + "?filter=" + URLEncoder.encode(filter, StandardCharsets.UTF_8)))
              .aggregate()
              .join();
      assertThat(listed.status()).as(filter).isEqualTo(HttpStatus.OK);
      assertThat(MAPPER.readTree(listed.contentUtf8()).get("totalResults").asInt())
          .as(filter)
          .isEqualTo(1);
    }

    createEnabledUser(ENABLED_USER_EMAIL);
    String accessToken =
        signedAccessToken(
            ENABLED_USER_EMAIL.toUpperCase(),
            Date.from(Instant.now().plus(Duration.ofHours(1))),
            UUID.randomUUID().toString());

    assertThat(listCatalogs(accessToken).status()).isEqualTo(HttpStatus.OK);
    // Token exchange resolves the user from the same subject.
    assertThat(exchangeToken(accessToken).status()).isEqualTo(HttpStatus.OK);

    String adminToken =
        signedAccessToken(
            "ADMIN",
            Date.from(Instant.now().plus(Duration.ofHours(1))),
            UUID.randomUUID().toString());
    // What the caller creates is attributed to the stored lower-case email, not the raw subject.
    AggregatedHttpResponse catalogCreated =
        client
            .execute(
                RequestHeaders.builder()
                    .method(HttpMethod.POST)
                    .path(CATALOGS_ENDPOINT)
                    .contentType(MediaType.JSON)
                    .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + adminToken)
                    .build(),
                HttpData.ofUtf8("{\"name\":\"mixed_case_caller\"}"))
            .aggregate()
            .join();
    assertThat(catalogCreated.status()).isEqualTo(HttpStatus.OK);
    JsonNode catalog = MAPPER.readTree(catalogCreated.contentUtf8());
    assertThat(catalog.get("owner").asText()).isEqualTo("admin");
    assertThat(catalog.get("created_by").asText()).isEqualTo("admin");
  }

  @Test
  public void testScimConcurrentDuplicateUsersAreConflicts() throws Exception {
    // The same address in different cases, sent together: the unique key decides the race, and the
    // loser gets the conflict that a sequential duplicate gets.
    assertOneOfConcurrentCreatesWins(
        i -> scimUserJson(i % 2 == 0 ? "Scim-Race@Test.com" : "scim-race@test.com"));

    // Different emails with one external id, sent together: the external id's key decides the race.
    assertOneOfConcurrentCreatesWins(
        i ->
            "{\"displayName\":\"test\",\"externalId\":\"race-external-id\",\"emails\":[{\"value\":"
                + "\"scim-ext-race-"
                + i
                + "@test.com\",\"primary\":true}]}");
  }

  /** Sends the SCIM creates of {@code body} together; exactly one wins and the others conflict. */
  private void assertOneOfConcurrentCreatesWins(java.util.function.IntFunction<String> body)
      throws Exception {
    RequestHeaders headers = scimHeaders(HttpMethod.POST, "/api/1.0/unity-control/scim2/Users");
    int requests = 16;
    ExecutorService executor = Executors.newFixedThreadPool(requests);
    try {
      CountDownLatch start = new CountDownLatch(1);
      List<Future<HttpStatus>> responses = new ArrayList<>();
      for (int i = 0; i < requests; i++) {
        String json = body.apply(i);
        responses.add(
            executor.submit(
                () -> {
                  start.await();
                  return client.execute(headers, HttpData.ofUtf8(json)).aggregate().join().status();
                }));
      }
      start.countDown();
      List<HttpStatus> statuses = new ArrayList<>();
      for (Future<HttpStatus> response : responses) {
        statuses.add(response.get());
      }

      assertThat(statuses).containsOnly(HttpStatus.CREATED, HttpStatus.CONFLICT);
      assertThat(statuses).filteredOn(HttpStatus.CREATED::equals).hasSize(1);
    } finally {
      executor.shutdownNow();
    }
  }

  private RequestHeaders scimHeaders(HttpMethod method, String path) {
    return RequestHeaders.builder()
        .method(method)
        .path(path)
        .contentType(MediaType.JSON)
        .add(HttpHeaderNames.X_REQUESTED_WITH, "XMLHttpRequest")
        .add(HttpHeaderNames.COOKIE, "UC_TOKEN=" + securityContext.createServiceToken())
        .build();
  }

  private static String scimUserJson(String email) {
    return "{\"displayName\":\"test\",\"emails\":[{\"value\":\"" + email + "\",\"primary\":true}]}";
  }

  @Test
  public void testScimCreateUserDatabaseFailureIsAServerError() throws Exception {
    // The database rejects inserting this one email, so the create fails inside its transaction.
    String failingEmail = "scim-db-failure@test.com";
    runSql(
        "ALTER TABLE uc_users ADD CONSTRAINT scim_db_failure CHECK (email <> '"
            + failingEmail
            + "')");
    try {
      RequestHeaders headers =
          RequestHeaders.builder()
              .method(HttpMethod.POST)
              .path("/api/1.0/unity-control/scim2/Users")
              .contentType(MediaType.JSON)
              .add(HttpHeaderNames.COOKIE, "UC_TOKEN=" + securityContext.createServiceToken())
              .add(HttpHeaderNames.X_REQUESTED_WITH, "XMLHttpRequest")
              .build();
      String userJson =
          "{\"displayName\":\"test\",\"emails\":[{\"value\":\""
              + failingEmail
              + "\",\"primary\":true}]}";

      AggregatedHttpResponse response =
          client.execute(headers, HttpData.ofUtf8(userJson)).aggregate().join();

      assertThat(response.status()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
      JsonNode json = MAPPER.readTree(response.contentUtf8());
      assertThat(json.get("status").asText()).isEqualTo("500");
      assertThat(json.get("detail").asText()).startsWith("Failed to create user");
    } finally {
      runSql("ALTER TABLE uc_users DROP CONSTRAINT scim_db_failure");
    }
  }

  private void runSql(String sql) {
    hibernateConfigurator
        .getSessionFactory()
        .inTransaction(session -> session.createNativeMutationQuery(sql).executeUpdate());
  }

  private static final class CapturingAppender extends AbstractAppender {

    private final List<String> messages = new CopyOnWriteArrayList<>();
    private final List<Level> levels = new CopyOnWriteArrayList<>();

    private CapturingAppender() {
      super(
          "AuthServiceTest",
          null,
          null,
          true,
          org.apache.logging.log4j.core.config.Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      messages.add(event.getMessage().getFormattedMessage());
      levels.add(event.getLevel());
    }
  }
}
