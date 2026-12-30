package io.unitycatalog.server.service;

import static io.unitycatalog.server.security.SecurityContext.Issuers.INTERNAL;
import static org.assertj.core.api.Assertions.assertThat;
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
import io.unitycatalog.server.base.auth.BaseAuthCRUDTest;
import io.unitycatalog.server.exception.BaseExceptionHandler;
import io.unitycatalog.server.security.JwtClaim;
import io.unitycatalog.server.security.JwtTokenType;
import io.unitycatalog.server.utils.JwksOperations;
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
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class AuthServiceTest extends BaseAuthCRUDTest {

  private static final String LOGOUT_ENDPOINT = "/api/1.0/unity-control/auth/logout";
  private static final String TOKEN_ENDPOINT = "/api/1.0/unity-control/auth/tokens";
  private static final String CATALOGS_ENDPOINT = "/api/2.1/unity-catalog/catalogs";
  private static final String ENABLED_USER_EMAIL = "test-user@example.com";
  private static final String EMPTY_RESPONSE = "{}";
  private static final ObjectMapper MAPPER = new ObjectMapper();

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

  /** Calls the SCIM users endpoint as the admin. */
  private AggregatedHttpResponse scim(HttpMethod method, String path, String body) {
    RequestHeaders headers =
        RequestHeaders.builder(method, "/api/1.0/unity-control/scim2/Users" + path)
            .contentType(MediaType.JSON)
            .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + securityContext.createServiceToken())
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
