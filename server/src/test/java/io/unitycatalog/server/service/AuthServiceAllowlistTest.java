package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.auth0.jwt.JWT;
import com.auth0.jwt.JWTCreator;
import com.auth0.jwt.algorithms.Algorithm;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.base.auth.BaseAuthCRUDTest;
import io.unitycatalog.server.base.auth.KeycloakIdentityProvider;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.model.UserLink;
import io.unitycatalog.server.security.AdminTokenCommand;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.WildcardAllowlist;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Integration tests for issuer/audience allowlist matching during token exchange. */
public class AuthServiceAllowlistTest {

  private static final String TOKEN_ENDPOINT = "/api/1.0/unity-control/auth/tokens";
  private static final String ENABLED_USER_EMAIL = "test-user@example.com";
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String NO_EMAIL =
      "Access token has no email claim to link a user; add one in the identity provider.";
  private static final String ISSUED_BEFORE_REACTIVATION =
      "Access token was issued before this user was reactivated; get a new token.";

  abstract static class TokenExchangeTestBase extends BaseAuthCRUDTest {

    protected WebClient client;

    @BeforeEach
    @Override
    public void setUp() {
      super.setUp();
      client = WebClient.builder(serverConfig.getServerUrl()).build();
      createEnabledUser(ENABLED_USER_EMAIL);
    }

    protected String createIdentityToken(
        String issuer, String audience, Algorithm algorithm, String keyId) {
      return createIdentityTokenForSubject(issuer, audience, ENABLED_USER_EMAIL, algorithm, keyId);
    }

    protected String createIdentityTokenForSubject(
        String issuer, String audience, String subject, Algorithm algorithm, String keyId) {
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

    protected AggregatedHttpResponse exchangeToken(String identityToken) {
      String formBody =
          "grant_type=urn:ietf:params:oauth:grant-type:token-exchange"
              + "&requested_token_type=urn:ietf:params:oauth:token-type:access_token"
              + "&subject_token_type=urn:ietf:params:oauth:token-type:id_token"
              + "&subject_token="
              + identityToken;

      RequestHeaders headers =
          RequestHeaders.builder()
              .method(HttpMethod.POST)
              .path(TOKEN_ENDPOINT)
              .contentType(MediaType.FORM_DATA)
              .build();

      return client.execute(headers, HttpData.ofUtf8(formBody)).aggregate().join();
    }
  }

  @Nested
  class WildcardIssuer extends TokenExchangeTestBase {

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty(
          ServerProperties.Property.ALLOWED_ISSUERS.getKey(), "http://localhost:*");
    }

    @Test
    public void testTokenExchange() throws IOException {
      AggregatedHttpResponse accepted =
          exchangeToken(
              createIdentityToken(testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId));
      assertThat(accepted.status()).isEqualTo(HttpStatus.OK);
      JsonNode body = MAPPER.readTree(accepted.contentUtf8());
      assertThat(body.has("access_token")).isTrue();

      AggregatedHttpResponse rejected =
          exchangeToken(
              createIdentityToken(
                  "https://evil.com", TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId));
      assertThat(rejected.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
      assertThat(rejected.contentUtf8()).contains("Invalid issuer");
    }
  }

  @Nested
  class AllowedCrossOriginJwks extends TokenExchangeTestBase {

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      testJwksUri = testJwksUri.replace("localhost", "127.0.0.1");
      serverProperties.setProperty(
          ServerProperties.Property.ALLOWED_JWKS_URIS.getKey(), testJwksUri);
    }

    @Test
    public void testTokenExchange() throws IOException {
      AggregatedHttpResponse response =
          exchangeToken(
              createIdentityToken(testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId));

      assertThat(response.status()).isEqualTo(HttpStatus.OK);
      assertThat(MAPPER.readTree(response.contentUtf8()).get("access_token").asText()).isNotEmpty();
    }
  }

  @Nested
  class RejectedCrossOriginJwks extends TokenExchangeTestBase {

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      testJwksUri = testJwksUri.replace("localhost", "127.0.0.1");
    }

    @Test
    public void testTokenExchange() throws IOException {
      AggregatedHttpResponse response =
          exchangeToken(
              createIdentityToken(testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId));

      assertThat(response.status()).isEqualTo(HttpStatus.CONFLICT);
      JsonNode body = MAPPER.readTree(response.contentUtf8());
      assertThat(body.get("error_code").asText()).isEqualTo("ABORTED");
      assertThat(body.get("message").asText()).isEqualTo("JWKS URI is not allowed");
    }
  }

  @Nested
  class WildcardAudiencePattern extends TokenExchangeTestBase {

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty(
          ServerProperties.Property.AUDIENCES.getKey(),
          "unity-catalog-local,https://*.dev.example.com");
    }

    @Test
    public void testTokenExchange() throws IOException {
      AggregatedHttpResponse exactAudience =
          exchangeToken(
              createIdentityToken(
                  testIssuer, "unity-catalog-local", testIssuerAlgorithm, testIssuerKeyId));
      assertThat(exactAudience.status()).isEqualTo(HttpStatus.OK);
      JsonNode exactBody = MAPPER.readTree(exactAudience.contentUtf8());
      assertThat(exactBody.has("access_token")).isTrue();

      AggregatedHttpResponse wildcardAudience =
          exchangeToken(
              createIdentityToken(
                  testIssuer, "https://dev.dev.example.com", testIssuerAlgorithm, testIssuerKeyId));
      assertThat(wildcardAudience.status()).isEqualTo(HttpStatus.OK);

      AggregatedHttpResponse rejected =
          exchangeToken(
              createIdentityToken(
                  testIssuer, "dynamic-oauth-client-uuid", testIssuerAlgorithm, testIssuerKeyId));
      assertThat(rejected.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
      assertThat(rejected.contentUtf8()).contains("Invalid audience");
    }
  }

  @Nested
  class WildcardAudienceDisabled extends TokenExchangeTestBase {

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty(ServerProperties.Property.AUDIENCES.getKey(), "*");
    }

    @Test
    public void testTokenExchange() throws IOException {
      AggregatedHttpResponse accepted =
          exchangeToken(
              createIdentityToken(
                  testIssuer, "dynamic-oauth-client-uuid", testIssuerAlgorithm, testIssuerKeyId));
      assertThat(accepted.status()).isEqualTo(HttpStatus.OK);
      JsonNode body = MAPPER.readTree(accepted.contentUtf8());
      assertThat(body.has("access_token")).isTrue();
      assertThat(body.get("access_token").asText()).isNotEmpty();

      AggregatedHttpResponse rejected =
          exchangeToken(
              createIdentityTokenForSubject(
                  testIssuer,
                  "any-audience",
                  "unknown-user@example.com",
                  testIssuerAlgorithm,
                  testIssuerKeyId));
      assertThat(rejected.status()).isEqualTo(HttpStatus.BAD_REQUEST);
      assertThat(rejected.contentUtf8()).contains("User not allowed");
    }
  }

  @Nested
  class MissingAllowedIssuers extends TokenExchangeTestBase {

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty(ServerProperties.Property.ALLOWED_ISSUERS.getKey(), "");
    }

    @Test
    public void testTokenExchangeRejectsMissingAllowedIssuers() {
      String token =
          createIdentityToken(testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId);

      AggregatedHttpResponse response = exchangeToken(token);

      assertThat(response.status()).isEqualTo(HttpStatus.BAD_REQUEST);
      assertThat(response.contentUtf8())
          .contains(
              "No "
                  + WildcardAllowlist.ALLOWED_ISSUERS_NAME
                  + " configured. Set "
                  + ServerProperties.Property.ALLOWED_ISSUERS.getKey()
                  + " in server.properties");
    }
  }

  @Nested
  class MissingAudiences extends TokenExchangeTestBase {

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty(ServerProperties.Property.AUDIENCES.getKey(), "");
    }

    @Test
    public void testTokenExchangeRejectsMissingAudiences() {
      String token =
          createIdentityToken(testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId);

      AggregatedHttpResponse response = exchangeToken(token);

      assertThat(response.status()).isEqualTo(HttpStatus.BAD_REQUEST);
      assertThat(response.contentUtf8())
          .contains(
              "No "
                  + WildcardAllowlist.AUDIENCES_NAME
                  + " configured. Set "
                  + ServerProperties.Property.AUDIENCES.getKey()
                  + " in server.properties");
    }
  }

  /**
   * {@code external} mode with the test IdP configured as {@code server.authentication.idp.test.*}
   * ({@link #subjectClaim()}). Tokens are signed with the test IdP's key, with claims as given.
   */
  abstract static class ExternalModeTestBase extends TokenExchangeTestBase {

    protected static final String CATALOGS = "/api/2.1/unity-catalog/catalogs";
    protected static final String SCIM_USERS = "/api/1.0/unity-control/scim2/Users";

    protected abstract String subjectClaim();

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty("server.authentication.type", "external");
      serverProperties.setProperty("server.authentication.idp.test.issuer", testIssuer);
      serverProperties.setProperty("server.authentication.idp.test.audience", TEST_AUDIENCE);
      serverProperties.setProperty("server.authentication.idp.test.subject-claim", subjectClaim());
    }

    /** A token from the test IdP with {@code claims}, its audience, and a 5 minute expiry. */
    protected String idpToken(Map<String, String> claims) {
      return idpToken(testIssuer, TEST_AUDIENCE, Instant.now().plusSeconds(300), claims);
    }

    protected String idpToken(
        String issuer, String audience, Instant expiresAt, Map<String, String> claims) {
      return idpToken(issuer, audience, expiresAt, Instant.now(), claims);
    }

    /** As above, issued at {@code issuedAt}, or with no {@code iat} when it is null. */
    protected String idpToken(
        String issuer,
        String audience,
        Instant expiresAt,
        Instant issuedAt,
        Map<String, String> claims) {
      var builder = JWT.create().withIssuer(issuer).withKeyId(testIssuerKeyId);
      if (issuedAt != null) {
        builder.withIssuedAt(issuedAt);
      }
      if (audience != null) {
        builder.withAudience(audience);
      }
      if (expiresAt != null) {
        builder.withExpiresAt(expiresAt);
      }
      claims.forEach(builder::withClaim);
      return builder.sign(testIssuerAlgorithm);
    }

    /**
     * A token for {@code person-1} from the test IdP's issuer and audience, valid for 5 minutes,
     * with {@code claims} applied last.
     */
    protected String person1Token(UnaryOperator<JWTCreator.Builder> claims) {
      return claims
          .apply(
              JWT.create()
                  .withIssuer(testIssuer)
                  .withKeyId(testIssuerKeyId)
                  .withAudience(TEST_AUDIENCE)
                  .withExpiresAt(Instant.now().plusSeconds(300))
                  .withClaim("sub", "person-1"))
          .sign(testIssuerAlgorithm);
    }

    protected AggregatedHttpResponse call(
        HttpMethod method, String path, String token, String body) {
      RequestHeaders headers =
          RequestHeaders.builder(method, path)
              .contentType(MediaType.JSON)
              .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + token)
              .build();
      return client
          .execute(headers, body == null ? HttpData.empty() : HttpData.ofUtf8(body))
          .aggregate()
          .join();
    }

    protected AggregatedHttpResponse listCatalogs(String token) {
      return call(HttpMethod.GET, CATALOGS, token, null);
    }

    /** Asserts the refusal's status, error code and message. */
    protected static void assertRefused(
        AggregatedHttpResponse response, HttpStatus status, String message) throws IOException {
      assertThat(response.status()).isEqualTo(status);
      JsonNode error = MAPPER.readTree(response.contentUtf8());
      assertThat(error.get("message").asText()).isEqualTo(message);
    }

    /** Asserts the status and the {@code detail} of a SCIM error. */
    protected static void assertScimRefused(
        AggregatedHttpResponse response, HttpStatus status, String detail) throws IOException {
      assertThat(response.status()).isEqualTo(status);
      assertThat(MAPPER.readTree(response.contentUtf8()).get("detail").asText()).isEqualTo(detail);
    }

    /** The admin sets {@code active} with Okta's PATCH request. */
    protected void setActive(String email, boolean active) {
      String admin = securityContext.createServiceToken();
      String id = userId(email);
      String patch =
          """
          {"schemas":["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
          "Operations":[{"op":"replace","value":{"active":%s}}]}\
          """
              .formatted(active);
      assertThat(call(HttpMethod.PATCH, SCIM_USERS + "/" + id, admin, patch).status())
          .isEqualTo(HttpStatus.OK);
    }

    protected static final String USER_SCHEMA = "urn:unitycatalog:scim:schemas:extension:2.0:User";

    /** Creates an enabled user pinned to {@code issuer} with SCIM, as {@code token}. */
    protected AggregatedHttpResponse createPinnedUser(
        String token, String email, String externalId, String issuer) {
      String body =
          """
          {"displayName":"Pinned","emails":[{"value":"%s","primary":true}],
          "externalId":%s,"%s":{"issuer":"%s"}}\
          """
              .formatted(
                  email,
                  externalId == null ? "null" : "\"" + externalId + "\"",
                  USER_SCHEMA,
                  issuer);
      return call(HttpMethod.POST, SCIM_USERS, token, body);
    }

    /** Sets (or, with a null {@code issuer}, removes) the pin of the user with SCIM's PATCH. */
    protected AggregatedHttpResponse patchPin(String token, String id, String issuer) {
      String operation =
          issuer == null
              ? "{\"op\":\"remove\",\"path\":\"" + USER_SCHEMA + ":issuer\"}"
              : "{\"op\":\"replace\",\"path\":\"%s:issuer\",\"value\":\"%s\"}"
                  .formatted(USER_SCHEMA, issuer);
      return patchOperations(token, id, operation);
    }

    /** Sends one SCIM PATCH with the given JSON operations. */
    protected AggregatedHttpResponse patchOperations(
        String token, String id, String... operations) {
      return call(
          HttpMethod.PATCH,
          SCIM_USERS + "/" + id,
          token,
          "{\"schemas\":[\"urn:ietf:params:scim:api:messages:2.0:PatchOp\"],\"Operations\":["
              + String.join(",", operations)
              + "]}");
    }

    @SneakyThrows
    protected String userId(String email) {
      AggregatedHttpResponse users =
          call(HttpMethod.GET, SCIM_USERS, securityContext.createServiceToken(), null);
      for (JsonNode user : MAPPER.readTree(users.contentUtf8()).get("Resources")) {
        if (user.get("emails").get(0).get("value").asText().equals(email)) {
          return user.get("id").asText();
        }
      }
      throw new IllegalStateException("No user " + email);
    }
  }

  /** IdP access tokens sent directly, with {@code sub} naming the principal (SUB). */
  @Nested
  class ExternalModeSub extends ExternalModeTestBase {

    @Override
    protected String subjectClaim() {
      return "SUB";
    }

    @Test
    public void testIdpTokensAcceptedDirectly() throws IOException {
      // The first call links the row with the token's email; later calls match the sub only.
      String first = idpToken(Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL));
      assertThat(listCatalogs(first).status()).isEqualTo(HttpStatus.OK);
      assertThat(listCatalogs(idpToken(Map.of("sub", "person-1"))).status())
          .isEqualTo(HttpStatus.OK);
      assertThat(
              listCatalogs(idpToken(Map.of("sub", "person-1", "email", "renamed@example.com")))
                  .status())
          .isEqualTo(HttpStatus.OK);
      // The principal is the linked user, not the token's sub.
      AggregatedHttpResponse me =
          call(HttpMethod.GET, "/api/1.0/unity-control/scim2/Me", first, null);
      assertThat(me.status()).isEqualTo(HttpStatus.OK);
      assertThat(MAPPER.readTree(me.contentUtf8()).get("emails").get(0).get("value").asText())
          .isEqualTo(ENABLED_USER_EMAIL);
      // A token's own "type" claim doesn't make it a SCIM token: SCIM needs metastore OWNER.
      assertRefused(
          call(
              HttpMethod.GET,
              SCIM_USERS,
              idpToken(Map.of("sub", "person-1", "type", "SCIM")),
              null),
          HttpStatus.FORBIDDEN,
          "Access denied.");

      Map<String, String> notAllowed =
          Map.of(
              // The row is linked to person-1 already.
              ENABLED_USER_EMAIL,
              "person-2",
              // The bootstrap admin is never linked.
              "admin",
              "person-admin");
      for (Map.Entry<String, String> entry : notAllowed.entrySet()) {
        assertRefused(
            listCatalogs(idpToken(Map.of("sub", entry.getValue(), "email", entry.getKey()))),
            HttpStatus.FORBIDDEN,
            "User not allowed: " + entry.getKey());
      }

      Map<String, String> unauthenticated =
          Map.of(
              idpToken(Map.of("sub", "person-3")),
              NO_EMAIL,
              idpToken(Map.of("email", ENABLED_USER_EMAIL)),
              "Access token has no sub claim.",
              idpToken(
                  testIssuer,
                  "other-audience",
                  Instant.now().plusSeconds(300),
                  Map.of("sub", "person-1")),
              "Invalid audience",
              idpToken(
                  testIssuer,
                  TEST_AUDIENCE,
                  Instant.now().minusSeconds(60),
                  Map.of("sub", "person-1")),
              "Invalid access token.",
              idpToken(testIssuer, TEST_AUDIENCE, null, Map.of("sub", "person-1")),
              "Access token has no expiry.",
              idpToken(testIssuer, null, Instant.now().plusSeconds(300), Map.of("sub", "person-1")),
              "Invalid audience",
              withoutAlgorithm(idpToken(Map.of("sub", "person-1"))),
              "Missing signing algorithm");
      for (Map.Entry<String, String> entry : unauthenticated.entrySet()) {
        assertRefused(listCatalogs(entry.getKey()), HttpStatus.UNAUTHORIZED, entry.getValue());
      }
      // An issuer that no block names, or none at all.
      for (String issuer : Arrays.asList("https://unknown.example.com", null)) {
        assertRefused(
            listCatalogs(
                idpToken(
                    issuer,
                    TEST_AUDIENCE,
                    Instant.now().plusSeconds(300),
                    Map.of("sub", "person-1"))),
            HttpStatus.FORBIDDEN,
            "Invalid access token.");
      }

      // An IdP clock up to 60 seconds ahead of the server's is accepted on iat and nbf; exp has
      // no leeway.
      Instant now = Instant.now();
      for (UnaryOperator<JWTCreator.Builder> claims :
          List.<UnaryOperator<JWTCreator.Builder>>of(
              b -> b.withIssuedAt(now.plusSeconds(30)),
              b -> b.withNotBefore(now.plusSeconds(55)))) {
        assertThat(listCatalogs(person1Token(claims)).status()).isEqualTo(HttpStatus.OK);
      }
      for (UnaryOperator<JWTCreator.Builder> claims :
          List.<UnaryOperator<JWTCreator.Builder>>of(
              b -> b.withIssuedAt(now.plusSeconds(75)),
              b -> b.withNotBefore(now.plusSeconds(75)),
              b -> b.withExpiresAt(now.minusSeconds(5)))) {
        assertRefused(
            listCatalogs(person1Token(claims)), HttpStatus.UNAUTHORIZED, "Invalid access token.");
      }

      // A disabled user's token is refused on the next call.
      setActive(ENABLED_USER_EMAIL, false);
      assertRefused(
          listCatalogs(first), HttpStatus.FORBIDDEN, "User not allowed: " + ENABLED_USER_EMAIL);

      // The token exchange is off.
      assertRefused(
          exchangeToken(idpToken(Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL))),
          HttpStatus.NOT_IMPLEMENTED,
          "Token exchange is disabled in external mode");
    }

    @Test
    public void testLogoutDoesNotRevokeTheIdpToken() {
      String token = idpToken(Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL));
      assertThat(listCatalogs(token).status()).isEqualTo(HttpStatus.OK);
      assertThat(call(HttpMethod.POST, "/api/1.0/unity-control/auth/logout", token, null).status())
          .isEqualTo(HttpStatus.OK);
      // docs/server/auth.md: logout does not revoke an identity provider's token.
      assertThat(listCatalogs(token).status()).isEqualTo(HttpStatus.OK);
    }

    @Test
    public void testIdpTokenRefusedOnceItsUserIsAnIdpPrincipal() throws IOException {
      String token = idpToken(Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL));
      assertThat(listCatalogs(token).status()).isEqualTo(HttpStatus.OK);
      // The admin then makes the linked user an IdP principal; only its SCIM token works now.
      String scimToken =
          AdminTokenCommand.createScimToken(
              new String[] {
                "--scim-principal", ENABLED_USER_EMAIL, "--idp", "okta", "--lifetime", "PT1H"
              },
              securityContext.getAlgorithm(),
              new UserRepository(null, hibernateConfigurator.getSessionFactory()));
      for (String path : new String[] {CATALOGS, "/api/1.0/unity-control/scim2/Me"}) {
        assertRefused(
            call(HttpMethod.GET, path, token, null),
            HttpStatus.FORBIDDEN,
            "User not allowed: " + ENABLED_USER_EMAIL);
      }
      assertThat(call(HttpMethod.GET, SCIM_USERS, scimToken, null).status())
          .isEqualTo(HttpStatus.OK);
    }

    @Test
    public void testFirstLinkRefusesAnUnverifiedEmail() throws IOException {
      String message = "Access token's email is not verified; verify it in the identity provider.";
      // Present and neither true nor "true": refused, and the row stays unlinked.
      for (Object unverified : new Object[] {false, "false", "no"}) {
        assertRefused(
            listCatalogs(emailToken("person-1", ENABLED_USER_EMAIL, unverified)),
            HttpStatus.UNAUTHORIZED,
            message);
      }
      assertThat(listCatalogs(emailToken("person-1", ENABLED_USER_EMAIL, true)).status())
          .isEqualTo(HttpStatus.OK);
      // Only the first link checks it.
      assertThat(listCatalogs(emailToken("person-1", ENABLED_USER_EMAIL, false)).status())
          .isEqualTo(HttpStatus.OK);
      // Absent, or the string "true", links.
      createEnabledUser("absent@example.com");
      assertThat(listCatalogs(emailToken("person-2", "absent@example.com", null)).status())
          .isEqualTo(HttpStatus.OK);
      createEnabledUser("string@example.com");
      assertThat(listCatalogs(emailToken("person-3", "string@example.com", "true")).status())
          .isEqualTo(HttpStatus.OK);
    }

    @Test
    public void testMachineWithoutEmailLinksByExternalId() throws IOException {
      createEnabledUser("machine@example.com", "machine-1");
      UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
      UserLink machineLink = new UserLink(testIssuer, "sub", "machine-1");

      // A person's token carries the machine's client id as azp, never as sub: it has no email
      // and no row whose external id is its sub, so it links nothing.
      String person =
          person1Token(b -> b.withClaim("sub", "person-9").withClaim("azp", "machine-1"));
      assertRefused(listCatalogs(person), HttpStatus.UNAUTHORIZED, NO_EMAIL);
      assertThat(users.findLinkedUser(machineLink, Instant.now())).isNull();

      // The machine's own token, with sub equal to the row's external id, links the row.
      String machine = person1Token(b -> b.withClaim("sub", "machine-1"));
      assertThat(listCatalogs(machine).status()).isEqualTo(HttpStatus.OK);
      assertThat(users.findLinkedUser(machineLink, Instant.now())).isNotNull();
      assertThat(listCatalogs(machine).status()).isEqualTo(HttpStatus.OK);
      // The row is linked now; another sub with no email finds no row.
      assertRefused(
          listCatalogs(person1Token(b -> b.withClaim("sub", "machine-2"))),
          HttpStatus.UNAUTHORIZED,
          NO_EMAIL);

      // Reactivation clears the link: a token issued before it can't link the row again.
      setActive("machine@example.com", false);
      setActive("machine@example.com", true);
      assertRefused(
          listCatalogs(
              person1Token(
                  b ->
                      b.withClaim("sub", "machine-1")
                          .withIssuedAt(Instant.now().minusSeconds(60)))),
          HttpStatus.UNAUTHORIZED,
          ISSUED_BEFORE_REACTIVATION);
      assertThat(
              listCatalogs(
                      person1Token(
                          b -> b.withClaim("sub", "machine-1").withIssuedAt(Instant.now())))
                  .status())
          .isEqualTo(HttpStatus.OK);
    }

    @Test
    public void testExactBlockLinksUnpinnedUsersAndThoseOfItsIssuer() throws IOException {
      String admin = securityContext.createServiceToken();
      // A user pinned to another issuer is not linked; unpinned, and pinned to this one, are.
      assertThat(patchPin(admin, userId(ENABLED_USER_EMAIL), "https://other.example.com").status())
          .isEqualTo(HttpStatus.OK);
      String token = idpToken(Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL));
      assertRefused(
          listCatalogs(token), HttpStatus.FORBIDDEN, "User not allowed: " + ENABLED_USER_EMAIL);
      assertThat(patchPin(admin, userId(ENABLED_USER_EMAIL), testIssuer).status())
          .isEqualTo(HttpStatus.OK);
      assertThat(listCatalogs(token).status()).isEqualTo(HttpStatus.OK);
      createEnabledUser("unpinned@example.com");
      assertThat(
              listCatalogs(idpToken(Map.of("sub", "person-2", "email", "unpinned@example.com")))
                  .status())
          .isEqualTo(HttpStatus.OK);
    }

    /** A token for {@code sub} with {@code email} and, unless null, {@code email_verified}. */
    private String emailToken(String sub, String email, Object emailVerified) {
      return person1Token(
          b -> {
            b.withClaim("sub", sub).withClaim("email", email);
            if (emailVerified instanceof Boolean verified) {
              b.withClaim("email_verified", verified);
            } else if (emailVerified != null) {
              b.withClaim("email_verified", emailVerified.toString());
            }
            return b;
          });
    }
  }

  /** {@code internal} mode ignores an IdP block: the IdP's token is not accepted directly. */
  @Nested
  class InternalModeWithIdentityProviderBlock extends ExternalModeTestBase {

    @Override
    protected String subjectClaim() {
      return "SUB";
    }

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty("server.authentication.type", "internal");
    }

    @Test
    public void testIdpTokenRefused() throws IOException {
      assertRefused(
          listCatalogs(idpToken(Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL))),
          HttpStatus.FORBIDDEN,
          "Invalid access token.");
    }
  }

  /**
   * First sign-in with two identity providers: the test IdP plays Okta ({@code uid} names a person)
   * and a second block, {@code entra}, is another issuer with {@code sub}.
   */
  @Nested
  class ExternalModeFirstSignIn extends ExternalModeTestBase {

    private static final String NEW_EMAIL = "new-person@example.com";
    private String entraIssuer;

    @Override
    protected String subjectClaim() {
      return "OKTA";
    }

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      entraIssuer = testIssuer + "/entra";
      serverProperties.setProperty("server.authentication.idp.entra.issuer", entraIssuer);
      serverProperties.setProperty("server.authentication.idp.entra.audience", TEST_AUDIENCE);
    }

    private String entraToken(Map<String, String> claims) {
      return idpToken(entraIssuer, TEST_AUDIENCE, Instant.now().plusSeconds(300), claims);
    }

    /** A SCIM token for the IdP {@code idp}, with a principal named {@code <idp>-scim}. */
    private String scimToken(String idp) {
      createEnabledUser(idp + "-scim");
      return AdminTokenCommand.createScimToken(
          new String[] {"--scim-principal", idp + "-scim", "--idp", idp, "--lifetime", "PT1H"},
          securityContext.getAlgorithm(),
          new UserRepository(null, hibernateConfigurator.getSessionFactory()));
    }

    /** The users whose email is {@code email}, as Okta's SCIM lookup by userName finds them. */
    @SneakyThrows
    private JsonNode findByUserName(String scimToken, String email) {
      AggregatedHttpResponse response =
          call(
              HttpMethod.GET,
              SCIM_USERS + "?filter=userName%20eq%20%22" + email + "%22&startIndex=1&count=100",
              scimToken,
              null);
      assertThat(response.status()).isEqualTo(HttpStatus.OK);
      return MAPPER.readTree(response.contentUtf8());
    }

    /**
     * Journey: a new Okta user's first call creates them with no access; the admin grants them a
     * catalog and their next call reads it; Okta's SCIM lookup finds them as its own user.
     */
    @Test
    public void testNewUserFirstSignInJourney() throws IOException {
      String admin = securityContext.createServiceToken();
      String oktaScim = scimToken("test");
      String entraScim = scimToken("entra");
      assertThat(call(HttpMethod.POST, CATALOGS, admin, "{\"name\":\"journey\"}").status())
          .isEqualTo(HttpStatus.OK);
      assertThat(findByUserName(oktaScim, NEW_EMAIL).get("totalResults").asInt()).isZero();

      // No row yet: the first call creates one, linked to the token's uid, with no grants.
      String first = idpToken(Map.of("uid", "00u-new", "email", NEW_EMAIL));
      AggregatedHttpResponse catalogs = listCatalogs(first);
      assertThat(catalogs.status()).isEqualTo(HttpStatus.OK);
      assertThat(MAPPER.readTree(catalogs.contentUtf8()).path("catalogs")).isEmpty();
      assertThat(call(HttpMethod.GET, CATALOGS + "/journey", first, null).status())
          .isEqualTo(HttpStatus.FORBIDDEN);
      // The admin grants the new user the catalog; their next call reads it.
      String grant =
          """
          {"changes":[{"principal":"%s","add":["USE CATALOG"],"remove":[]}]}\
          """
              .formatted(NEW_EMAIL);
      AggregatedHttpResponse granted =
          call(
              HttpMethod.PATCH, "/api/2.1/unity-catalog/permissions/catalog/journey", admin, grant);
      assertThat(granted.status()).as(granted.contentUtf8()).isEqualTo(HttpStatus.OK);
      assertThat(call(HttpMethod.GET, CATALOGS + "/journey", first, null).status())
          .isEqualTo(HttpStatus.OK);
      JsonNode found = findByUserName(oktaScim, NEW_EMAIL);
      assertThat(found.get("totalResults").asInt()).isEqualTo(1);
      String id = found.get("Resources").get(0).get("id").asText();
      // The IdP's own row: its SCIM GET sees it, another IdP's doesn't.
      AggregatedHttpResponse own = call(HttpMethod.GET, SCIM_USERS + "/" + id, oktaScim, null);
      assertThat(own.status()).isEqualTo(HttpStatus.OK);
      assertThat(
              MAPPER
                  .readTree(own.contentUtf8())
                  .path("urn:unitycatalog:scim:schemas:extension:2.0:Owner")
                  .path("owner")
                  .asText())
          .isEqualTo("test");
      assertThat(call(HttpMethod.GET, SCIM_USERS + "/" + id, entraScim, null).status())
          .isEqualTo(HttpStatus.NOT_FOUND);

      // Later calls match the link and reuse the row, with or without an email.
      String later = idpToken(Map.of("uid", "00u-new"));
      assertThat(listCatalogs(later).status()).isEqualTo(HttpStatus.OK);
      AggregatedHttpResponse me =
          call(HttpMethod.GET, "/api/1.0/unity-control/scim2/Me", later, null);
      assertThat(MAPPER.readTree(me.contentUtf8()).get("id").asText()).isEqualTo(id);
      assertThat(findByUserName(oktaScim, NEW_EMAIL).get("totalResults").asInt()).isEqualTo(1);

      // Without an email nothing is created.
      assertRefused(
          listCatalogs(idpToken(Map.of("uid", "00u-no-email"))),
          HttpStatus.UNAUTHORIZED,
          "Access token has no email claim to link a user; add one in the identity provider.");
      // An issuer with no IdP block is refused before any lookup.
      assertRefused(
          listCatalogs(
              idpToken(
                  "https://unknown.example.com",
                  TEST_AUDIENCE,
                  Instant.now().plusSeconds(300),
                  Map.of("uid", "00u-unknown", "email", "unknown@example.com"))),
          HttpStatus.FORBIDDEN,
          "Invalid access token.");
      assertThat(findByUserName(admin, "unknown@example.com").get("totalResults")).hasToString("0");
    }

    @Test
    public void testIdpOwnedRowLinksOnlyThroughItsIdp() throws IOException {
      String oktaScim = scimToken("test");
      String oktaOwned = "okta-owned@example.com";
      String createBody =
          """
          {"schemas":["urn:ietf:params:scim:schemas:core:2.0:User"],"userName":"%s",\
          "emails":[{"primary":true,"value":"%s","type":"work"}],"displayName":"Okta Owned",\
          "active":true}\
          """
              .formatted(oktaOwned, oktaOwned);
      assertThat(call(HttpMethod.POST, SCIM_USERS, oktaScim, createBody).status())
          .isEqualTo(HttpStatus.CREATED);

      // Another IdP's token can't link it, nor create a second row for its email.
      assertRefused(
          listCatalogs(entraToken(Map.of("sub", "entra-person", "email", oktaOwned))),
          HttpStatus.FORBIDDEN,
          "User not allowed: " + oktaOwned);
      assertThat(
              findByUserName(securityContext.createServiceToken(), oktaOwned).get("totalResults"))
          .hasToString("1");
      // Its own IdP links it.
      assertThat(listCatalogs(idpToken(Map.of("uid", "00u-okta", "email", oktaOwned))).status())
          .isEqualTo(HttpStatus.OK);

      // A row the admin owns links through either IdP.
      createEnabledUser("admin-owned@example.com");
      assertThat(
              listCatalogs(
                      entraToken(Map.of("sub", "entra-admins", "email", "admin-owned@example.com")))
                  .status())
          .isEqualTo(HttpStatus.OK);
      assertThat(
              listCatalogs(idpToken(Map.of("uid", "00u-admins", "email", ENABLED_USER_EMAIL)))
                  .status())
          .isEqualTo(HttpStatus.OK);
    }

    @Test
    public void testConcurrentFirstCallsCreateOneUser() throws Exception {
      String token = idpToken(Map.of("uid", "00u-racer", "email", NEW_EMAIL));
      int callers = 8;
      ExecutorService executor = Executors.newFixedThreadPool(callers);
      CountDownLatch start = new CountDownLatch(1);
      try {
        List<Future<HttpStatus>> results = new ArrayList<>();
        for (int i = 0; i < callers; i++) {
          results.add(
              executor.submit(
                  () -> {
                    start.await();
                    return listCatalogs(token).status();
                  }));
        }
        start.countDown();
        for (Future<HttpStatus> result : results) {
          assertThat(result.get(60, TimeUnit.SECONDS)).isEqualTo(HttpStatus.OK);
        }
      } finally {
        executor.shutdownNow();
      }
      assertThat(
              findByUserName(securityContext.createServiceToken(), NEW_EMAIL).get("totalResults"))
          .hasToString("1");
    }
  }

  /** {@code token} with its header's {@code alg} removed; the signature is left as it was. */
  @SneakyThrows
  private static String withoutAlgorithm(String token) {
    String[] parts = token.split("\\.");
    ObjectNode header = (ObjectNode) MAPPER.readTree(Base64.getUrlDecoder().decode(parts[0]));
    header.remove("alg");
    return Base64.getUrlEncoder().withoutPadding().encodeToString(MAPPER.writeValueAsBytes(header))
        + "."
        + parts[1]
        + "."
        + parts[2];
  }

  /** Okta: {@code uid} names a person, else {@code cid} a machine; {@code sub} is never read. */
  @Nested
  class ExternalModeOkta extends ExternalModeTestBase {

    private static final String MACHINE_EMAIL = "etl@example.com";

    @Override
    protected String subjectClaim() {
      return "OKTA";
    }

    @Test
    public void testCidCountsOnlyWhenSubEqualsIt() throws IOException {
      createEnabledUser(MACHINE_EMAIL);
      // With no uid, a cid whose sub differs, or with no sub, may be a person's token.
      for (Map<String, String> claims :
          List.of(
              Map.of("cid", "0oa-etl", "sub", "0oa-other", "email", MACHINE_EMAIL),
              Map.of("cid", "0oa-etl", "email", MACHINE_EMAIL))) {
        assertRefused(
            listCatalogs(idpToken(claims)),
            HttpStatus.UNAUTHORIZED,
            "Access token has no uid or cid claim.");
      }
      assertThat(
              listCatalogs(
                      idpToken(Map.of("cid", "0oa-etl", "sub", "0oa-etl", "email", MACHINE_EMAIL)))
                  .status())
          .isEqualTo(HttpStatus.OK);
    }

    @Test
    public void testOktaClaimsAndReactivation() throws IOException {
      createEnabledUser(MACHINE_EMAIL);
      // A person's token carries uid, cid and an editable sub that defaults to the login. Issued
      // a minute ago, so it is older than the reactivation below.
      String person =
          idpToken(
              testIssuer,
              TEST_AUDIENCE,
              Instant.now().plusSeconds(300),
              Instant.now().minusSeconds(60),
              Map.of(
                  "uid",
                  "00u-first",
                  "cid",
                  "0oa-cli",
                  "sub",
                  ENABLED_USER_EMAIL,
                  "email",
                  ENABLED_USER_EMAIL));
      assertThat(listCatalogs(person).status()).isEqualTo(HttpStatus.OK);
      assertThat(listCatalogs(idpToken(Map.of("uid", "00u-first", "sub", "renamed"))).status())
          .isEqualTo(HttpStatus.OK);
      // The same sub and email with another uid is another person.
      assertRefused(
          listCatalogs(
              idpToken(
                  Map.of(
                      "uid",
                      "00u-other",
                      "cid",
                      "0oa-cli",
                      "sub",
                      ENABLED_USER_EMAIL,
                      "email",
                      ENABLED_USER_EMAIL))),
          HttpStatus.FORBIDDEN,
          "User not allowed: " + ENABLED_USER_EMAIL);

      // A machine's token has cid and no uid; it links by its email claim, then by cid.
      assertThat(
              listCatalogs(
                      idpToken(Map.of("cid", "0oa-etl", "sub", "0oa-etl", "email", MACHINE_EMAIL)))
                  .status())
          .isEqualTo(HttpStatus.OK);
      assertThat(listCatalogs(idpToken(Map.of("cid", "0oa-etl", "sub", "0oa-etl"))).status())
          .isEqualTo(HttpStatus.OK);
      assertRefused(
          listCatalogs(idpToken(Map.of("sub", "0oa-etl", "email", MACHINE_EMAIL))),
          HttpStatus.UNAUTHORIZED,
          "Access token has no uid or cid claim.");

      // Okta reactivates the row for a rehire with a new uid: the link is cleared, so the new
      // uid links by email and the old one no longer matches. A token issued before the
      // reactivation, or with no iat, can't link the row, even when it calls first.
      setActive(ENABLED_USER_EMAIL, false);
      setActive(ENABLED_USER_EMAIL, true);
      assertRefused(listCatalogs(person), HttpStatus.UNAUTHORIZED, ISSUED_BEFORE_REACTIVATION);
      assertRefused(
          listCatalogs(
              idpToken(
                  testIssuer,
                  TEST_AUDIENCE,
                  Instant.now().plusSeconds(300),
                  null,
                  Map.of("uid", "00u-first", "email", ENABLED_USER_EMAIL))),
          HttpStatus.UNAUTHORIZED,
          ISSUED_BEFORE_REACTIVATION);
      assertThat(
              listCatalogs(idpToken(Map.of("uid", "00u-rehire", "email", ENABLED_USER_EMAIL)))
                  .status())
          .isEqualTo(HttpStatus.OK);
      assertRefused(
          listCatalogs(person), HttpStatus.FORBIDDEN, "User not allowed: " + ENABLED_USER_EMAIL);

      // Okta reactivates the same person (same uid): the new token links, and a token issued
      // before the reactivation, or without iat, stays refused on every later call.
      Map<String, String> rehired = Map.of("uid", "00u-rehire", "email", ENABLED_USER_EMAIL);
      String beforeReactivation =
          idpToken(
              testIssuer,
              TEST_AUDIENCE,
              Instant.now().plusSeconds(300),
              Instant.now().minusSeconds(60),
              rehired);
      String withoutIssuedAt =
          idpToken(testIssuer, TEST_AUDIENCE, Instant.now().plusSeconds(300), null, rehired);
      setActive(ENABLED_USER_EMAIL, false);
      setActive(ENABLED_USER_EMAIL, true);
      String rejoined = idpToken(rehired);
      assertThat(listCatalogs(rejoined).status()).isEqualTo(HttpStatus.OK);
      for (String refused : new String[] {beforeReactivation, withoutIssuedAt}) {
        assertRefused(
            listCatalogs(refused), HttpStatus.FORBIDDEN, "User not allowed: " + ENABLED_USER_EMAIL);
      }
      // Without an email claim it can't be linked either; the message says why.
      assertRefused(
          listCatalogs(
              idpToken(
                  testIssuer,
                  TEST_AUDIENCE,
                  Instant.now().plusSeconds(300),
                  Instant.now().minusSeconds(60),
                  Map.of("uid", "00u-rehire"))),
          HttpStatus.UNAUTHORIZED,
          NO_EMAIL);
      assertThat(listCatalogs(rejoined).status()).isEqualTo(HttpStatus.OK);
    }
  }

  /** {@code token-type}: the header {@code typ} of a token must equal it, when it is set. */
  @Nested
  class ExternalModeTokenType extends ExternalModeTestBase {

    @Override
    protected String subjectClaim() {
      return "SUB";
    }

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty("server.authentication.idp.test.token-type", "at+jwt");
    }

    @Test
    public void testHeaderTypeMustMatch() throws IOException {
      // An ID token carries typ JWT; Keycloak and Entra send it for access tokens too.
      for (Map.Entry<String, String> entry :
          Map.of(typedToken("JWT"), "JWT", typedToken("AT+JWT"), "AT+JWT", withoutType(), "none")
              .entrySet()) {
        assertRefused(
            listCatalogs(entry.getKey()),
            HttpStatus.UNAUTHORIZED,
            "Access token type is " + entry.getValue() + ", not at+jwt");
      }
      assertThat(listCatalogs(typedToken("at+jwt")).status()).isEqualTo(HttpStatus.OK);
    }

    private String typedToken(String type) {
      return JWT.create()
          .withHeader(Map.of("typ", type))
          .withIssuer(testIssuer)
          .withKeyId(testIssuerKeyId)
          .withAudience(TEST_AUDIENCE)
          .withExpiresAt(Instant.now().plusSeconds(300))
          .withIssuedAt(Instant.now())
          .withClaim("sub", "person-1")
          .withClaim("email", ENABLED_USER_EMAIL)
          .sign(testIssuerAlgorithm);
    }

    /** A token with no {@code typ} in its header, signed again so the signature still holds. */
    @SneakyThrows
    private String withoutType() {
      String[] parts = typedToken("JWT").split("\\.");
      ObjectNode header = (ObjectNode) MAPPER.readTree(Base64.getUrlDecoder().decode(parts[0]));
      header.remove("typ");
      Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
      String signed = encoder.encodeToString(MAPPER.writeValueAsBytes(header)) + "." + parts[1];
      byte[] signature = testIssuerAlgorithm.sign(signed.getBytes(StandardCharsets.US_ASCII));
      return signed + "." + encoder.encodeToString(signature);
    }
  }

  /**
   * {@code required-scope}: the token carries it in {@code scp}, {@code scope} or {@code roles}.
   */
  @Nested
  class ExternalModeRequiredScope extends ExternalModeTestBase {

    @Override
    protected String subjectClaim() {
      return "SUB";
    }

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty("server.authentication.idp.test.required-scope", "uc.read");
    }

    @Test
    public void testScopeMustBePresent() throws IOException {
      List<UnaryOperator<JWTCreator.Builder>> carrying =
          List.of(
              b -> b.withArrayClaim("scp", new String[] {"other", "uc.read"}),
              b -> b.withClaim("scp", "other uc.read"),
              b -> b.withClaim("scope", "openid uc.read"),
              b -> b.withArrayClaim("roles", new String[] {"uc.read"}));
      for (UnaryOperator<JWTCreator.Builder> claims : carrying) {
        assertThat(listCatalogs(scopedToken(claims)).status()).isEqualTo(HttpStatus.OK);
      }
      // Whole values only, and none of scp, scope or roles is a weaker spelling of another.
      List<UnaryOperator<JWTCreator.Builder>> lacking =
          List.of(
              b -> b,
              b -> b.withClaim("scp", "uc.readonly"),
              b -> b.withArrayClaim("scp", new String[] {"uc.read.more"}),
              b -> b.withClaim("scope", "other"));
      for (UnaryOperator<JWTCreator.Builder> claims : lacking) {
        assertRefused(
            listCatalogs(scopedToken(claims)),
            HttpStatus.UNAUTHORIZED,
            "Access token lacks scope uc.read");
      }
    }

    private String scopedToken(UnaryOperator<JWTCreator.Builder> claims) {
      return person1Token(b -> claims.apply(b.withClaim("email", ENABLED_USER_EMAIL)));
    }
  }

  /**
   * {@code server.authentication.external.accept-internal-tokens}: the exchange and this server's
   * ACCESS tokens work in external mode, while engines move to the IdP's tokens one at a time.
   */
  @Nested
  class ExternalModeAcceptingInternalTokens extends ExternalModeTestBase {

    @Override
    protected String subjectClaim() {
      return "SUB";
    }

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty("server.authentication.external.accept-internal-tokens", "true");
    }

    @Test
    public void testExchangeAndAccessTokensWork() throws IOException {
      AggregatedHttpResponse exchanged =
          exchangeToken(
              createIdentityToken(testIssuer, TEST_AUDIENCE, testIssuerAlgorithm, testIssuerKeyId));
      assertThat(exchanged.status()).isEqualTo(HttpStatus.OK);
      String accessToken = MAPPER.readTree(exchanged.contentUtf8()).get("access_token").asText();
      assertThat(listCatalogs(accessToken).status()).isEqualTo(HttpStatus.OK);
      // The IdP's own tokens still work.
      assertThat(
              listCatalogs(idpToken(Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL)))
                  .status())
          .isEqualTo(HttpStatus.OK);
    }
  }

  /** A block's issuer with {@code *}: one DNS label per {@code *}, as in the allowed issuers. */
  @Nested
  class ExternalModeWildcardIssuer extends ExternalModeTestBase {

    @Override
    protected String subjectClaim() {
      return "SUB";
    }

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty("server.authentication.idp.test.issuer", "http://localhost:*");
    }

    @Test
    public void testMatchingIssuerLinksWithItsOwnIssuer() throws IOException {
      // A block with a pattern links only a user that is pinned to the token's issuer.
      assertThat(
              patchPin(securityContext.createServiceToken(), userId(ENABLED_USER_EMAIL), testIssuer)
                  .status())
          .isEqualTo(HttpStatus.OK);
      assertThat(
              listCatalogs(idpToken(Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL)))
                  .status())
          .isEqualTo(HttpStatus.OK);
      // The link names the token's issuer, not the block's pattern.
      UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
      assertThat(users.findLinkedUser(new UserLink(testIssuer, "sub", "person-1"), Instant.now()))
          .isNotNull();
      assertThat(listCatalogs(idpToken(Map.of("sub", "person-1"))).status())
          .isEqualTo(HttpStatus.OK);
      // A host that the pattern does not match, and two labels where it allows one.
      for (String issuer : List.of("http://evil.example.com:8080", "http://localhost:1.2")) {
        assertRefused(
            listCatalogs(
                idpToken(
                    issuer,
                    TEST_AUDIENCE,
                    Instant.now().plusSeconds(300),
                    Map.of("sub", "person-1"))),
            HttpStatus.FORBIDDEN,
            "Invalid access token.");
      }
    }

    @Test
    public void testOnlyUsersPinnedToTheTokenIssuerLink() throws IOException {
      String admin = securityContext.createServiceToken();
      UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
      String otherTenant = "http://localhost:1";

      // The admin pins users when it creates them; the pin is returned until the user is linked.
      assertThat(createPinnedUser(admin, "pinned@example.com", null, testIssuer).status())
          .isEqualTo(HttpStatus.CREATED);
      assertThat(createPinnedUser(admin, "tenant-b@example.com", null, otherTenant).status())
          .isEqualTo(HttpStatus.CREATED);
      assertThat(createPinnedUser(admin, "bot@example.com", "bot-1", testIssuer).status())
          .isEqualTo(HttpStatus.CREATED);
      createEnabledUser("bot2@example.com", "bot-2");
      AggregatedHttpResponse get =
          call(HttpMethod.GET, SCIM_USERS + "/" + userId("pinned@example.com"), admin, null);
      JsonNode resource = MAPPER.readTree(get.contentUtf8());
      assertThat(resource.get(USER_SCHEMA).get("issuer").asText()).isEqualTo(testIssuer);
      assertThat(resource.get("schemas").toString()).contains(USER_SCHEMA);

      // A user that isn't pinned, or is pinned to another tenant's issuer, is not linked, and
      // stays as it was.
      String notPinned = "User %s isn't pinned to issuer " + testIssuer;
      for (String email : List.of(ENABLED_USER_EMAIL, "tenant-b@example.com")) {
        assertRefused(
            listCatalogs(idpToken(Map.of("sub", "person-1", "email", email))),
            HttpStatus.FORBIDDEN,
            notPinned.formatted(email));
      }
      assertRefused(
          listCatalogs(idpToken(Map.of("sub", "bot-2"))),
          HttpStatus.FORBIDDEN,
          notPinned.formatted("bot-2"));
      assertThat(users.findLinkedUser(new UserLink(testIssuer, "sub", "person-1"), null)).isNull();
      assertThat(users.getUserByEmail("tenant-b@example.com").getIssuer()).isEqualTo(otherTenant);
      assertThat(users.getUserByEmail(ENABLED_USER_EMAIL).getIssuer()).isNull();

      // A token whose email has no row creates none: the block links only pinned users.
      assertRefused(
          listCatalogs(idpToken(Map.of("sub", "person-9", "email", "stranger@example.com"))),
          HttpStatus.FORBIDDEN,
          notPinned.formatted("stranger@example.com"));
      assertThat(users.hasUserWithEmail("stranger@example.com")).isFalse();

      // The pinned person and machine link, and the pin stays.
      assertThat(
              listCatalogs(idpToken(Map.of("sub", "person-1", "email", "pinned@example.com")))
                  .status())
          .isEqualTo(HttpStatus.OK);
      assertThat(listCatalogs(idpToken(Map.of("sub", "bot-1"))).status()).isEqualTo(HttpStatus.OK);
      assertThat(users.getUserByEmail("pinned@example.com").getIssuer()).isEqualTo(testIssuer);
      assertThat(
              call(HttpMethod.GET, SCIM_USERS + "/" + userId("pinned@example.com"), admin, null)
                  .contentUtf8())
          .contains(testIssuer);
      // A pin can't be changed or cleared once the user is linked; sending it again is a no-op.
      String linkedId = userId("pinned@example.com");
      String linked =
          "The issuer of pinned@example.com can't be changed: the user is already linked to an"
              + " identity.";
      assertRefused(patchPin(admin, linkedId, otherTenant), HttpStatus.BAD_REQUEST, linked);
      assertRefused(patchPin(admin, linkedId, null), HttpStatus.BAD_REQUEST, linked);
      assertThat(patchPin(admin, linkedId, testIssuer).status()).isEqualTo(HttpStatus.OK);
      assertThat(users.getUserByEmail("pinned@example.com").getIssuer()).isEqualTo(testIssuer);
    }

    @Test
    public void testPatchAppliesAllItsOperationsOrNone() throws Exception {
      String admin = securityContext.createServiceToken();
      UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
      assertThat(createPinnedUser(admin, "both@example.com", null, "http://localhost:1").status())
          .isEqualTo(HttpStatus.CREATED);
      String id = userId("both@example.com");
      String pin =
          "{\"op\":\"replace\",\"path\":\"%s:issuer\",\"value\":\"%s\"}"
              .formatted(USER_SCHEMA, testIssuer);
      String deactivate = "{\"op\":\"replace\",\"value\":{\"active\":false}}";

      // One PATCH pins the user and disables it.
      assertThat(patchOperations(admin, id, pin, deactivate).status()).isEqualTo(HttpStatus.OK);
      assertThat(users.getUserByEmail("both@example.com").getIssuer()).isEqualTo(testIssuer);
      assertThat(users.getUserByEmail("both@example.com").getState())
          .isEqualTo(User.StateEnum.DISABLED);

      // A pin that is refused applies nothing, in either order.
      createEnabledUser("test-scim");
      String idp =
          AdminTokenCommand.createScimToken(
              new String[] {"--scim-principal", "test-scim", "--idp", "test", "--lifetime", "PT1H"},
              securityContext.getAlgorithm(),
              new UserRepository(null, hibernateConfigurator.getSessionFactory()));
      assertThat(createPinnedUser(idp, "own2@example.com", null, testIssuer).status())
          .isEqualTo(HttpStatus.CREATED);
      String ownId = userId("own2@example.com");
      String outsidePin = pin.replace(testIssuer, "https://other.example.com");
      for (String[] operations :
          List.of(new String[] {outsidePin, deactivate}, new String[] {deactivate, outsidePin})) {
        assertScimRefused(
            patchOperations(idp, ownId, operations),
            HttpStatus.BAD_REQUEST,
            "Issuer https://other.example.com isn't matched by the issuer of identity provider"
                + " test");
        assertThat(users.getUserByEmail("own2@example.com").getIssuer()).isEqualTo(testIssuer);
        assertThat(users.getUserByEmail("own2@example.com").getState())
            .isEqualTo(User.StateEnum.ENABLED);
      }
    }

    @Test
    public void testPatchWithAnOperationItCannotApplyAppliesNothing() throws Exception {
      String admin = securityContext.createServiceToken();
      UserRepository users = new UserRepository(null, hibernateConfigurator.getSessionFactory());
      createEnabledUser("refused@example.com");
      String id = userId("refused@example.com");
      String pin = "{\"op\":\"replace\",\"path\":\"%s:issuer\",\"value\":\"%s\"}";
      String pinA = pin.formatted(USER_SCHEMA, testIssuer);
      String pinB = pin.formatted(USER_SCHEMA, "https://other.example.com");
      String deactivate = "{\"op\":\"replace\",\"value\":{\"active\":false}}";
      String pathedDeactivate = "{\"op\":\"replace\",\"path\":\"active\",\"value\":false}";
      // An operation of another shape, or a second of one shape, refuses the whole request.
      for (String[] operations :
          List.of(
              new String[] {pinA, pathedDeactivate},
              new String[] {pinA, pinB},
              new String[] {deactivate, deactivate},
              new String[] {pinA, deactivate, pathedDeactivate})) {
        assertThat(patchOperations(admin, id, operations).status())
            .isEqualTo(HttpStatus.NOT_IMPLEMENTED);
        assertThat(users.getUserByEmail("refused@example.com").getIssuer()).isNull();
        assertThat(users.getUserByEmail("refused@example.com").getState())
            .isEqualTo(User.StateEnum.ENABLED);
      }
    }

    @Test
    public void testReactivationKeepsThePin() throws IOException {
      String admin = securityContext.createServiceToken();
      assertThat(createPinnedUser(admin, "rehire@example.com", null, testIssuer).status())
          .isEqualTo(HttpStatus.CREATED);
      Map<String, String> claims = Map.of("sub", "person-1", "email", "rehire@example.com");
      assertThat(listCatalogs(idpToken(claims)).status()).isEqualTo(HttpStatus.OK);
      setActive("rehire@example.com", false);
      setActive("rehire@example.com", true);
      // A new token of the same tenant links again.
      assertThat(listCatalogs(idpToken(claims)).status()).isEqualTo(HttpStatus.OK);
    }

    @Test
    public void testIdentityProviderPinsOnlyItsOwnUsersToItsOwnTenants() throws Exception {
      createEnabledUser("test-scim");
      String idp =
          AdminTokenCommand.createScimToken(
              new String[] {"--scim-principal", "test-scim", "--idp", "test", "--lifetime", "PT1H"},
              securityContext.getAlgorithm(),
              new UserRepository(null, hibernateConfigurator.getSessionFactory()));
      String admin = securityContext.createServiceToken();

      assertThat(createPinnedUser(idp, "own@example.com", null, testIssuer).status())
          .isEqualTo(HttpStatus.CREATED);
      String outside =
          "Issuer https://other.example.com isn't matched by the issuer of identity provider test";
      assertScimRefused(
          createPinnedUser(idp, "outside@example.com", null, "https://other.example.com"),
          HttpStatus.BAD_REQUEST,
          outside);
      String ownId = userId("own@example.com");
      assertScimRefused(
          patchPin(idp, ownId, "https://other.example.com"), HttpStatus.BAD_REQUEST, outside);
      // It clears the pin of its own user, and pins it again.
      assertThat(patchPin(idp, ownId, null).status()).isEqualTo(HttpStatus.OK);
      assertThat(patchPin(idp, ownId, "http://localhost:2").status()).isEqualTo(HttpStatus.OK);

      // It doesn't see the admin's user, so it can't pin it.
      String adminUserId = userId(ENABLED_USER_EMAIL);
      assertRefused(
          patchPin(idp, adminUserId, testIssuer),
          HttpStatus.NOT_FOUND,
          "User not found: " + adminUserId);
      // The admin may pin to any issuer, but not a user that the IdP owns.
      assertThat(patchPin(admin, adminUserId, "https://other.example.com").status())
          .isEqualTo(HttpStatus.OK);
      assertThat(patchPin(admin, ownId, testIssuer).status()).isEqualTo(HttpStatus.FORBIDDEN);
    }
  }

  /** An exact block wins over a pattern block; a token that matches two patterns is refused. */
  @Nested
  class ExternalModeOverlappingIssuers extends ExternalModeTestBase {

    @Override
    protected String subjectClaim() {
      return "SUB";
    }

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      // The exact block wants another audience than the pattern blocks do.
      serverProperties.setProperty("server.authentication.idp.test.audience", "exact-audience");
      for (String name : List.of("one", "two")) {
        serverProperties.setProperty(
            "server.authentication.idp." + name + ".issuer",
            name.equals("one") ? "http://localhost:*" : "http://*:*");
        serverProperties.setProperty(
            "server.authentication.idp." + name + ".audience", TEST_AUDIENCE);
      }
    }

    @Test
    public void testExactBlockWinsAndTwoPatternsAreAmbiguous() throws IOException {
      assertRefused(
          listCatalogs(idpToken(Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL))),
          HttpStatus.UNAUTHORIZED,
          "Invalid audience");
      assertThat(
              listCatalogs(
                      idpToken(
                          testIssuer,
                          "exact-audience",
                          Instant.now().plusSeconds(300),
                          Map.of("sub", "person-1", "email", ENABLED_USER_EMAIL)))
                  .status())
          .isEqualTo(HttpStatus.OK);
      assertRefused(
          listCatalogs(
              idpToken(
                  "http://localhost:5",
                  TEST_AUDIENCE,
                  Instant.now().plusSeconds(300),
                  Map.of("sub", "person-1"))),
          HttpStatus.UNAUTHORIZED,
          "Access token's issuer matches more than one identity provider.");
    }
  }

  /** Entra: {@code oid}, the immutable object id of a person or service principal. */
  @Nested
  class ExternalModeEntra extends ExternalModeTestBase {

    @Override
    protected String subjectClaim() {
      return "ENTRA";
    }

    @Test
    public void testOidNamesThePrincipalAndSubIsNeverRead() throws IOException {
      // Entra's sub is pairwise per app: a token without oid is refused, whatever its sub.
      assertRefused(
          listCatalogs(idpToken(Map.of("sub", "pairwise-1", "email", ENABLED_USER_EMAIL))),
          HttpStatus.UNAUTHORIZED,
          "Access token has no oid claim.");
      String first =
          idpToken(Map.of("oid", "oid-1", "sub", "pairwise-1", "email", ENABLED_USER_EMAIL));
      assertThat(listCatalogs(first).status()).isEqualTo(HttpStatus.OK);
      assertThat(listCatalogs(idpToken(Map.of("oid", "oid-1", "sub", "pairwise-2"))).status())
          .isEqualTo(HttpStatus.OK);
      assertRefused(
          listCatalogs(idpToken(Map.of("oid", "oid-2", "email", ENABLED_USER_EMAIL))),
          HttpStatus.FORBIDDEN,
          "User not allowed: " + ENABLED_USER_EMAIL);
    }
  }

  /**
   * Journey against a real Keycloak: a person's token and a service account's token are accepted
   * directly; a token with another audience, an expired one and one from an unconfigured issuer are
   * refused. Of this server's tokens only the bootstrap admin's SERVICE token and an IdP's SCIM
   * token still work.
   */
  @Nested
  @Testcontainers(disabledWithoutDocker = true)
  class ExternalModeKeycloak extends ExternalModeTestBase {

    private final KeycloakIdentityProvider keycloak = KeycloakIdentityProvider.get();

    @Override
    protected String subjectClaim() {
      return "SUB";
    }

    @Override
    protected void setUpProperties() {
      super.setUpProperties();
      serverProperties.setProperty(
          "server.authentication.idp.keycloak.issuer",
          keycloak.issuer(KeycloakIdentityProvider.REALM));
      serverProperties.setProperty(
          "server.authentication.idp.keycloak.audience", KeycloakIdentityProvider.AUDIENCE);
    }

    @Test
    public void testKeycloakTokensJourney() throws Exception {
      // The admin creates the person and the machine before their first calls.
      createEnabledUser(KeycloakIdentityProvider.PERSON_EMAIL);
      createEnabledUser(KeycloakIdentityProvider.MACHINE_EMAIL);
      String personToken = keycloak.personToken();
      assertThat(listCatalogs(personToken).status()).isEqualTo(HttpStatus.OK);
      String machineToken =
          keycloak.clientCredentialsToken(
              KeycloakIdentityProvider.REALM, KeycloakIdentityProvider.MACHINE_CLIENT);
      assertThat(listCatalogs(machineToken).status()).isEqualTo(HttpStatus.OK);
      assertThat(JWT.decode(machineToken).getClaim("email").asString())
          .isEqualTo(KeycloakIdentityProvider.MACHINE_EMAIL);

      // A machine with no email claim links by its service account's id, the token's sub.
      String noEmailToken =
          keycloak.clientCredentialsToken(
              KeycloakIdentityProvider.REALM, KeycloakIdentityProvider.NO_EMAIL_CLIENT);
      assertThat(JWT.decode(noEmailToken).getClaim("email").isMissing()).isTrue();
      createEnabledUser(
          "no-email-bot@example.com",
          keycloak.serviceAccountUserId(
              KeycloakIdentityProvider.REALM, KeycloakIdentityProvider.NO_EMAIL_CLIENT));
      assertThat(listCatalogs(noEmailToken).status()).isEqualTo(HttpStatus.OK);
      assertThat(listCatalogs(noEmailToken).status()).isEqualTo(HttpStatus.OK);

      String shortLived =
          keycloak.clientCredentialsToken(
              KeycloakIdentityProvider.REALM, KeycloakIdentityProvider.SHORT_LIVED_CLIENT);
      String otherAudience =
          keycloak.clientCredentialsToken(
              KeycloakIdentityProvider.REALM, KeycloakIdentityProvider.OTHER_AUDIENCE_CLIENT);
      String otherIssuer =
          keycloak.clientCredentialsToken(
              KeycloakIdentityProvider.OTHER_REALM, KeycloakIdentityProvider.MACHINE_CLIENT);
      assertRefused(listCatalogs(otherAudience), HttpStatus.UNAUTHORIZED, "Invalid audience");
      assertRefused(listCatalogs(otherIssuer), HttpStatus.FORBIDDEN, "Invalid access token.");
      // The short-lived token expires one second after it is issued.
      Thread.sleep(
          Math.max(
              0,
              JWT.decode(shortLived).getExpiresAtAsInstant().toEpochMilli()
                  - System.currentTimeMillis()
                  + 1100));
      assertRefused(listCatalogs(shortLived), HttpStatus.UNAUTHORIZED, "Invalid access token.");

      // Of this server's own tokens: an ACCESS token is refused; the bootstrap admin's SERVICE
      // token and an IdP's SCIM token still work.
      assertRefused(
          listCatalogs(
              securityContext.createAccessToken(
                  KeycloakIdentityProvider.PERSON_EMAIL, Duration.ofMinutes(5))),
          HttpStatus.UNAUTHORIZED,
          "Access tokens from this server are not accepted in external authentication mode;"
              + " send the identity provider's access token.");
      assertThat(listCatalogs(securityContext.createServiceToken()).status())
          .isEqualTo(HttpStatus.OK);
      createEnabledUser("keycloak-scim");
      String scimToken =
          AdminTokenCommand.createScimToken(
              new String[] {
                "--scim-principal", "keycloak-scim", "--idp", "keycloak", "--lifetime", "PT1H"
              },
              securityContext.getAlgorithm(),
              new UserRepository(null, hibernateConfigurator.getSessionFactory()));
      assertThat(call(HttpMethod.GET, SCIM_USERS, scimToken, null).status())
          .isEqualTo(HttpStatus.OK);
    }
  }
}
