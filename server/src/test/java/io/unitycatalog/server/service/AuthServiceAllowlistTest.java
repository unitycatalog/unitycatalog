package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import io.unitycatalog.server.base.auth.BaseAuthCRUDTest;
import io.unitycatalog.server.security.SecurityContext;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.WildcardAllowlist;
import java.io.IOException;
import java.time.Duration;
import java.util.Date;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** Integration tests for issuer/audience allowlist matching during token exchange. */
public class AuthServiceAllowlistTest {

  private static final String TOKEN_ENDPOINT = "/api/1.0/unity-control/auth/tokens";
  private static final String ENABLED_USER_EMAIL = "test-user@example.com";
  private static final ObjectMapper MAPPER = new ObjectMapper();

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
      // Also accept this server's own tokens, which carry no audience.
      serverProperties.setProperty(
          ServerProperties.Property.ALLOWED_ISSUERS.getKey(),
          serverProperties.getProperty(ServerProperties.Property.ALLOWED_ISSUERS.getKey())
              + ","
              + SecurityContext.Issuers.INTERNAL);
    }

    @Test
    public void testTokenIssuedBeforeTheUserWasCreatedIsNotExchanged() throws Exception {
      String email = "reused@example.com";
      createEnabledUser(email);
      String oldToken = securityContext.createAccessToken(email, Duration.ofHours(1));
      assertThat(exchangeToken(oldToken).status())
          .as("the token's own user")
          .isEqualTo(HttpStatus.OK);

      // The user is deleted and someone else is created with the email. Token times are whole
      // seconds, so let the second of the old token pass first.
      String id =
          MAPPER
              .readTree(scim(HttpMethod.GET, "?filter=userName%20eq%20%22" + email + "%22"))
              .get("Resources")
              .get(0)
              .get("id")
              .asText();
      scim(HttpMethod.DELETE, "/" + id);
      Thread.sleep(1100);
      createEnabledUser(email);

      AggregatedHttpResponse refused = exchangeToken(oldToken);
      assertThat(refused.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
      assertThat(refused.contentUtf8()).doesNotContain("access_token");
    }

    @Test
    public void testExchangeIssuesTheUsersIdAndRefusesTheTokenOfAnotherUser() throws Exception {
      String email = "ided@example.com";
      createEnabledUser(email);
      String id = userId(email);
      String idToken =
          securityContext.createAccessToken(email, UUID.fromString(id), Duration.ofHours(1));

      AggregatedHttpResponse issued = exchangeToken(idToken);
      assertThat(issued.status()).isEqualTo(HttpStatus.OK);
      String exchanged = MAPPER.readTree(issued.contentUtf8()).get("access_token").asText();
      assertThat(JWT.decode(exchanged).getClaim("uid").asString()).isEqualTo(id);

      // Someone else is created with the email at once, in the second the token was issued, so
      // only the user id tells the token's user from the email's new holder.
      scim(HttpMethod.DELETE, "/" + id);
      createEnabledUser(email);

      AggregatedHttpResponse refused = exchangeToken(idToken);
      assertThat(refused.status()).isEqualTo(HttpStatus.UNAUTHORIZED);
      assertThat(refused.contentUtf8()).doesNotContain("access_token");
      RequestHeaders catalogs =
          RequestHeaders.builder()
              .method(HttpMethod.GET)
              .path("/api/2.1/unity-catalog/catalogs")
              .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + idToken)
              .build();
      assertThat(client.execute(catalogs).aggregate().join().status())
          .isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    private String userId(String email) throws IOException {
      return MAPPER
          .readTree(scim(HttpMethod.GET, "?filter=userName%20eq%20%22" + email + "%22"))
          .get("Resources")
          .get(0)
          .get("id")
          .asText();
    }

    private String scim(HttpMethod method, String pathSuffix) {
      RequestHeaders headers =
          RequestHeaders.builder()
              .method(method)
              .path("/api/1.0/unity-control/scim2/Users" + pathSuffix)
              .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + securityContext.createServiceToken())
              .build();
      AggregatedHttpResponse response = client.execute(headers).aggregate().join();
      assertThat(response.status().isSuccess()).as(response.contentUtf8()).isTrue();
      return response.contentUtf8();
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
}
