package io.unitycatalog.server.service.credential.gcp;

import static io.unitycatalog.server.utils.Constants.MANAGED_STORAGE_CATALOG_PREFIX;
import static io.unitycatalog.server.utils.Constants.MANAGED_STORAGE_SCHEMA_PREFIX;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.CredentialAccessBoundary;
import com.google.auth.oauth2.CredentialAccessBoundary.AccessBoundaryRule;
import com.google.auth.oauth2.DownscopedCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.UserCredentials;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.server.model.GcpServiceAccountRequest;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.secret.EncryptedCredentialSecretStore;
import io.unitycatalog.server.persist.utils.CoveringCredential;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.StorageLocationValidator;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.utils.GcpApplicationDefaultCredentials;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.URLDecoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class GcpCredentialVendorTest {

  private final GcpCredentialVendor credentialVendor = new GcpCredentialVendor(serverProperties());

  // Buckets without a custom credential generator, whose vends build an access boundary.
  private static ServerProperties serverProperties() {
    Properties properties = new Properties();
    properties.put("gcs.bucketPath.0", "gs://test-bucket");
    properties.put("gcs.bucketPath.1", "gs://test-bucket0");
    return new ServerProperties(properties);
  }

  private AccessBoundaryRule ruleFor(String location) {
    return ruleFor(location, CredentialContext.Privilege.SELECT);
  }

  private AccessBoundaryRule ruleFor(String location, CredentialContext.Privilege privilege) {
    CredentialContext context =
        CredentialContext.create(NormalizedURL.from(location), Set.of(privilege), Optional.empty());
    DownscopedCredentials credentials =
        (DownscopedCredentials)
            credentialVendor.downscopeGcpCreds(
                GoogleCredentials.create(new AccessToken("test-token", null)), context);

    assertThat(credentials.getCredentialAccessBoundary().getAccessBoundaryRules()).hasSize(1);
    return credentials.getCredentialAccessBoundary().getAccessBoundaryRules().get(0);
  }

  private String availabilityConditionFor(String location) {
    return ruleFor(location).getAvailabilityCondition().getExpression();
  }

  /** The condition the vendor is expected to emit for a path already escaped for CEL. */
  private String expectedCondition(String bucket, String escapedPath) {
    return format(
        "resource.name == \"projects/_/buckets/%s/objects/%s\""
            + " || resource.name.startsWith(\"projects/_/buckets/%s/objects/%s/\")"
            + " || api.getAttribute('storage.googleapis.com/objectListPrefix', '')"
            + ".startsWith(\"%s/\")",
        bucket, escapedPath, bucket, escapedPath, escapedPath);
  }

  @Test
  public void testOrdinaryPath() {
    AccessBoundaryRule rule = ruleFor("gs://test-bucket/team/data");

    assertThat(rule.getAvailableResource())
        .isEqualTo("//storage.googleapis.com/projects/_/buckets/test-bucket");
    assertThat(rule.getAvailablePermissions()).containsExactly("inRole:roles/storage.objectViewer");
    assertThat(rule.getAvailabilityCondition().getExpression())
        .isEqualTo(
            "resource.name == \"projects/_/buckets/test-bucket/objects/team/data\" ||"
                + " resource.name.startsWith(\"projects/_/buckets/test-bucket/objects/team/data/\")"
                + " || api.getAttribute('storage.googleapis.com/objectListPrefix',"
                + " '').startsWith(\"team/data/\")");
  }

  @Test
  public void testWriteGetsTheObjectAdminRoleAndReadTheObjectViewerRole() {
    assertThat(
            ruleFor("gs://test-bucket/t", CredentialContext.Privilege.UPDATE)
                .getAvailablePermissions())
        .containsExactly("inRole:roles/storage.objectAdmin");
    assertThat(
            ruleFor("gs://test-bucket/t", CredentialContext.Privilege.SELECT)
                .getAvailablePermissions())
        .containsExactly("inRole:roles/storage.objectViewer");
  }

  /**
   * A percent-encoded dot or slash is decoded into the object name, never resolved as a path. This
   * checks the condition the server emits; how Google matches it against object names is not
   * covered here.
   */
  @ParameterizedTest
  @CsvSource({
    "gs://test-bucket/data/%2e%2e/other/table, data/../other/table",
    "gs://test-bucket/data%2Fother/table, data/other/table",
  })
  public void testEncodedPathCharactersStayLiteralInTheBoundary(
      String location, String objectPath) {
    assertThat(availabilityConditionFor(location))
        .isEqualTo(expectedCondition("test-bucket", objectPath));
  }

  @Test
  public void testBucketNameWithAnUnderscore() {
    AccessBoundaryRule rule = ruleFor("gs://my_bucket/data");

    assertThat(rule.getAvailableResource())
        .isEqualTo("//storage.googleapis.com/projects/_/buckets/my_bucket");
    assertThat(rule.getAvailabilityCondition().getExpression())
        .contains("projects/_/buckets/my_bucket/objects/data/")
        .doesNotContain("null");
  }

  @Test
  public void testBucketRootCoversWholeBucket() {
    assertThat(availabilityConditionFor("gs://test-bucket"))
        .isEqualTo(
            "resource.name.startsWith(\"projects/_/buckets/test-bucket/objects/\")"
                + " || api.getAttribute('storage.googleapis.com/objectListPrefix', '')"
                + ".startsWith(\"\")");
  }

  @Test
  public void testQuoteInPathCannotInjectCelOperators() {
    // gs://test-bucket/team/data') || ('1'=='1
    String location = "gs://test-bucket/team/data')%20%7C%7C%20('1'%3D%3D'1";

    assertThat(availabilityConditionFor(location))
        .isEqualTo(expectedCondition("test-bucket", "team/data') || ('1'=='1"));
  }

  @Test
  public void testDoubleQuoteInPathCannotInjectCelOperators() {
    // gs://test-bucket/team/data") || ("1"=="1
    String location = "gs://test-bucket/team/data%22)%20%7C%7C%20(%221%22%3D%3D%221";

    assertThat(availabilityConditionFor(location))
        .isEqualTo(expectedCondition("test-bucket", "team/data\\\") || (\\\"1\\\"==\\\"1"));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4})
  public void testBackslashesCannotConsumeTheDoubleQuoteEscape(int backslashCount) {
    String location =
        "gs://test-bucket/team/data"
            + "%5C".repeat(backslashCount)
            + "%22)%20%7C%7C%20(%221%22%3D%3D%221";
    String escapedPath =
        "team/data" + "\\".repeat(backslashCount * 2 + 1) + "\") || (\\\"1\\\"==\\\"1";

    assertThat(availabilityConditionFor(location))
        .isEqualTo(expectedCondition("test-bucket", escapedPath));
  }

  @Test
  public void testCelEscapeSequencesInPathStayLiteral() {
    String escapedPath = "team/\\\\n\\\\x27\\\\" + "u0027";

    assertThat(availabilityConditionFor("gs://test-bucket/team/%5Cn%5Cx27%5Cu0027"))
        .isEqualTo(expectedCondition("test-bucket", escapedPath));
  }

  @Test
  public void testCelControlCharactersAreEscaped() {
    String location = "gs://test-bucket/team/%07%08%0C%0A%0D%09%0Bdata";

    assertThat(availabilityConditionFor(location))
        .isEqualTo(expectedCondition("test-bucket", "team/\\a\\b\\f\\n\\r\\t\\vdata"));
  }

  @Test
  public void testUnicodePathIsPreserved() {
    assertThat(
            availabilityConditionFor("gs://test-bucket/caf%C3%A9/%E8%B3%87%E6%96%99/%F0%9F%92%BE"))
        .isEqualTo(expectedCondition("test-bucket", "café/資料/💾"));
  }

  @Test
  public void testConditionAtTheLengthLimit() {
    // With a 12-character bucket, a 611-character path makes a condition of exactly 2048.
    assertThat(availabilityConditionFor("gs://test-bucket0/" + "a".repeat(611))).hasSize(2048);

    assertThatThrownBy(() -> ruleFor("gs://test-bucket0/" + "a".repeat(612)))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("2051 characters, and the limit is 2048")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }

  private boolean canVend(NormalizedURL location) {
    try {
      ruleFor(location.toString());
      return true;
    } catch (BaseException e) {
      assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
      return false;
    }
  }

  private boolean rootAccepted(NormalizedURL root, String prefix) {
    StorageLocationValidator validator =
        new StorageLocationValidator(
            new CloudCredentialVendor(null, null, credentialVendor),
            (session, location) -> new CoveringCredential.NotCovered(),
            () -> StorageLimits.Unit.UTF16_CODE_UNITS);
    try {
      if (prefix.equals(MANAGED_STORAGE_CATALOG_PREFIX)) {
        validator.validateCatalogStorageRoot(null, root);
      } else {
        validator.validateSchemaStorageRoot(null, root);
      }
      return true;
    } catch (BaseException e) {
      assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
      // An escaped root character is three bytes of an object name, so far above the boundary the
      // object names of a managed table can be the first limit the root breaks.
      assertThat(e.getMessage())
          .containsAnyOf("its GCS access boundary condition is", "the GCS object names of");
      return false;
    }
  }

  @ParameterizedTest
  @CsvSource({
    MANAGED_STORAGE_CATALOG_PREFIX + ", test-bucket, r",
    MANAGED_STORAGE_SCHEMA_PREFIX + ", test-bucket, r",
    MANAGED_STORAGE_CATALOG_PREFIX + ", test-bucket0, r",
    MANAGED_STORAGE_SCHEMA_PREFIX + ", test-bucket0, r",
    MANAGED_STORAGE_CATALOG_PREFIX + ", test-bucket, %22",
    MANAGED_STORAGE_SCHEMA_PREFIX + ", test-bucket, %5C"
  })
  public void testGcsStorageRootIsAcceptedExactlyWhenManagedCredentialsCanBeVended(
      String prefix, String bucket, String pathChar) {
    UUID id = UUID.randomUUID();
    List<Integer> acceptedLengths =
        IntStream.rangeClosed(1, 500)
            .filter(
                length -> {
                  NormalizedURL root =
                      NormalizedURL.from("gs://" + bucket + "/" + pathChar.repeat(length));
                  NormalizedURL container =
                      prefix.equals(MANAGED_STORAGE_CATALOG_PREFIX)
                          ? ExternalLocationUtils.getManagedLocationForCatalog(root, id)
                          : ExternalLocationUtils.getManagedLocationForSchema(root, id);
                  NormalizedURL model =
                      ExternalLocationUtils.getManagedLocationForModel(container, id);
                  boolean vendable =
                      Stream.of(
                              ExternalLocationUtils.getManagedLocationForTable(container, id),
                              ExternalLocationUtils.getManagedLocationForVolume(container, id),
                              model,
                              ExternalLocationUtils.getManagedLocationForModelVersion(model, id))
                          .allMatch(this::canVend);
                  boolean accepted = rootAccepted(root, prefix);
                  assertThat(accepted)
                      .as("root path of %d x %s", length, pathChar)
                      .isEqualTo(vendable);
                  return accepted;
                })
            .boxed()
            .toList();

    assertThat(acceptedLengths).isNotEmpty();
    int longestAccepted = acceptedLengths.get(acceptedLengths.size() - 1);
    assertThat(longestAccepted).isLessThan(500);
    assertThat(acceptedLengths).hasSize(longestAccepted);

    // Google: "The maximum length of the expression field is 2048 characters" (AccessBoundary,
    // checked 2026-11-21). Each root character adds four to eight, so the longest condition vended
    // is within eight of the limit.
    NormalizedURL longestRoot =
        NormalizedURL.from("gs://" + bucket + "/" + pathChar.repeat(longestAccepted));
    NormalizedURL longestContainer =
        prefix.equals(MANAGED_STORAGE_CATALOG_PREFIX)
            ? ExternalLocationUtils.getManagedLocationForCatalog(longestRoot, id)
            : ExternalLocationUtils.getManagedLocationForSchema(longestRoot, id);
    NormalizedURL deepest =
        ExternalLocationUtils.getManagedLocationForModelVersion(
            ExternalLocationUtils.getManagedLocationForModel(longestContainer, id), id);
    assertThat(availabilityConditionFor(deepest.toString()).length()).isBetween(2041, 2048);
  }

  @ParameterizedTest
  @CsvSource({"invalid_request, INVALID_ARGUMENT", "invalid_grant, FAILED_PRECONDITION"})
  public void testTokenServiceErrors(String oauthError, ErrorCode expected) {
    MockHttpTransport tokenService =
        new MockHttpTransport.Builder()
            .setLowLevelHttpResponse(
                new MockLowLevelHttpResponse()
                    .setStatusCode(400)
                    .setContentType("application/json")
                    .setContent(
                        format(
                            "{\"error\": \"%s\", \"error_description\": \"rejected\"}",
                            oauthError)))
            .build();
    DownscopedCredentials credentials =
        DownscopedCredentials.newBuilder()
            .setSourceCredential(
                GoogleCredentials.create(new AccessToken("test-token", new Date(Long.MAX_VALUE))))
            .setCredentialAccessBoundary(
                CredentialAccessBoundary.newBuilder()
                    .addRule(ruleFor("gs://test-bucket/t"))
                    .build())
            .setHttpTransportFactory(() -> tokenService)
            .build();

    IOException failure = catchThrowableOfType(IOException.class, credentials::refreshAccessToken);
    assertThat(GcpCredentialVendor.credentialError(failure).getErrorCode()).isEqualTo(expected);
  }

  /**
   * The failures Google's token endpoint gives for a stored key, produced by the real library
   * against a stand-in for the endpoint, so the mapping matches what the library throws.
   */
  static Stream<Arguments> storedKeyFailures() {
    String signature = "{\"error\": \"invalid_grant\", \"error_description\": \"Invalid JWT\"}";
    String client = "{\"error\": \"invalid_client\", \"error_description\": \"deleted\"}";
    String unauthorized =
        "{\"error\": \"unauthorized_client\", \"error_description\": \"not allowed\"}";
    String clockSkew =
        "{\"error\": \"invalid_grant\", \"error_description\": \"Invalid JWT: Token must be a"
            + " short-lived token (60 minutes) and in a reasonable timeframe.\"}";
    return Stream.of(
        Arguments.of(400, signature, ErrorCode.FAILED_PRECONDITION),
        Arguments.of(400, client, ErrorCode.FAILED_PRECONDITION),
        Arguments.of(400, unauthorized, ErrorCode.FAILED_PRECONDITION),
        Arguments.of(400, clockSkew, ErrorCode.INTERNAL),
        Arguments.of(403, "{\"error\": \"access_denied\"}", ErrorCode.FAILED_PRECONDITION),
        Arguments.of(503, "{\"error\": \"backend_error\"}", ErrorCode.UNAVAILABLE),
        Arguments.of(500, "upstream failure", ErrorCode.UNAVAILABLE));
  }

  @ParameterizedTest
  @MethodSource("storedKeyFailures")
  public void testStoredKeyFailures(int status, String body, ErrorCode expected) throws Exception {
    MockHttpTransport tokenService =
        new MockHttpTransport.Builder()
            .setLowLevelHttpResponse(
                new MockLowLevelHttpResponse()
                    .setStatusCode(status)
                    .setContentType("application/json")
                    .setContent(body))
            .build();
    IOException failure = refreshStoredKeyAgainst(tokenService);

    BaseException error = GcpCredentialVendor.storedKeyError(failure);
    assertThat(error.getErrorCode()).isEqualTo(expected);
    // Whoever asks for access may not read the credential, so the message names none of it.
    assertThat(error.getMessage()).doesNotContain(STORED_KEY_EMAIL).doesNotContain("key-id-1");
    if (expected == ErrorCode.FAILED_PRECONDITION) {
      assertThat(error.getMessage()).contains("Contact the server administrator");
    } else if (expected == ErrorCode.INTERNAL) {
      // A clock problem is not about the key.
      assertThat(error.getMessage()).doesNotContain("service account key");
    }
  }

  /** The generator of the {@code gcs.*} settings, counting how often it is asked for a token. */
  public static class ConfiguredGenerator implements GcpCredentialGenerator {
    static final AtomicInteger CALLS = new AtomicInteger();

    @Override
    public AccessToken generate(CredentialContext context) {
      CALLS.incrementAndGet();
      return new AccessToken("from-gcs-settings", new Date(System.currentTimeMillis() + 600_000));
    }
  }

  private static final EncryptedCredentialSecretStore SECRET_STORE =
      new EncryptedCredentialSecretStore(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY));

  private static CredentialContext contextWithStoredKey() {
    CredentialDAO stored =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("gcs_credential")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccountKey(
                    new GcpServiceAccountKeyRequest()
                        .email(STORED_KEY_EMAIL)
                        .privateKeyId("key-id-1")
                        .privateKey(TestUtils.generatePkcs8PrivateKeyPem())),
            "caller",
            SECRET_STORE);
    return CredentialContext.create(
        NormalizedURL.from("gs://test-bucket/t"),
        Set.of(CredentialContext.Privilege.SELECT),
        Optional.of(stored));
  }

  private static GcpCredentialVendor vendorWithGcsSettingsFor(
      java.util.function.Function<GcpServiceAccountKeyRequest, GcpCredentialGenerator> keys) {
    Properties properties = new Properties();
    properties.setProperty("gcs.bucketPath.0", "gs://test-bucket");
    properties.setProperty("gcs.credentialGenerator.0", ConfiguredGenerator.class.getName());
    return new GcpCredentialVendor(new ServerProperties(properties), SECRET_STORE, keys);
  }

  @Test
  public void testStoredKeyTakesPrecedenceOverGcsSettings() {
    ConfiguredGenerator.CALLS.set(0);
    GcpCredentialVendor vendor =
        vendorWithGcsSettingsFor(
            key -> context -> new AccessToken("from-stored-key:" + key.getEmail(), null));

    AccessToken stored = vendor.vendGcpCredential(contextWithStoredKey());

    assertThat(stored.getTokenValue()).isEqualTo("from-stored-key:" + STORED_KEY_EMAIL);
    assertThat(ConfiguredGenerator.CALLS).hasValue(0);

    // Without a stored credential, the same bucket is vended from the gcs.* settings.
    AccessToken configured =
        vendor.vendGcpCredential(
            CredentialContext.create(
                NormalizedURL.from("gs://test-bucket/t"),
                Set.of(CredentialContext.Privilege.SELECT),
                Optional.empty()));
    assertThat(configured.getTokenValue()).isEqualTo("from-gcs-settings");
    assertThat(ConfiguredGenerator.CALLS).hasValue(1);
  }

  @Test
  public void testStoredKeyFailureDoesNotFallBackToGcsSettings() {
    ConfiguredGenerator.CALLS.set(0);
    GcpCredentialVendor vendor =
        vendorWithGcsSettingsFor(
            key ->
                context -> {
                  throw new BaseException(ErrorCode.FAILED_PRECONDITION, "key rejected");
                });

    BaseException error =
        catchThrowableOfType(
            BaseException.class, () -> vendor.vendGcpCredential(contextWithStoredKey()));

    assertThat(error.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThat(ConfiguredGenerator.CALLS).hasValue(0);
  }

  @Test
  public void testInvalidRequestFromTheTokenServiceIsABadLocation() {
    BaseException error =
        GcpCredentialVendor.storedKeyError(
            new IOException("Error code invalid_request: the access boundary is too large"));

    assertThat(error.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }

  /** A stored key that cannot be decrypted names nothing of the credential to whoever asks. */
  @Test
  public void testUndecryptableStoredKeyIsNotNamedInTheError() {
    CredentialContext context = contextWithStoredKey();
    EncryptedCredentialSecretStore otherKey =
        new EncryptedCredentialSecretStore(
            Optional.of(java.util.Base64.getEncoder().encodeToString(new byte[32])));
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            otherKey,
            key ->
                c -> {
                  throw new IllegalStateException("must not sign in with an unreadable key");
                });

    BaseException error =
        catchThrowableOfType(BaseException.class, () -> vendor.vendGcpCredential(context));

    assertThat(error.getMessage())
        .contains("Contact the server administrator")
        .doesNotContain("gcs_credential");
  }

  @Test
  public void testStoredKeyWhenGoogleCannotBeReached() throws Exception {
    MockHttpTransport unreachable =
        new MockHttpTransport() {
          @Override
          public com.google.api.client.http.LowLevelHttpRequest buildRequest(
              String method, String url) throws IOException {
            throw new java.net.UnknownHostException("oauth2.googleapis.com");
          }
        };
    assertThat(
            GcpCredentialVendor.storedKeyError(refreshStoredKeyAgainst(unreachable)).getErrorCode())
        .isEqualTo(ErrorCode.UNAVAILABLE);
  }

  /** A stand-in for Google: the key's sign-in and the token downscoping, recording what it gets. */
  private static final class FakeGoogle extends MockHttpTransport {
    final List<String> urls = new ArrayList<>();
    final List<String> bodies = new ArrayList<>();
    private final int stsStatus;
    private final String stsBody;

    FakeGoogle(int stsStatus, String stsBody) {
      this.stsStatus = stsStatus;
      this.stsBody = stsBody;
    }

    @Override
    public LowLevelHttpRequest buildRequest(String method, String url) {
      return new MockLowLevelHttpRequest(url) {
        @Override
        public LowLevelHttpResponse execute() throws IOException {
          urls.add(url);
          bodies.add(getContentAsString());
          boolean isSts = url.contains("sts.googleapis.com");
          return new MockLowLevelHttpResponse()
              .setStatusCode(isSts ? stsStatus : 200)
              .setContentType("application/json")
              .setContent(
                  isSts
                      ? stsBody
                      : "{\"access_token\": \"source-token\", \"expires_in\": 3600,"
                          + " \"token_type\": \"Bearer\"}");
        }
      };
    }
  }

  private GcpCredentialVendor vendorThroughTheRealGenerator(FakeGoogle google) {
    return new GcpCredentialVendor(
        new ServerProperties(new Properties()), SECRET_STORE, null, () -> google);
  }

  /**
   * Through the vendor's own generator, not a stand-in: the stored key signs in, and what it gets
   * is downscoped to the requested path and privilege before it is returned.
   */
  @Test
  public void testStoredKeyIsDownscopedToTheRequestedPath() {
    FakeGoogle google =
        new FakeGoogle(
            200,
            "{\"access_token\": \"downscoped-token\", \"expires_in\": 3600,"
                + " \"token_type\": \"Bearer\","
                + " \"issued_token_type\": \"urn:ietf:params:oauth:token-type:access_token\"}");

    AccessToken token =
        vendorThroughTheRealGenerator(google).vendGcpCredential(contextWithStoredKey());

    // The token is the downscoped one, not the one the key signed in with.
    assertThat(token.getTokenValue()).isEqualTo("downscoped-token");
    assertThat(google.urls).hasSize(2);
    assertThat(google.urls.get(0)).contains("oauth2.googleapis.com");
    assertThat(google.bodies.get(0)).contains("assertion=");
    String exchange = URLDecoder.decode(google.bodies.get(1), StandardCharsets.UTF_8);
    assertThat(exchange)
        .contains("source-token")
        .contains("projects/_/buckets/test-bucket")
        .contains("roles/storage.objectViewer")
        .contains("objects/t");
  }

  @Test
  public void testStoredKeyFailureOfTheRealGeneratorIsMappedForTheCaller() {
    FakeGoogle google =
        new FakeGoogle(400, "{\"error\": \"invalid_grant\", \"error_description\": \"no\"}");

    BaseException error =
        catchThrowableOfType(
            BaseException.class,
            () -> vendorThroughTheRealGenerator(google).vendGcpCredential(contextWithStoredKey()));

    assertThat(error.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThat(error.getMessage()).contains("Contact the server administrator");
  }

  private static final String STORED_KEY_EMAIL = "uc-test@my-project.iam.gserviceaccount.com";

  /** Refreshes a service account key against {@code tokenService}, returning how that fails. */
  private IOException refreshStoredKeyAgainst(MockHttpTransport tokenService) throws Exception {
    java.security.KeyPairGenerator generator = java.security.KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    com.google.auth.oauth2.ServiceAccountCredentials credentials =
        com.google.auth.oauth2.ServiceAccountCredentials.newBuilder()
            .setClientEmail(STORED_KEY_EMAIL)
            .setPrivateKey(generator.generateKeyPair().getPrivate())
            .setPrivateKeyId("key-id-1")
            .setScopes(GcpCredentialVendor.INITIAL_SCOPES)
            .setHttpTransportFactory(() -> tokenService)
            .setDefaultRetriesEnabled(false)
            .build();
    // Through the downscoping step, as the vendor does: it wraps what the key's refresh throws.
    DownscopedCredentials downscoped =
        DownscopedCredentials.newBuilder()
            .setSourceCredential(credentials)
            .setCredentialAccessBoundary(
                CredentialAccessBoundary.newBuilder()
                    .addRule(ruleFor("gs://test-bucket/t"))
                    .build())
            .build();
    return catchThrowableOfType(IOException.class, downscoped::refreshAccessToken);
  }

  private static final String TARGET_SA_EMAIL = "data-sa@customer-proj.iam.gserviceaccount.com";

  private static CredentialContext contextWithGcpServiceAccount(
      String location, Set<CredentialContext.Privilege> privileges) {
    CredentialDAO stored =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("gcs_impersonated")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccount(
                    new GcpServiceAccountRequest().serviceAccountEmail(TARGET_SA_EMAIL)),
            "caller",
            new EncryptedCredentialSecretStore(Optional.empty()));
    return CredentialContext.create(NormalizedURL.from(location), privileges, Optional.of(stored));
  }

  /**
   * Mock transport simulating Google's IAM Credentials API (generateAccessToken) and STS token
   * downscoping endpoint for {@code gcp_service_account} tests.
   */
  private static final class FakeImpersonationGoogle extends MockHttpTransport {
    final List<String> urls = new ArrayList<>();
    final List<String> bodies = new ArrayList<>();
    final List<String> authHeaders = new ArrayList<>();
    private final int iamStatus;
    private final String iamBody;
    private final int stsStatus;
    private final String stsBody;

    FakeImpersonationGoogle(int iamStatus, String iamBody, int stsStatus, String stsBody) {
      this.iamStatus = iamStatus;
      this.iamBody = iamBody;
      this.stsStatus = stsStatus;
      this.stsBody = stsBody;
    }

    @Override
    public LowLevelHttpRequest buildRequest(String method, String url) {
      return new MockLowLevelHttpRequest(url) {
        @Override
        public LowLevelHttpResponse execute() throws IOException {
          urls.add(url);
          bodies.add(getContentAsString());
          authHeaders.add(getFirstHeaderValue("Authorization"));
          boolean isSts = url.contains("sts.googleapis.com");
          return new MockLowLevelHttpResponse()
              .setStatusCode(isSts ? stsStatus : iamStatus)
              .setContentType("application/json")
              .setContent(isSts ? stsBody : iamBody);
        }
      };
    }
  }

  private static GcpApplicationDefaultCredentials staticSourceAdc() {
    return () ->
        GoogleCredentials.create(new AccessToken("adc-master-token", new Date(Long.MAX_VALUE)));
  }

  @Test
  public void testGcpServiceAccountImpersonatesAndDownscopesToRequestedPath() {
    FakeImpersonationGoogle google =
        new FakeImpersonationGoogle(
            200,
            "{\"accessToken\": \"impersonated-sa-token\", \"expireTime\":"
                + " \"2099-01-01T00:00:00Z\"}",
            200,
            "{\"access_token\": \"downscoped-sa-token\", \"expires_in\": 3600,"
                + " \"token_type\": \"Bearer\","
                + " \"issued_token_type\": \"urn:ietf:params:oauth:token-type:access_token\"}");
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            staticSourceAdc(),
            () -> google);

    AccessToken readToken =
        vendor.vendGcpCredential(
            contextWithGcpServiceAccount(
                "gs://test-bucket/data/t", Set.of(CredentialContext.Privilege.SELECT)));

    assertThat(readToken.getTokenValue()).isEqualTo("downscoped-sa-token");
    assertThat(google.urls).hasSize(2);
    assertThat(google.urls.get(0))
        .contains("iamcredentials.googleapis.com")
        .contains("/serviceAccounts/" + TARGET_SA_EMAIL + ":generateAccessToken");
    assertThat(google.authHeaders.get(0)).isEqualTo("Bearer adc-master-token");
    assertThat(google.bodies.get(0)).contains("https://www.googleapis.com/auth/cloud-platform");
    assertThat(google.urls.get(1)).contains("sts.googleapis.com");
    String exchange = URLDecoder.decode(google.bodies.get(1), StandardCharsets.UTF_8);
    assertThat(exchange)
        .contains("impersonated-sa-token")
        .contains("projects/_/buckets/test-bucket")
        .contains("roles/storage.objectViewer")
        .contains("objects/data/t");

    // Write privilege maps to roles/storage.objectAdmin.
    vendor.vendGcpCredential(
        contextWithGcpServiceAccount(
            "gs://test-bucket/data/t", Set.of(CredentialContext.Privilege.UPDATE)));
    String writeExchange = URLDecoder.decode(google.bodies.get(3), StandardCharsets.UTF_8);
    assertThat(writeExchange).contains("roles/storage.objectAdmin");
  }

  @Test
  public void testGcpServiceAccountTakesPrecedenceOverGcsSettingsAndChecksAccessBoundary() {
    ConfiguredGenerator.CALLS.set(0);
    Properties properties = new Properties();
    properties.setProperty("gcs.bucketPath.0", "gs://test-bucket");
    properties.setProperty("gcs.credentialGenerator.0", ConfiguredGenerator.class.getName());
    FakeImpersonationGoogle google =
        new FakeImpersonationGoogle(
            200,
            "{\"accessToken\": \"impersonated-token\", \"expireTime\": \"2099-01-01T00:00:00Z\"}",
            200,
            "{\"access_token\": \"downscoped-token\", \"expires_in\": 3600,"
                + " \"token_type\": \"Bearer\","
                + " \"issued_token_type\": \"urn:ietf:params:oauth:token-type:access_token\"}");
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(properties),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            staticSourceAdc(),
            () -> google);

    AccessToken token =
        vendor.vendGcpCredential(
            contextWithGcpServiceAccount(
                "gs://test-bucket/t", Set.of(CredentialContext.Privilege.SELECT)));
    assertThat(token.getTokenValue()).isEqualTo("downscoped-token");
    assertThat(ConfiguredGenerator.CALLS).hasValue(0);

    // Access boundary length validation applies to GCP_SERVICE_ACCOUNT credentials too.
    CredentialContext tooLong =
        contextWithGcpServiceAccount(
            "gs://test-bucket/" + "a".repeat(800), Set.of(CredentialContext.Privilege.SELECT));
    assertThat(vendor.accessBoundaryViolation(tooLong)).isPresent();
  }

  static Stream<Arguments> impersonationHttpFailures() {
    String okIam =
        "{\"accessToken\": \"impersonated-token\", \"expireTime\": \"2099-01-01T00:00:00Z\"}";
    return Stream.of(
        // Missing roles/iam.serviceAccountTokenCreator or IAM Credentials API disabled.
        Arguments.of(
            403,
            "{\"error\":{\"code\":403,\"message\":\"Permission"
                + " 'iam.serviceAccounts.getAccessToken' denied on resource\",\"status\":"
                + "\"PERMISSION_DENIED\"}}",
            200,
            "{}",
            ErrorCode.FAILED_PRECONDITION,
            "roles/iam.serviceAccountTokenCreator"),
        // Target service account does not exist or was deleted.
        Arguments.of(
            404,
            "{\"error\":{\"code\":404,\"message\":\"Not found\",\"status\":\"NOT_FOUND\"}}",
            200,
            "{}",
            ErrorCode.FAILED_PRECONDITION,
            "roles/iam.serviceAccountTokenCreator"),
        // IAM returns HTTP 400 (must not become INVALID_ARGUMENT for the caller's location).
        Arguments.of(
            400,
            "{\"error\":{\"code\":400,\"message\":\"Invalid argument\",\"status\":"
                + "\"INVALID_ARGUMENT\"}}",
            200,
            "{}",
            ErrorCode.FAILED_PRECONDITION,
            "Google refused"),
        // Transient IAM Credentials API errors.
        Arguments.of(503, "{\"error\":\"unavailable\"}", 200, "{}", ErrorCode.UNAVAILABLE, "Try"),
        Arguments.of(429, "{\"error\":\"rate_limited\"}", 200, "{}", ErrorCode.UNAVAILABLE, "Try"),
        // STS rejects access boundary request as invalid_request.
        Arguments.of(
            200,
            okIam,
            400,
            "{\"error\":\"invalid_request\",\"error_description\":\"too long\"}",
            ErrorCode.INVALID_ARGUMENT,
            "downscoped"),
        // STS returns transient OAuth error code.
        Arguments.of(
            200,
            okIam,
            400,
            "{\"error\":\"temporarily_unavailable\",\"error_description\":\"retry\"}",
            ErrorCode.UNAVAILABLE,
            "Try"),
        // STS returns transient HTTP 503 or 429 (OAuthException wraps HttpResponseException with
        // isRetryable() == false, so HttpResponseException must win over Retryable).
        Arguments.of(
            200,
            okIam,
            503,
            "{\"error\":\"unavailable\",\"error_description\":\"backend unavailable\"}",
            ErrorCode.UNAVAILABLE,
            "Try"),
        Arguments.of(
            200,
            okIam,
            429,
            "{\"error\":\"rate_limited\",\"error_description\":\"quota exceeded\"}",
            ErrorCode.UNAVAILABLE,
            "Try"),
        // Empty HTTP 200 bodies from IAM or STS throw IllegalArgumentException in google-auth.
        Arguments.of(200, "", 200, "{}", ErrorCode.UNAVAILABLE, "invalid token-service response"),
        Arguments.of(200, okIam, 200, "", ErrorCode.UNAVAILABLE, "invalid token-service response"));
  }

  @ParameterizedTest
  @MethodSource("impersonationHttpFailures")
  public void testGcpServiceAccountFailureMapping(
      int iamStatus,
      String iamBody,
      int stsStatus,
      String stsBody,
      ErrorCode expectedCode,
      String expectedSnippet) {
    FakeImpersonationGoogle google =
        new FakeImpersonationGoogle(iamStatus, iamBody, stsStatus, stsBody);
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            staticSourceAdc(),
            () -> google);

    BaseException error =
        catchThrowableOfType(
            BaseException.class,
            () ->
                vendor.vendGcpCredential(
                    contextWithGcpServiceAccount(
                        "gs://test-bucket/t", Set.of(CredentialContext.Privilege.SELECT))));

    assertThat(error.getErrorCode()).isEqualTo(expectedCode);
    assertThat(error.getMessage())
        .contains(expectedSnippet)
        .doesNotContain(TARGET_SA_EMAIL)
        .doesNotContain("gcs_impersonated");
  }

  @Test
  public void testGcpServiceAccountMissingAdcFailsWithFailedPrecondition() {
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            () -> {
              throw new IOException("Your default credentials were not found");
            },
            null);

    BaseException error =
        catchThrowableOfType(
            BaseException.class,
            () ->
                vendor.vendGcpCredential(
                    contextWithGcpServiceAccount(
                        "gs://test-bucket/t", Set.of(CredentialContext.Privilege.SELECT))));

    assertThat(error.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThat(error.getMessage())
        .contains("Application Default Credentials")
        .doesNotContain(TARGET_SA_EMAIL)
        .doesNotContain("gcs_impersonated");
  }

  @Test
  public void testSourceRefreshClassifiesMetadataBoundTokenAndClockSkewFailures() {
    assertThat(
            GcpCredentialVendor.sourceRefreshError(
                    new IOException(
                        "Error code 404 trying to get security access token from Compute Engine"))
                .getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThat(
            GcpCredentialVendor.sourceRefreshError(
                    new IOException(
                        "Error code 404 trying to get bound security access token from Compute"
                            + " Engine metadata"))
                .getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThat(
            GcpCredentialVendor.sourceRefreshError(
                    new IOException(
                        "Unexpected Error code 403 trying to get security access token from"
                            + " Compute Engine"))
                .getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThat(
            GcpCredentialVendor.sourceRefreshError(
                    new IOException("Invalid JWT: Token must be a short-lived token"))
                .getErrorCode())
        .isEqualTo(ErrorCode.INTERNAL);
    assertThat(
            GcpCredentialVendor.impersonationError(
                    new IOException(
                        "Unable to refresh sourceCredentials",
                        new IOException(
                            "Error code 404 trying to get security access token from Compute"
                                + " Engine")))
                .getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThat(
            GcpCredentialVendor.impersonationError(
                    new IOException(
                        "Unable to refresh sourceCredentials",
                        new IOException(
                            "Unexpected Error code 403 trying to get security access token from"
                                + " Compute Engine")))
                .getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThat(
            GcpCredentialVendor.impersonationError(
                    new IOException(
                        "Unable to refresh sourceCredentials",
                        new IllegalStateException(
                            "OAuth2Credentials instance does not support refreshing the access"
                                + " token.")))
                .getErrorCode())
        .isEqualTo(ErrorCode.FAILED_PRECONDITION);
  }

  @Test
  public void testExpiredNonRefreshableSourceCredentialMapsToFailedPrecondition() {
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            () -> GoogleCredentials.create(new AccessToken("expired-token", new Date(0))),
            null);

    BaseException error =
        catchThrowableOfType(
            BaseException.class,
            () ->
                vendor.vendGcpCredential(
                    contextWithGcpServiceAccount(
                        "gs://test-bucket/t", Set.of(CredentialContext.Privilege.SELECT))));

    assertThat(error.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
  }

  static Stream<Arguments> metadataProbeNetworkFailures() {
    return Stream.of(
        Arguments.of(new SocketTimeoutException("timed out"), true, ErrorCode.UNAVAILABLE),
        Arguments.of(new ConnectException("refused"), true, ErrorCode.UNAVAILABLE),
        Arguments.of(
            new UnknownHostException("metadata.google.internal"), true, ErrorCode.UNAVAILABLE),
        Arguments.of(new SocketException("Connection reset"), true, ErrorCode.UNAVAILABLE),
        Arguments.of(new SocketTimeoutException("timed out"), false, ErrorCode.UNAVAILABLE),
        Arguments.of(new SocketException("Connection reset"), false, ErrorCode.UNAVAILABLE),
        Arguments.of(
            new UnknownHostException("metadata.google.internal"),
            false,
            ErrorCode.FAILED_PRECONDITION));
  }

  @ParameterizedTest
  @MethodSource("metadataProbeNetworkFailures")
  public void testAdcMetadataProbeNetworkErrorClassification(
      IOException networkFailure, boolean metadataHostConfigured, ErrorCode expected) {
    MockHttpTransport failingMetadata =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() throws IOException {
                throw networkFailure;
              }
            };
          }
        };
    GcpApplicationDefaultCredentials adc =
        GcpApplicationDefaultCredentials.withMetadataFallback(
            () -> {
              throw new IOException("Your default credentials were not found.");
            },
            () -> failingMetadata,
            "http://metadata.google.internal",
            metadataHostConfigured,
            /* noGceCheck= */ false);
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            adc,
            () -> failingMetadata);

    BaseException error =
        catchThrowableOfType(
            BaseException.class,
            () ->
                vendor.vendGcpCredential(
                    contextWithGcpServiceAccount(
                        "gs://test-bucket/t", Set.of(CredentialContext.Privilege.SELECT))));

    assertThat(error.getErrorCode()).isEqualTo(expected);
  }

  @Test
  public void testRealUserCredentialsInvalidRequestMapsToFailedPreconditionNotInvalidArgument() {
    MockHttpTransport fakeOAuth =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() {
                return new MockLowLevelHttpResponse()
                    .setStatusCode(400)
                    .setContentType("application/json")
                    .setContent(
                        "{\"error\":\"invalid_request\",\"error_description\":\"bad source"
                            + " token\"}");
              }
            };
          }
        };
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            () ->
                UserCredentials.newBuilder()
                    .setClientId("client-id")
                    .setClientSecret("client-secret")
                    .setRefreshToken("refresh-token")
                    .setHttpTransportFactory(() -> fakeOAuth)
                    .build(),
            () -> fakeOAuth);

    BaseException error =
        catchThrowableOfType(
            BaseException.class,
            () ->
                vendor.vendGcpCredential(
                    contextWithGcpServiceAccount(
                        "gs://test-bucket/t", Set.of(CredentialContext.Privilege.SELECT))));

    assertThat(error.getErrorCode()).isEqualTo(ErrorCode.FAILED_PRECONDITION);
    assertThat(error.getMessage())
        .doesNotContain("bad source token")
        .doesNotContain(TARGET_SA_EMAIL);
  }

  @ParameterizedTest
  @CsvSource({
    "400, FAILED_PRECONDITION",
    "401, FAILED_PRECONDITION",
    "403, FAILED_PRECONDITION",
    "404, FAILED_PRECONDITION",
    "503, UNAVAILABLE",
  })
  public void testRealComputeEngineSourceMetadataFailures(int statusCode, ErrorCode expected) {
    MockHttpTransport fakeMetadata =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() {
                return new MockLowLevelHttpResponse()
                    .setStatusCode(statusCode)
                    .setContent("metadata error " + statusCode);
              }
            };
          }
        };
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            () ->
                ComputeEngineCredentials.newBuilder()
                    .setHttpTransportFactory(() -> fakeMetadata)
                    .build(),
            () -> fakeMetadata);

    BaseException error =
        catchThrowableOfType(
            BaseException.class,
            () ->
                vendor.vendGcpCredential(
                    contextWithGcpServiceAccount(
                        "gs://test-bucket/t", Set.of(CredentialContext.Privilege.SELECT))));

    assertThat(error.getErrorCode()).isEqualTo(expected);
  }

  @Test
  public void testAdcMetadataFallbackReturnsUnavailableThenRecoversOnceMetadataIsUp() {
    AtomicBoolean metadataUp = new AtomicBoolean(false);
    MockHttpTransport fakeGoogle =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() {
                if (url.contains("sts.googleapis.com")) {
                  return new MockLowLevelHttpResponse()
                      .setStatusCode(200)
                      .setContentType("application/json")
                      .setContent(
                          "{\"access_token\": \"downscoped-recovered-token\", \"expires_in\": 3600,"
                              + " \"token_type\": \"Bearer\","
                              + " \"issued_token_type\":"
                              + " \"urn:ietf:params:oauth:token-type:access_token\"}");
                }
                if (url.contains("iamcredentials.googleapis.com")) {
                  return new MockLowLevelHttpResponse()
                      .setStatusCode(200)
                      .setContentType("application/json")
                      .setContent(
                          "{\"accessToken\": \"impersonated-recovered-token\", \"expireTime\":"
                              + " \"2099-01-01T00:00:00Z\"}");
                }
                if (!metadataUp.get()) {
                  return new MockLowLevelHttpResponse()
                      .setStatusCode(503)
                      .setContent("metadata proxy starting");
                }
                if (url.contains("universe-domain")) {
                  return new MockLowLevelHttpResponse()
                      .setStatusCode(200)
                      .addHeader("Metadata-Flavor", "Google")
                      .setContent("googleapis.com");
                }
                if (url.contains("/token")) {
                  return new MockLowLevelHttpResponse()
                      .setStatusCode(200)
                      .setContentType("application/json")
                      .addHeader("Metadata-Flavor", "Google")
                      .setContent(
                          "{\"access_token\": \"gce-source-token\", \"expires_in\": 3600,"
                              + " \"token_type\": \"Bearer\"}");
                }
                return new MockLowLevelHttpResponse()
                    .setStatusCode(200)
                    .addHeader("Metadata-Flavor", "Google")
                    .setContent("ok");
              }
            };
          }
        };
    GcpApplicationDefaultCredentials adc =
        GcpApplicationDefaultCredentials.withMetadataFallback(
            () -> {
              // Simulates DefaultCredentialsProvider.DEFAULT caching checkedComputeEngine = true.
              throw new IOException("Your default credentials were not found.");
            },
            () -> fakeGoogle,
            "http://metadata.google.internal",
            /* metadataHostConfigured= */ false,
            /* noGceCheck= */ false);
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            adc,
            () -> fakeGoogle);

    BaseException firstError =
        catchThrowableOfType(
            BaseException.class,
            () ->
                vendor.vendGcpCredential(
                    contextWithGcpServiceAccount(
                        "gs://test-bucket/t", Set.of(CredentialContext.Privilege.SELECT))));
    assertThat(firstError.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE);

    // Once the metadata server becomes reachable, vending recovers without restarting the server.
    metadataUp.set(true);
    AccessToken token =
        vendor.vendGcpCredential(
            contextWithGcpServiceAccount(
                "gs://test-bucket/t", Set.of(CredentialContext.Privilege.SELECT)));
    assertThat(token.getTokenValue()).isEqualTo("downscoped-recovered-token");
  }

  @Test
  public void testGcpServiceAccountReusesRefreshedScopedSourceAcrossVends() {
    AtomicInteger loadCount = new AtomicInteger();
    AtomicInteger refreshCount = new AtomicInteger();
    class CountingSourceCredentials extends GoogleCredentials {
      private final boolean scoped;

      CountingSourceCredentials(boolean scoped) {
        this.scoped = scoped;
      }

      @Override
      public boolean createScopedRequired() {
        return !scoped;
      }

      @Override
      public GoogleCredentials createScoped(Collection<String> scopes) {
        return new CountingSourceCredentials(true);
      }

      @Override
      public AccessToken refreshAccessToken() {
        int n = refreshCount.incrementAndGet();
        return new AccessToken("adc-master-token-" + n, new Date(Long.MAX_VALUE));
      }
    }

    FakeImpersonationGoogle google =
        new FakeImpersonationGoogle(
            200,
            "{\"accessToken\": \"impersonated-token\", \"expireTime\": \"2099-01-01T00:00:00Z\"}",
            200,
            "{\"access_token\": \"downscoped-token\", \"expires_in\": 3600,"
                + " \"token_type\": \"Bearer\","
                + " \"issued_token_type\": \"urn:ietf:params:oauth:token-type:access_token\"}");
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            () -> {
              loadCount.incrementAndGet();
              return new CountingSourceCredentials(false);
            },
            () -> google);

    vendor.vendGcpCredential(
        contextWithGcpServiceAccount(
            "gs://test-bucket/data/a", Set.of(CredentialContext.Privilege.SELECT)));
    vendor.vendGcpCredential(
        contextWithGcpServiceAccount(
            "gs://test-bucket/data/b", Set.of(CredentialContext.Privilege.UPDATE)));

    assertThat(loadCount).hasValue(1);
    assertThat(refreshCount).hasValue(1);
    assertThat(google.authHeaders)
        .containsExactly("Bearer adc-master-token-1", null, "Bearer adc-master-token-1", null);
  }

  @Test
  public void testConcurrentMetadataOutageDoesNotSerializeProbes() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch bothLoadsStarted = new CountDownLatch(2);
    GcpCredentialVendor vendor =
        new GcpCredentialVendor(
            new ServerProperties(new Properties()),
            new EncryptedCredentialSecretStore(Optional.empty()),
            null,
            () -> {
              bothLoadsStarted.countDown();
              try {
                release.await(30, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              throw new SocketTimeoutException("metadata probe timed out");
            },
            () -> new MockHttpTransport());
    List<Thread> vends = new ArrayList<>();
    List<BaseException> failures = java.util.Collections.synchronizedList(new ArrayList<>());
    for (String path : List.of("gs://test-bucket/a", "gs://test-bucket/b")) {
      Thread t =
          new Thread(
              () ->
                  failures.add(
                      catchThrowableOfType(
                          BaseException.class,
                          () ->
                              vendor.vendGcpCredential(
                                  contextWithGcpServiceAccount(
                                      path, Set.of(CredentialContext.Privilege.SELECT))))));
      t.start();
      vends.add(t);
    }
    boolean secondProbeStartedWhileFirstIsHeld = bothLoadsStarted.await(3, TimeUnit.SECONDS);
    release.countDown();
    for (Thread t : vends) {
      t.join(30_000);
    }
    assertThat(secondProbeStartedWhileFirstIsHeld).isTrue();
    assertThat(failures)
        .hasSize(2)
        .allSatisfy(e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
  }
}
