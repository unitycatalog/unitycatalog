package io.unitycatalog.server.persist.utils;

import static io.unitycatalog.server.utils.Constants.MANAGED_STORAGE_CATALOG_PREFIX;
import static io.unitycatalog.server.utils.Constants.MANAGED_STORAGE_SCHEMA_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.AzureServicePrincipalRequest;
import io.unitycatalog.server.model.CreateCredentialRequest;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.server.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.secret.EncryptedCredentialSecretStore;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.service.credential.StorageLimits.Extent;
import io.unitycatalog.server.service.credential.StorageLimits.Unit;
import io.unitycatalog.server.service.credential.aws.AwsCredentialVendor;
import io.unitycatalog.server.service.credential.azure.AzureCredentialVendor;
import io.unitycatalog.server.service.credential.gcp.GcpCredentialVendor;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;

public class StorageLocationValidatorTest {

  private static final String STS_BUCKET = "s3://sts-bucket";
  private static final String STATIC_BUCKET = "s3://static-bucket";
  private static final String CUSTOM_S3_BUCKET = "s3://custom-s3-bucket";
  private static final String GCS_BUCKET = "gs://gcs-bucket";
  private static final String CUSTOM_GCS_BUCKET = "gs://custom-gcs-bucket";
  private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/bucket-role";
  private static final Set<CredentialContext.Privilege> READ =
      Set.of(CredentialContext.Privilege.SELECT);
  private static final Set<CredentialContext.Privilege> READ_WRITE =
      Set.of(CredentialContext.Privilege.SELECT, CredentialContext.Privilege.UPDATE);
  private static final EncryptedCredentialSecretStore SECRET_STORE =
      new EncryptedCredentialSecretStore(Optional.of(TestUtils.CREDENTIAL_ENCRYPTION_KEY));

  private final List<AssumeRoleRequest> stsRequests = new ArrayList<>();
  private final CloudCredentialVendor cloudCredentialVendor = cloudCredentialVendor();

  private CloudCredentialVendor cloudCredentialVendor() {
    Properties properties = new Properties();
    // The master role, for aws_iam_role credentials, with no lookup of the environment's region.
    properties.put("aws.region", "us-west-2");
    properties.put("aws.accessKey", "masterKey");
    properties.put("aws.secretKey", "masterSecret");
    properties.put("gcs.bucketPath.0", GCS_BUCKET);
    properties.put("gcs.bucketPath.1", CUSTOM_GCS_BUCKET);
    properties.put("gcs.credentialGenerator.1", "com.example.CustomGenerator");
    properties.put("s3.bucketPath.0", STS_BUCKET);
    properties.put("s3.region.0", "us-west-2");
    properties.put("s3.awsRoleArn.0", ROLE_ARN);
    properties.put("s3.accessKey.0", "accessKey0");
    properties.put("s3.secretKey.0", "secretKey0");
    properties.put("s3.bucketPath.1", STATIC_BUCKET);
    properties.put("s3.region.1", "us-west-2");
    properties.put("s3.accessKey.1", "accessKey1");
    properties.put("s3.secretKey.1", "secretKey1");
    properties.put("s3.sessionToken.1", "sessionToken1");
    properties.put("s3.bucketPath.2", CUSTOM_S3_BUCKET);
    properties.put("s3.region.2", "us-west-2");
    properties.put("s3.awsRoleArn.2", ROLE_ARN);
    properties.put("s3.credentialGenerator.2", "com.example.CustomGenerator");
    ServerProperties serverProperties = new ServerProperties(properties);

    StsClient stsClient = mock(StsClient.class);
    when(stsClient.assumeRole(any(AssumeRoleRequest.class)))
        .thenAnswer(
            invocation -> {
              stsRequests.add(invocation.getArgument(0));
              return AssumeRoleResponse.builder()
                  .credentials(
                      Credentials.builder()
                          .accessKeyId("vendedKey")
                          .secretAccessKey("vendedSecret")
                          .sessionToken("vendedToken")
                          .expiration(Instant.now().plusSeconds(3600))
                          .build())
                  .build();
            });
    StsClientBuilder stsClientBuilder = mock(StsClientBuilder.class);
    when(stsClientBuilder.region(any())).thenReturn(stsClientBuilder);
    when(stsClientBuilder.credentialsProvider(any())).thenReturn(stsClientBuilder);
    when(stsClientBuilder.build()).thenReturn(stsClient);
    return new CloudCredentialVendor(
        new AwsCredentialVendor(serverProperties, () -> stsClientBuilder),
        new AzureCredentialVendor(serverProperties),
        new GcpCredentialVendor(serverProperties));
  }

  private StorageLocationValidator validatorFor(Optional<CredentialDAO> credential) {
    return new StorageLocationValidator(
        cloudCredentialVendor,
        (session, location) ->
            credential
                .<CoveringCredential>map(CoveringCredential.Covered::new)
                .orElseGet(CoveringCredential.NotCovered::new),
        () -> Unit.UTF16_CODE_UNITS);
  }

  private static Optional<BaseException> rootRejection(
      StorageLocationValidator validator, NormalizedURL root, String prefix) {
    try {
      if (prefix.equals(MANAGED_STORAGE_CATALOG_PREFIX)) {
        validator.validateCatalogStorageRoot(null, root);
      } else {
        validator.validateSchemaStorageRoot(null, root);
      }
      return Optional.empty();
    } catch (BaseException e) {
      assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
      return Optional.of(e);
    }
  }

  /** Every kind of managed location the server creates under a catalog or schema root. */
  private static Stream<NormalizedURL> managedLocationsUnder(NormalizedURL root, String prefix) {
    UUID id = UUID.randomUUID();
    NormalizedURL container =
        prefix.equals(MANAGED_STORAGE_CATALOG_PREFIX)
            ? ExternalLocationUtils.getManagedLocationForCatalog(root, id)
            : ExternalLocationUtils.getManagedLocationForSchema(root, id);
    NormalizedURL model = ExternalLocationUtils.getManagedLocationForModel(container, id);
    return Stream.of(
        ExternalLocationUtils.getManagedLocationForTable(container, id),
        ExternalLocationUtils.getManagedLocationForVolume(container, id),
        model,
        ExternalLocationUtils.getManagedLocationForModelVersion(model, id));
  }

  private static final String FIRST_COMMIT = "/_delta_log/00000000000000000000.json";

  private static final String TEMPORARY_SIDECAR =
      "/_delta_log/_sidecars/.00000000000000000010.checkpoint.0000000001.0000000002."
          + "3a0d65cd-4056-49b8-937b-95f9e3ee90e5.parquet.8f14e45f-ceea-467a-9575-6a3cbe1a4e5c.tmp";

  /**
   * The longest object name under the managed locations of a root: a temporary checkpoint sidecar
   * of a managed table, or a file directly under each other managed location.
   */
  private static int longestObjectNameUnder(NormalizedURL root, String prefix) {
    List<NormalizedURL> locations = managedLocationsUnder(root, prefix).toList();
    return Stream.concat(
            Stream.of(locations.get(0) + TEMPORARY_SIDECAR),
            locations.stream().skip(1).map(location -> location + "/x"))
        .mapToInt(name -> StorageLimits.objectName(NormalizedURL.from(name)).length())
        .max()
        .getAsInt();
  }

  private boolean canVend(NormalizedURL location, Optional<CredentialDAO> credential) {
    return canVend(location, READ_WRITE, credential);
  }

  private boolean canVend(
      NormalizedURL location,
      Set<CredentialContext.Privilege> privileges,
      Optional<CredentialDAO> credential) {
    try {
      cloudCredentialVendor.vendCredential(
          CredentialContext.create(location, privileges, credential));
      return true;
    } catch (BaseException e) {
      assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
      return false;
    }
  }

  private void assertAcceptedExactlyWhenVendable(
      String bucket, String prefix, Optional<CredentialDAO> credential) {
    StorageLocationValidator validator = validatorFor(credential);
    List<Integer> accepted =
        IntStream.rangeClosed(1, 600)
            .filter(
                length -> {
                  NormalizedURL root = NormalizedURL.from(bucket + "/" + "r".repeat(length));
                  boolean vendable =
                      managedLocationsUnder(root, prefix).allMatch(l -> canVend(l, credential));
                  boolean isAccepted = rootRejection(validator, root, prefix).isEmpty();
                  assertThat(isAccepted)
                      .as("root path of %d characters", length)
                      .isEqualTo(vendable);
                  return isAccepted;
                })
            .boxed()
            .toList();
    assertThat(accepted).isNotEmpty();
    int longestAccepted = accepted.get(accepted.size() - 1);
    assertThat(longestAccepted).isLessThan(600);
    assertThat(accepted).hasSize(longestAccepted);
  }

  @ParameterizedTest
  @ValueSource(strings = {MANAGED_STORAGE_CATALOG_PREFIX, MANAGED_STORAGE_SCHEMA_PREFIX})
  public void testAwsRootIsAcceptedExactlyWhenEveryManagedLocationCanBeVended(String prefix) {
    assertAcceptedExactlyWhenVendable(STS_BUCKET, prefix, Optional.empty());

    // AWS STS: "The plaintext that you use for both inline and managed session policies can't
    // exceed 2,048 characters." (API_AssumeRole, checked 2026-11-21). Each root character adds
    // five to the policy, so the longest policy sent is within five of the limit.
    assertThat(stsRequests).isNotEmpty();
    assertThat(stsRequests.stream().mapToInt(r -> r.policy().length()).max().getAsInt())
        .isBetween(2044, 2048);
  }

  @Test
  public void testAwsIamRoleCredentialRootIsAcceptedExactlyWhenEveryManagedLocationCanBeVended() {
    CredentialDAO awsIamRole =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("role-credential")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN)),
            "test-user",
            SECRET_STORE);
    assertAcceptedExactlyWhenVendable(
        "s3://external-bucket", MANAGED_STORAGE_CATALOG_PREFIX, Optional.of(awsIamRole));
  }

  /**
   * External tables, volumes and locations are written to as well as read, so a location given in a
   * request is accepted exactly when a read/write vend for it succeeds, also where a read vend
   * alone would.
   */
  @Test
  public void testRequestLocationNeedsItsReadWritePolicyToFit() {
    CredentialDAO awsIamRole =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("role-credential")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN)),
            "test-user",
            SECRET_STORE);
    StorageLocationValidator validator = validatorFor(Optional.empty());
    List<Integer> readOnlyLengths =
        IntStream.rangeClosed(1, 600)
            .filter(
                length -> {
                  NormalizedURL location =
                      NormalizedURL.from(STS_BUCKET + "/" + "r".repeat(length));
                  NormalizedURL url =
                      NormalizedURL.from("s3://external-bucket/" + "r".repeat(length));
                  boolean writable = canVend(location, READ_WRITE, Optional.empty());
                  assertThat(
                          accepts(
                              () ->
                                  validator.validateLocation(
                                      null, location, 2048, Extent.OBJECT_OR_PREFIX)))
                      .as("location path of %d characters", length)
                      .isEqualTo(writable);
                  assertThat(
                          accepts(
                              () ->
                                  validator.validateExternalLocationUrl(
                                      url, 2048, Optional.of(awsIamRole))))
                      .as("external location URL path of %d characters", length)
                      .isEqualTo(canVend(url, READ_WRITE, Optional.of(awsIamRole)));
                  assertThat(
                          accepts(
                              () -> validator.validateExternalLocationCredential(url, awsIamRole)))
                      .as("credential change for a URL path of %d characters", length)
                      .isEqualTo(canVend(url, READ_WRITE, Optional.of(awsIamRole)));
                  return canVend(location, READ, Optional.empty()) && !writable;
                })
            .boxed()
            .toList();

    assertThat(readOnlyLengths).isNotEmpty();
  }

  private static boolean accepts(Runnable validation) {
    try {
      validation.run();
      return true;
    } catch (BaseException e) {
      assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
      return false;
    }
  }

  @Test
  public void testTooLongAwsSessionPolicyIsRejectedWithoutCallingSts() {
    NormalizedURL location = NormalizedURL.from(STS_BUCKET + "/" + "r".repeat(600));

    assertThatThrownBy(
            () ->
                cloudCredentialVendor.vendCredential(
                    CredentialContext.create(location, READ_WRITE, Optional.empty())))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("its AWS STS session policy is")
        .hasMessageContaining("and the limit is 2048")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    assertThat(stsRequests).isEmpty();
  }

  @Test
  public void testS3CompatibleStorageIsLimitedOnlyByTheColumn() {
    CredentialDAO s3Compatible =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("compat-credential")
                .purpose(CredentialPurpose.STORAGE)
                .s3CompatibleAccessKey(
                    new S3CompatibleAccessKeyRequest()
                        .accessKeyId("key-id")
                        .secretAccessKey("key-value")
                        .roleArn(ROLE_ARN)),
            "test-user",
            SECRET_STORE);
    NormalizedURL root = NormalizedURL.from("s3://compat-bucket/" + "r".repeat(1500));

    assertThat(
            rootRejection(
                validatorFor(Optional.of(s3Compatible)), root, MANAGED_STORAGE_CATALOG_PREFIX))
        .isEmpty();
  }

  @Test
  public void testStaticS3BucketIsLimitedByTheObjectKeyLength() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    int longestAccepted =
        IntStream.rangeClosed(1, 1100)
            .filter(
                length ->
                    rootRejection(
                            validator,
                            NormalizedURL.from(STATIC_BUCKET + "/" + "r".repeat(length)),
                            MANAGED_STORAGE_CATALOG_PREFIX)
                        .isEmpty())
            .max()
            .getAsInt();
    NormalizedURL longestRoot =
        NormalizedURL.from(STATIC_BUCKET + "/" + "r".repeat(longestAccepted));

    // S3: object keys are "a maximum length of 1,024 bytes" (Amazon S3 object keys, checked
    // 2026-11-21). The longest object under the managed locations fits exactly.
    assertThat(longestObjectNameUnder(longestRoot, MANAGED_STORAGE_CATALOG_PREFIX)).isEqualTo(1024);
    assertThat(
            rootRejection(
                validator,
                NormalizedURL.from(STATIC_BUCKET + "/" + "r".repeat(longestAccepted + 1)),
                MANAGED_STORAGE_CATALOG_PREFIX))
        .get()
        .extracting(Throwable::getMessage)
        .isEqualTo(
            "Storage root is too long. For the location of a managed table under it, the S3"
                + " object key names of its temporary Delta checkpoint sidecar files have 1025"
                + " bytes, and the limit is 1024.");
  }

  @Test
  public void testAzureBlobNamesAreCountedInCharacters() {
    String container = "abfss://container@account.dfs.core.windows.net/";
    StorageLocationValidator validator = validatorFor(Optional.empty());
    int longestAccepted =
        IntStream.rangeClosed(1, 1100)
            .filter(
                length ->
                    rootRejection(
                            validator,
                            NormalizedURL.from(container + "é".repeat(length)),
                            MANAGED_STORAGE_SCHEMA_PREFIX)
                        .isEmpty())
            .max()
            .getAsInt();
    NormalizedURL longestRoot = NormalizedURL.from(container + "é".repeat(longestAccepted));

    // Azure: "A blob name ... cannot be more than 1,024 characters long" (Naming and Referencing
    // Containers, Blobs, and Metadata, checked 2026-11-21).
    assertThat(longestObjectNameUnder(longestRoot, MANAGED_STORAGE_SCHEMA_PREFIX)).isEqualTo(1024);
  }

  @Test
  public void testAzurePathSegmentsAreLimited() {
    String container = "abfss://container@account.dfs.core.windows.net/";
    StorageLocationValidator validator = validatorFor(Optional.empty());
    int mostSegmentsAccepted =
        IntStream.rangeClosed(1, 300)
            .filter(
                segments ->
                    rootRejection(
                            validator,
                            NormalizedURL.from(
                                container + String.join("/", Collections.nCopies(segments, "s"))),
                            MANAGED_STORAGE_CATALOG_PREFIX)
                        .isEmpty())
            .max()
            .getAsInt();
    // Azure: "the number of path segments comprising the blob name cannot exceed 254" (Naming and
    // Referencing Containers, Blobs, and Metadata, checked 2026-11-21). The deepest managed
    // location under a catalog root, __unitystorage/catalogs/<id>/models/<id>/versions/<id>, adds
    // seven segments, and a blob under it one more.
    assertThat(mostSegmentsAccepted + 7 + 1).isEqualTo(254);
  }

  private void assertStorageRootTooLong(
      String storageRoot, String prefix, int rootBytes, int maxRootBytes) {
    assertThat(
            rootRejection(validatorFor(Optional.empty()), NormalizedURL.from(storageRoot), prefix))
        .get()
        .extracting(Throwable::getMessage)
        .asString()
        .startsWith(
            String.format(
                "Storage root is %d bytes long in UTF-8, but it can be at most %d bytes",
                rootBytes, maxRootBytes));
  }

  private void assertStorageRootAccepted(String storageRoot, String prefix) {
    assertThat(
            rootRejection(validatorFor(Optional.empty()), NormalizedURL.from(storageRoot), prefix))
        .isEmpty();
  }

  @Test
  public void testManagedLocationsUnderTheLongestStorageRootFitTheirColumns() {
    UUID id = UUID.randomUUID();
    String bucket = "s3://bucket/";

    String catalogRoot = bucket + "c".repeat(1942 - bucket.length());
    assertStorageRootAccepted(catalogRoot, MANAGED_STORAGE_CATALOG_PREFIX);
    NormalizedURL catalogLocation =
        ExternalLocationUtils.getManagedLocationForCatalog(NormalizedURL.from(catalogRoot), id);
    assertThat(ExternalLocationUtils.getManagedLocationForVolume(catalogLocation, id).toString())
        .hasSize(2048);
    assertStorageRootTooLong(catalogRoot + "c", MANAGED_STORAGE_CATALOG_PREFIX, 1943, 1942);

    String schemaRoot = bucket + "s".repeat(1943 - bucket.length());
    assertStorageRootAccepted(schemaRoot, MANAGED_STORAGE_SCHEMA_PREFIX);
    NormalizedURL schemaLocation =
        ExternalLocationUtils.getManagedLocationForSchema(NormalizedURL.from(schemaRoot), id);
    assertThat(ExternalLocationUtils.getManagedLocationForVolume(schemaLocation, id).toString())
        .hasSize(2048);
    assertStorageRootTooLong(schemaRoot + "s", MANAGED_STORAGE_SCHEMA_PREFIX, 1944, 1943);

    String twoByteCharacters = "é".repeat((1942 - bucket.length()) / 2);
    assertStorageRootAccepted(bucket + twoByteCharacters, MANAGED_STORAGE_CATALOG_PREFIX);
    assertStorageRootTooLong(
        bucket + twoByteCharacters + "é", MANAGED_STORAGE_CATALOG_PREFIX, 1944, 1942);
  }

  @Test
  public void testExplicitLocationIsCheckedInCharacters() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    String bucket = "file:///tmp/";
    NormalizedURL longest = NormalizedURL.from(bucket + "é".repeat(2048 - bucket.length()));

    // The columns count characters, so a location that fits in characters but not in bytes is
    // still accepted, as on main.
    assertThatCode(() -> validator.validateLocation(null, longest, 2048, Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null, NormalizedURL.from(longest + "é"), 2048, Extent.OBJECT_OR_PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage("Storage location is too long: it is 2049 characters, and the limit is 2048.");
  }

  @Test
  public void testExplicitLocationIsCountedTheWayTheDatabaseCountsIt() {
    // An emoji is one code point and two UTF-16 code units.
    String emoji = new String(Character.toChars(0x1F600));
    NormalizedURL url = NormalizedURL.from("s3://bucket/" + emoji.repeat(122));
    StorageLocationValidator codePoints =
        new StorageLocationValidator(
            cloudCredentialVendor,
            (session, location) -> new CoveringCredential.NotCovered(),
            () -> Unit.CODE_POINTS);

    assertThatCode(() -> codePoints.validateExternalLocationUrl(url, 255, Optional.empty()))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                codePoints.validateExternalLocationUrl(
                    NormalizedURL.from(url + "a".repeat(122)), 255, Optional.empty()))
        .isInstanceOf(BaseException.class)
        .hasMessage("Storage location is too long: it is 256 characters, and the limit is 255.");
    assertThatThrownBy(
            () ->
                validatorFor(Optional.empty())
                    .validateExternalLocationUrl(url, 255, Optional.empty()))
        .isInstanceOf(BaseException.class)
        .hasMessage("Storage location is too long: it is 256 characters, and the limit is 255.");
  }

  @Test
  public void testManagedLocationIsCheckedInBytes() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    String bucket = "file:///tmp/";
    NormalizedURL longest = NormalizedURL.from(bucket + "é".repeat((2048 - bucket.length()) / 2));

    assertThatCode(() -> validator.validateManagedLocation(null, longest, 2048, Extent.PREFIX))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateManagedLocation(
                    null, NormalizedURL.from(longest + "é"), 2048, Extent.PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: it is 2050 bytes in UTF-8, and the limit is 2048.");
  }

  @Test
  public void testRegisteredModelIsRejectedWhenItsVersionsCannotFit() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    String container = "abfss://container@account.dfs.core.windows.net/";
    UUID id = UUID.randomUUID();
    int longestAccepted =
        IntStream.rangeClosed(1, 1100)
            .filter(
                length -> {
                  try {
                    validator.validateModelLocation(
                        null, NormalizedURL.from(container + "m".repeat(length)));
                    return true;
                  } catch (BaseException e) {
                    return false;
                  }
                })
            .max()
            .getAsInt();
    NormalizedURL version =
        ExternalLocationUtils.getManagedLocationForModelVersion(
            NormalizedURL.from(container + "m".repeat(longestAccepted)), id);
    assertThat(StorageLimits.objectName(version).length() + "/x".length()).isEqualTo(1024);
    assertThatThrownBy(
            () ->
                validator.validateModelLocation(
                    null, NormalizedURL.from(container + "m".repeat(longestAccepted + 1))))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Registered model location is too long. For the location of a model version under"
                + " it, Azure blob names under it have at least 1025 characters, and the limit is"
                + " 1024.");
  }

  @Test
  public void testOnlyASingleFileRequestLocationMayNameAnS3Object() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    // An external table can be a single file, so a location given in a request only has to be a
    // valid key itself. S3: object keys are "a maximum length of 1,024 bytes" (Amazon S3 object
    // keys, checked 2026-11-21).
    NormalizedURL file = NormalizedURL.from(STATIC_BUCKET + "/" + "a".repeat(1020) + ".csv");
    assertThat(StorageLimits.objectName(file)).hasSize(1024);

    assertThatCode(() -> validator.validateLocation(null, file, 2048, Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null,
                    NormalizedURL.from(STATIC_BUCKET + "/" + "a".repeat(1021) + ".csv"),
                    2048,
                    Extent.OBJECT_OR_PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: its S3 object key name has 1025 bytes, and the limit"
                + " is 1024.");
    // A file has to fit under a managed location or a request location that is a directory.
    String noRoomForAFile =
        "Storage location is too long: S3 object key names under it have at least 1026"
            + " bytes, and the limit is 1024.";
    assertThatThrownBy(() -> validator.validateManagedLocation(null, file, 2048, Extent.PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(noRoomForAFile);
    assertThatThrownBy(() -> validator.validateLocation(null, file, 2048, Extent.PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(noRoomForAFile);
    NormalizedURL directory = NormalizedURL.from(STATIC_BUCKET + "/" + "a".repeat(1022));
    assertThat(StorageLimits.objectName(directory)).hasSize(1022);
    assertThatCode(() -> validator.validateLocation(null, directory, 2048, Extent.PREFIX))
        .doesNotThrowAnyException();
  }

  @Test
  public void testOnlyASingleFileRequestLocationMayNameAnAzureBlob() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    String container = "abfss://container@account.dfs.core.windows.net/";
    NormalizedURL deepest =
        NormalizedURL.from(container + String.join("/", Collections.nCopies(254, "s")));
    NormalizedURL longest = NormalizedURL.from(container + "b".repeat(1024));

    assertThatCode(() -> validator.validateLocation(null, deepest, 2048, Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null, NormalizedURL.from(deepest + "/s"), 2048, Extent.OBJECT_OR_PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: its Azure blob name has 255 path segments, and the"
                + " limit is 254.");
    assertThatCode(() -> validator.validateLocation(null, longest, 2048, Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null, NormalizedURL.from(longest + "b"), 2048, Extent.OBJECT_OR_PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: its Azure blob name has 1025 characters, and the limit"
                + " is 1024.");

    // A directory needs room for one more segment and "/x".
    assertThatThrownBy(() -> validator.validateLocation(null, deepest, 2048, Extent.PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: Azure blob names under it have at least 255 path"
                + " segments, and the limit is 254.");
    NormalizedURL deepestDirectory =
        NormalizedURL.from(container + String.join("/", Collections.nCopies(253, "s")));
    assertThatCode(() -> validator.validateLocation(null, deepestDirectory, 2048, Extent.PREFIX))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null, NormalizedURL.from(container + "b".repeat(1023)), 2048, Extent.PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: Azure blob names under it have at least 1025"
                + " characters, and the limit is 1024.");
    assertThatCode(
            () ->
                validator.validateLocation(
                    null, NormalizedURL.from(container + "b".repeat(1022)), 2048, Extent.PREFIX))
        .doesNotThrowAnyException();
  }

  /**
   * A client may write a location's path as given or decode its escapes, so an escape counts as the
   * three characters it is written with, and an escaped slash splits a path segment.
   */
  @Test
  public void testEscapesCountAsWrittenAndEscapedSlashesSplitSegments() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    String container = "abfss://container@account.dfs.core.windows.net/";
    NormalizedURL longest = NormalizedURL.from(container + "%41".repeat(341) + "b");
    NormalizedURL deepest =
        NormalizedURL.from(container + String.join("%2F", Collections.nCopies(254, "s")));

    assertThatCode(() -> validator.validateLocation(null, longest, 8192, Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null, NormalizedURL.from(longest + "b"), 8192, Extent.OBJECT_OR_PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: its Azure blob name has 1025 characters, and the limit"
                + " is 1024.");
    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null,
                    NormalizedURL.from(STATIC_BUCKET + "/" + "%C3%A9".repeat(171)),
                    8192,
                    Extent.OBJECT_OR_PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: its S3 object key name has 1026 bytes, and the limit"
                + " is 1024.");
    assertThatCode(() -> validator.validateLocation(null, deepest, 8192, Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null, NormalizedURL.from(deepest + "%2Fs"), 8192, Extent.OBJECT_OR_PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: its Azure blob name has 255 path segments, and the"
                + " limit is 254.");
  }

  @Test
  public void testExternalLocationNeedsRoomForAFileUnderIt() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    String container = "abfss://container@account.dfs.core.windows.net/";

    assertThatCode(
            () ->
                validator.validateExternalLocationUrl(
                    NormalizedURL.from(container + "b".repeat(1022)), 2048, Optional.empty()))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateExternalLocationUrl(
                    NormalizedURL.from(container + "b".repeat(1023)), 2048, Optional.empty()))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: Azure blob names under it have at least 1025"
                + " characters, and the limit is 1024.");
  }

  private static final String MANIFEST_LIST =
      "/metadata/snap-9223372036854775807-1-3a0d65cd-4056-49b8-937b-95f9e3ee90e5.avro";

  private static Stream<Arguments> tableFiles() {
    return Stream.of(
        Arguments.of(
            Extent.ICEBERG_TABLE, MANIFEST_LIST, "names of its Iceberg manifest lists have"),
        Arguments.of(Extent.DELTA_TABLE, FIRST_COMMIT, "name of its first Delta commit file has"),
        Arguments.of(
            Extent.MANAGED_DELTA_TABLE,
            TEMPORARY_SIDECAR,
            "names of its temporary Delta checkpoint sidecar files have"));
  }

  @ParameterizedTest
  @MethodSource("tableFiles")
  public void testTablesLeaveRoomForTheirLongestFile(Extent extent, String file, String files) {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    // The longest table location under which the file's object key is 1,024 bytes.
    NormalizedURL longest =
        NormalizedURL.from(STATIC_BUCKET + "/" + "t".repeat(1024 - file.length()));
    assertThat(StorageLimits.objectName(NormalizedURL.from(longest + file))).hasSize(1024);

    assertThatCode(() -> validator.validateLocation(null, longest, 2048, extent))
        .doesNotThrowAnyException();
    assertThatCode(() -> validator.validateManagedLocation(null, longest, 2048, extent))
        .doesNotThrowAnyException();
    NormalizedURL tooLong = NormalizedURL.from(longest + "t");
    String noRoom =
        "Storage location is too long: the S3 object key "
            + files
            + " 1025 bytes, and the limit"
            + " is 1024.";
    assertThatThrownBy(() -> validator.validateLocation(null, tooLong, 2048, extent))
        .isInstanceOf(BaseException.class)
        .hasMessage(noRoom);
    assertThatThrownBy(() -> validator.validateManagedLocation(null, tooLong, 2048, extent))
        .isInstanceOf(BaseException.class)
        .hasMessage(noRoom);
    assertThatCode(() -> validator.validateLocation(null, tooLong, 2048, Extent.PREFIX))
        .doesNotThrowAnyException();

    // The file adds a path segment for each directory it is in.
    long fileSegments = file.chars().filter(c -> c == '/').count();
    String container = "abfss://container@account.dfs.core.windows.net/";
    NormalizedURL deepest =
        NormalizedURL.from(container + "s/".repeat(253 - (int) fileSegments) + "s");
    assertThatCode(() -> validator.validateLocation(null, deepest, 2048, extent))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateLocation(null, NormalizedURL.from(deepest + "/s"), 2048, extent))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Storage location is too long: the Azure blob "
                + files
                + " 255 path segments, and the limit is 254.");
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3:a/b", "gs:a/b", "abfss:a/b"})
  public void testOpaqueCloudRootIsRejected(String root) {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    for (String prefix : List.of(MANAGED_STORAGE_CATALOG_PREFIX, MANAGED_STORAGE_SCHEMA_PREFIX)) {
      assertThat(rootRejection(validator, NormalizedURL.from(root), prefix))
          .get()
          .extracting(Throwable::getMessage)
          .asString()
          .startsWith("Invalid storage location: ");
    }
  }

  @ParameterizedTest
  @EnumSource(DataSourceFormat.class)
  public void testOnlyDeltaAndIcebergTablesAreAlwaysDirectories(DataSourceFormat format) {
    Extent expected =
        switch (format) {
          case DELTA -> Extent.DELTA_TABLE;
          case ICEBERG -> Extent.ICEBERG_TABLE;
          default -> Extent.OBJECT_OR_PREFIX;
        };
    assertThat(Extent.ofTable(format)).isEqualTo(expected);
    assertThat(Extent.ofTable(null)).isEqualTo(Extent.OBJECT_OR_PREFIX);
  }

  @Test
  public void testS3BucketsTheServerDoesNotVendForAreOnlyLimitedByTheColumn() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    String path = "/" + "r".repeat(1100);

    // A custom generator vends credentials its own way, and the server vends none for a bucket it
    // has no configuration for.
    for (String bucket : List.of(CUSTOM_S3_BUCKET, "s3://unconfigured-bucket")) {
      assertThat(
              rootRejection(
                  validator, NormalizedURL.from(bucket + path), MANAGED_STORAGE_CATALOG_PREFIX))
          .as(bucket)
          .isEmpty();
    }
    assertThat(
            rootRejection(
                validator, NormalizedURL.from(STS_BUCKET + path), MANAGED_STORAGE_CATALOG_PREFIX))
        .isPresent();
  }

  @Test
  public void testFailingCredentialLookupLeavesAzureLimitsChecked() {
    StorageLocationValidator validator =
        new StorageLocationValidator(
            cloudCredentialVendor,
            (session, location) -> {
              throw new BaseException(ErrorCode.INTERNAL, "The lookup failed");
            },
            () -> Unit.UTF16_CODE_UNITS);

    // Azure vends without a storage credential, so its limits don't depend on the lookup.
    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null,
                    NormalizedURL.from(
                        "abfss://container@account.dfs.core.windows.net/" + "a".repeat(1100)),
                    2048,
                    Extent.OBJECT_OR_PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("its Azure blob name has 1100 characters");
  }

  @Test
  public void testFailingCredentialLookupIsReported() {
    StorageLocationValidator validator =
        new StorageLocationValidator(
            cloudCredentialVendor,
            (session, location) -> {
              throw new BaseException(
                  ErrorCode.INTERNAL, "More than one external location with URL exist.");
            },
            () -> Unit.UTF16_CODE_UNITS);
    NormalizedURL location = NormalizedURL.from(STS_BUCKET + "/data");

    assertThatThrownBy(() -> validator.validateLocation(null, location, 2048, Extent.PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage("More than one external location with URL exist.");
    assertThatThrownBy(() -> validator.validateCatalogStorageRoot(null, location))
        .isInstanceOf(BaseException.class)
        .hasMessage("More than one external location with URL exist.");
  }

  @Test
  public void testDeletedCredentialLeavesCloudLimitsToTheVend() {
    StorageLocationValidator validator =
        new StorageLocationValidator(
            cloudCredentialVendor,
            (session, location) -> new CoveringCredential.Deleted(),
            () -> Unit.UTF16_CODE_UNITS);
    NormalizedURL root = NormalizedURL.from(STS_BUCKET + "/" + "r".repeat(600));

    assertThat(rootRejection(validator, root, MANAGED_STORAGE_CATALOG_PREFIX)).isEmpty();
    assertThatCode(
            () ->
                validator.validateLocation(
                    null,
                    NormalizedURL.from("file:///tmp/" + "f".repeat(600)),
                    2048,
                    Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
    // With the credential resolved, the same root is too long.
    assertThat(rootRejection(validatorFor(Optional.empty()), root, MANAGED_STORAGE_CATALOG_PREFIX))
        .isPresent();
  }

  /** The GCS object name limit holds for any credential, so a deleted one doesn't skip it. */
  @Test
  public void testDeletedCredentialStillChecksTheGcsObjectName() {
    StorageLocationValidator validator =
        new StorageLocationValidator(
            cloudCredentialVendor,
            (session, location) -> new CoveringCredential.Deleted(),
            () -> Unit.UTF16_CODE_UNITS);
    NormalizedURL longest = NormalizedURL.from(GCS_BUCKET + "/" + "g".repeat(1022));
    NormalizedURL tooLong = NormalizedURL.from(GCS_BUCKET + "/" + "g".repeat(1023));
    String rejection =
        "Storage location is too long: GCS object names under it have at least 1025 bytes, and"
            + " the limit is 1024.";

    assertThatCode(() -> validator.validateLocation(null, longest, 2048, Extent.PREFIX))
        .doesNotThrowAnyException();
    assertThatThrownBy(() -> validator.validateLocation(null, tooLong, 2048, Extent.PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessage(rejection);
    assertThatCode(() -> validator.validateExternalLocationUrl(longest, 2048, Optional.empty()))
        .doesNotThrowAnyException();
    assertThatThrownBy(() -> validator.validateExternalLocationUrl(tooLong, 2048, Optional.empty()))
        .isInstanceOf(BaseException.class)
        .hasMessage(rejection);
    assertThat(
            rootRejection(
                validator,
                NormalizedURL.from(GCS_BUCKET + "/" + "g".repeat(900)),
                MANAGED_STORAGE_CATALOG_PREFIX))
        .get()
        .extracting(Throwable::getMessage)
        .asString()
        .contains("GCS object names");
    // The access boundary condition depends on the credential, so it is left to the vend.
    assertThat(
            rootRejection(
                validatorFor(Optional.empty()),
                NormalizedURL.from(GCS_BUCKET + "/" + "g".repeat(600)),
                MANAGED_STORAGE_CATALOG_PREFIX))
        .get()
        .extracting(Throwable::getMessage)
        .asString()
        .contains("GCS access boundary condition");
    assertThat(
            rootRejection(
                validator,
                NormalizedURL.from(GCS_BUCKET + "/" + "g".repeat(600)),
                MANAGED_STORAGE_CATALOG_PREFIX))
        .isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3:///", "gs:///"})
  public void testRootWithoutABucketIsRejected(String root) {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    for (String prefix : List.of(MANAGED_STORAGE_CATALOG_PREFIX, MANAGED_STORAGE_SCHEMA_PREFIX)) {
      assertThat(rootRejection(validator, NormalizedURL.from(root), prefix))
          .get()
          .extracting(Throwable::getMessage)
          .asString()
          .startsWith("Invalid storage location: ");
    }
  }

  @Test
  public void testExternalLocationWithForceDeletedCredentialIsLimitedOnlyByTheColumn() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    // The server assumes its own role for this bucket, and the read policy of this URL is too long.
    NormalizedURL url = NormalizedURL.from(STS_BUCKET + "/" + "r".repeat(600));
    CredentialDAO awsIamRole =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("role-credential")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN)),
            "test-user",
            SECRET_STORE);

    assertThatCode(() -> validator.validateExternalLocationUrl(url, 2048, Optional.empty()))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () -> validator.validateExternalLocationUrl(url, 2048, Optional.of(awsIamRole)))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("its AWS STS session policy is");
    assertThatThrownBy(
            () ->
                validator.validateExternalLocationUrl(
                    NormalizedURL.from(STS_BUCKET + "/" + "r".repeat(2048)),
                    2048,
                    Optional.empty()))
        .isInstanceOf(BaseException.class)
        .hasMessageStartingWith("Storage location is too long: it is ");
  }

  @Test
  public void testCredentialChangeChecksOnlyTheLimitsThatDependOnTheCredential() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    CredentialDAO awsIamRole =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("role-credential")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN)),
            "test-user",
            SECRET_STORE);
    // Each URL breaks a limit that depends on the URL alone: the column, the Azure blob name, the
    // GCS object name, or the shape of a cloud URL.
    List<String> urls =
        List.of(
            "s3://external-bucket/" + "c".repeat(240),
            "abfss://container@account.dfs.core.windows.net/" + "a".repeat(1100),
            "gs://gcs-bucket/" + "g".repeat(1100),
            "s3:/a/b");
    for (String url : urls) {
      NormalizedURL location = NormalizedURL.from(url);
      assertThat(
              accepts(
                  () ->
                      validator.validateExternalLocationUrl(
                          location, 255, Optional.of(awsIamRole))))
          .as(url)
          .isFalse();
      assertThatCode(() -> validator.validateExternalLocationCredential(location, awsIamRole))
          .as(url)
          .doesNotThrowAnyException();
    }

    NormalizedURL policyExpanding = NormalizedURL.from("s3://external-bucket/" + "*".repeat(100));
    assertThatThrownBy(
            () -> validator.validateExternalLocationCredential(policyExpanding, awsIamRole))
        .isInstanceOf(BaseException.class)
        .hasMessageStartingWith("Storage location is too long: its AWS STS session policy is");
    assertThat(stsRequests).isEmpty();
  }

  @Test
  public void testCredentialChangeToAGcpKeyChecksItsAccessBoundary() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    CredentialDAO gcpKey =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("gcp-key-credential")
                .purpose(CredentialPurpose.STORAGE)
                .gcpServiceAccountKey(
                    new GcpServiceAccountKeyRequest()
                        .email("uc-test@my-project.iam.gserviceaccount.com")
                        .privateKeyId("key-id-1")
                        .privateKey(TestUtils.generatePkcs8PrivateKeyPem())),
            "test-user",
            SECRET_STORE);

    assertThatCode(
            () ->
                validator.validateExternalLocationCredential(
                    NormalizedURL.from("gs://keyed-bucket/" + "g".repeat(500)), gcpKey))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                validator.validateExternalLocationCredential(
                    NormalizedURL.from("gs://keyed-bucket/" + "g".repeat(700)), gcpKey))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("its GCS access boundary condition is");
  }

  @Test
  public void testGcsObjectNamesAreCountedInBytes() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    // An unconfigured bucket builds no access boundary, so only the object name limit applies.
    String bucket = "gs://unconfigured-bucket/";
    String threeByteCharacter = "資";
    int longestAccepted =
        IntStream.rangeClosed(1, 400)
            .filter(
                length -> {
                  try {
                    validator.validateLocation(
                        null,
                        NormalizedURL.from(bucket + threeByteCharacter.repeat(length)),
                        2048,
                        Extent.OBJECT_OR_PREFIX);
                    return true;
                  } catch (BaseException e) {
                    assertThat(e).hasMessageContaining("its GCS object name has");
                    return false;
                  }
                })
            .max()
            .getAsInt();
    // GCS: object names are "1-1024 bytes when UTF-8 encoded" (Objects, checked 2026-11-21).
    assertThat(3 * longestAccepted).isBetween(1022, 1024);
  }

  @Test
  public void testGcsConditionIsCheckedOnlyWhenTheVendBuildsOne() {
    StorageLocationValidator validator = validatorFor(Optional.empty());
    String path = "/" + "g".repeat(700);

    assertThatThrownBy(
            () ->
                validator.validateLocation(
                    null, NormalizedURL.from(GCS_BUCKET + path), 2048, Extent.OBJECT_OR_PREFIX))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("its GCS access boundary condition is");
    assertThatCode(
            () ->
                validator.validateLocation(
                    null,
                    NormalizedURL.from(CUSTOM_GCS_BUCKET + path),
                    2048,
                    Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
    // A vend with a storage credential that is not a GCP key builds no access boundary.
    CredentialDAO credential =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("role-credential")
                .purpose(CredentialPurpose.STORAGE)
                .awsIamRole(new AwsIamRoleRequest().roleArn(ROLE_ARN)),
            "test-user",
            SECRET_STORE);
    assertThatCode(
            () ->
                validatorFor(Optional.of(credential))
                    .validateLocation(
                        null, NormalizedURL.from(GCS_BUCKET + path), 2048, Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
    assertThatCode(
            () ->
                validator.validateLocation(
                    null,
                    NormalizedURL.from("gs://unconfigured-bucket" + path),
                    2048,
                    Extent.OBJECT_OR_PREFIX))
        .doesNotThrowAnyException();
  }

  @Test
  public void testAbfsUnderAzureServicePrincipalIsRejectedAtCreateTime() {
    CredentialDAO azureSp =
        CredentialDAO.from(
            new CreateCredentialRequest()
                .name("azure-sp")
                .purpose(CredentialPurpose.STORAGE)
                .azureServicePrincipal(
                    new AzureServicePrincipalRequest()
                        .directoryId("00000000-0000-0000-0000-000000000001")
                        .applicationId("00000000-0000-0000-0000-000000000002")
                        .clientSecret("test-secret")),
            "test-user",
            SECRET_STORE);
    StorageLocationValidator withAzureSp = validatorFor(Optional.of(azureSp));
    NormalizedURL abfsPath =
        NormalizedURL.from("abfs://container@account.dfs.core.windows.net/data/t1");
    NormalizedURL abfssPath =
        NormalizedURL.from("abfss://container@account.dfs.core.windows.net/data/t1");

    for (Runnable check :
        List.<Runnable>of(
            () -> withAzureSp.validateLocation(null, abfsPath, 2048, Extent.PREFIX),
            () -> withAzureSp.validateCatalogStorageRoot(null, abfsPath),
            () -> withAzureSp.validateSchemaStorageRoot(null, abfsPath),
            () -> withAzureSp.validateModelLocation(null, abfsPath))) {
      assertThatThrownBy(check::run)
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> {
                assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
                assertThat(e).hasMessageContaining("abfss://");
              });
    }
    assertThatCode(() -> withAzureSp.validateLocation(null, abfssPath, 2048, Extent.PREFIX))
        .doesNotThrowAnyException();
    assertThatCode(
            () ->
                validatorFor(Optional.empty())
                    .validateLocation(null, abfsPath, 2048, Extent.PREFIX))
        .doesNotThrowAnyException();
  }
}
