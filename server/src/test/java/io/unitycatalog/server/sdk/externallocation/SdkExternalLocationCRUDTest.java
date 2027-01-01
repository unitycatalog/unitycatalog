package io.unitycatalog.server.sdk.externallocation;

import static org.assertj.core.api.Assertions.assertThat;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.CreateExternalLocation;
import io.unitycatalog.client.model.ExternalLocationInfo;
import io.unitycatalog.client.model.GenerateTemporaryPathCredential;
import io.unitycatalog.client.model.PathOperation;
import io.unitycatalog.client.model.S3CompatibleSettings;
import io.unitycatalog.client.model.TemporaryCredentials;
import io.unitycatalog.client.model.UpdateExternalLocation;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.credential.CredentialOperations;
import io.unitycatalog.server.base.externallocation.BaseExternalLocationCRUDTest;
import io.unitycatalog.server.base.externallocation.ExternalLocationOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.base.table.TableOperations;
import io.unitycatalog.server.base.volume.VolumeOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.storagecredential.SdkCredentialOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.sdk.volume.SdkVolumeOperations;
import io.unitycatalog.server.service.credential.aws.S3BucketRegions;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class SdkExternalLocationCRUDTest extends BaseExternalLocationCRUDTest {
  @Test
  public void testExternalLocationWritesPreservePercentKeys() throws ApiException {
    for (String scheme : List.of("s3", "gs")) {
      String root = scheme + "://bucket/data%20lake/value=%2F%25";
      String name = "percent_" + scheme;
      create(name, root);
      externalLocationOperations.updateExternalLocation(
          name, new UpdateExternalLocation().url(root + "/child"));
      assertThat(externalLocationOperations.getExternalLocation(name).getUrl())
          .isEqualTo(root + "/child");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss"})
  public void testExternalLocationWritesRetainAzureEscapes(String scheme) throws ApiException {
    String root = scheme + "://c@a.dfs.core.windows.net/data%20lake";
    create("legacy_spelling", root);
    externalLocationOperations.updateExternalLocation(
        "legacy_spelling", new UpdateExternalLocation().url(root + "/child%2Dpath"));
    assertThat(externalLocationOperations.getExternalLocation("legacy_spelling").getUrl())
        .isEqualTo(root + "/child%2Dpath");
  }

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected ExternalLocationOperations createExternalLocationOperations(ServerConfig config) {
    return new SdkExternalLocationOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig config) {
    return new SdkSchemaOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected VolumeOperations createVolumeOperations(ServerConfig config) {
    return new SdkVolumeOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected TableOperations createTableOperations(ServerConfig config) {
    return new SdkTableOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected CredentialOperations createCredentialOperations(ServerConfig config) {
    return new SdkCredentialOperations(TestUtils.createApiClient(serverConfig));
  }

  /**
   * A path reaches the storage at its location's endpoint, even with one credential for both
   * locations. Vending runs only through the SDK: the CLI tests run the server with the CLI's S3A
   * dependencies, whose bundled AWS SDK differs.
   */
  @Test
  public void testPathsReachTheStorageOfTheirLocation() throws ApiException {
    String endpointA = "http://storage-a.invalid:9000";
    String endpointB = "http://storage-b.invalid:9000";
    createCompatCredential(COMPAT_CREDENTIAL_NAME);
    createLocation("el_a", "s3://shared-bucket/a", COMPAT_CREDENTIAL_NAME, endpointA);
    createLocation("el_b", "s3://shared-bucket/b", COMPAT_CREDENTIAL_NAME, endpointB);
    assertThat(vendedS3Endpoint("s3://shared-bucket/a/t")).isEqualTo(endpointA);
    assertThat(vendedS3Endpoint("s3://shared-bucket/b/t")).isEqualTo(endpointB);

    // Updating the location's endpoint moves every path under it, for example to the storage's new
    // host name, vended as stored, with its scheme and host in lowercase.
    String movedEndpoint = "http://storage-a-moved.invalid:9000";
    externalLocationOperations.updateExternalLocation(
        "el_a", new UpdateExternalLocation().endpoint("HTTP://Storage-A-Moved.invalid:9000"));
    assertThat(vendedS3Endpoint("s3://shared-bucket/a/t")).isEqualTo(movedEndpoint);
    assertThat(vendedS3Endpoint("s3://shared-bucket/b/t")).isEqualTo(endpointB);

    // The path style is vended with the endpoint, and an update of it reaches the vend. Its
    // credential vends no keys, so the vend carries only the location's settings.
    assertThat(vended("s3://shared-bucket/b/t").getAwsTempCredentials()).isNull();
    assertThat(vended("s3://shared-bucket/b/t").getExternalLocationSettings().getS3Compatible())
        .returns(false, S3CompatibleSettings::getPathStyleAccess)
        .returns(S3BucketRegions.DEFAULT_S3_COMPATIBLE_REGION, S3CompatibleSettings::getRegion);
    externalLocationOperations.updateExternalLocation(
        "el_b", new UpdateExternalLocation().pathStyleAccess(true));
    assertThat(vended("s3://shared-bucket/b/t").getExternalLocationSettings().getS3Compatible())
        .returns(true, S3CompatibleSettings::getPathStyleAccess);
    assertThat(vended("s3://shared-bucket/a/t").getExternalLocationSettings().getS3Compatible())
        .returns(false, S3CompatibleSettings::getPathStyleAccess);
  }

  /** Vending under a location whose credential was force-deleted fails until it is repaired. */
  @Test
  public void testVendUnderForceDeletedS3CompatibleCredential() throws ApiException {
    String endpoint = "http://storage.invalid:9000";
    String path = "s3://orphan-bucket/a/t";
    createCompatCredential(COMPAT_CREDENTIAL_NAME);
    createLocation("el_s3", "s3://orphan-bucket/a", COMPAT_CREDENTIAL_NAME, endpoint);
    credentialOperations.deleteCredential(COMPAT_CREDENTIAL_NAME, Optional.of(true));
    TestUtils.assertApiException(
        () -> vended(path),
        ErrorCode.INTERNAL,
        "The storage credential for '" + path + "' no longer exists");

    createCompatCredential(ANOTHER_COMPAT_CREDENTIAL_NAME);
    externalLocationOperations.updateExternalLocation(
        "el_s3", new UpdateExternalLocation().credentialName(ANOTHER_COMPAT_CREDENTIAL_NAME));
    assertThat(vendedS3Endpoint(path)).isEqualTo(endpoint);
    credentialOperations.deleteCredential(ANOTHER_COMPAT_CREDENTIAL_NAME, Optional.of(true));
  }

  /**
   * The generated model accepts null for required fields. Missing or null values are the caller's
   * fault, so return 400 (not 404 or 500) and name the field.
   */
  @Test
  public void testCreateExternalLocationMissingFieldsRaw() {
    WebClient client = WebClient.builder(serverConfig.getServerUrl()).build();
    for (var request :
        List.of(
            Map.entry("{\"name\":\"e\",\"url\":null,\"credential_name\":\"x\"}", "url"),
            Map.entry("{\"name\":\"e\",\"credential_name\":\"x\"}", "url"),
            Map.entry("{\"name\":\"e\",\"url\":\"s3://test-bucket/path\"}", "credential_name"),
            Map.entry(
                "{\"name\":\"e\",\"url\":\"s3://test-bucket/path\",\"credential_name\":null}",
                "credential_name"))) {
      String body = request.getKey();
      AggregatedHttpResponse response =
          client
              .prepare()
              .post("/api/2.1/unity-catalog/external-locations")
              .content(MediaType.JSON, body)
              .execute()
              .aggregate()
              .join();
      assertThat(response.status())
          .as("body: %s, response: %s", body, response.contentUtf8())
          .isEqualTo(HttpStatus.BAD_REQUEST);
      assertThat(response.contentUtf8())
          .contains(ErrorCode.INVALID_ARGUMENT.name())
          .contains(request.getValue());
    }
  }

  /** The S3 endpoint vended for a path. */
  private String vendedS3Endpoint(String path) throws ApiException {
    return vended(path).getExternalLocationSettings().getS3Compatible().getEndpoint();
  }

  private TemporaryCredentials vended(String path) throws ApiException {
    return new TemporaryCredentialsApi(TestUtils.createApiClient(serverConfig))
        .generateTemporaryPathCredentials(
            new GenerateTemporaryPathCredential().url(path).operation(PathOperation.PATH_READ));
  }

  @Test
  public void testMixedCaseNamesAreLowercased() throws ApiException {
    ExternalLocationInfo created =
        externalLocationOperations.createExternalLocation(
            new CreateExternalLocation()
                .name("Lake_A")
                .url("s3://bucket/lake-a")
                .credentialName(credentialInfo.getName().toUpperCase()));
    externalLocationsToDelete.add("lake_a");
    assertThat(created.getName()).isEqualTo("lake_a");
    assertThat(created.getCredentialName()).isEqualTo(credentialInfo.getName());
    assertThat(externalLocationOperations.getExternalLocation("LAKE_A").getName())
        .isEqualTo("lake_a");
    ExternalLocationInfo updated =
        externalLocationOperations.updateExternalLocation(
            "Lake_A",
            new UpdateExternalLocation()
                .newName("Lake_B")
                .credentialName(anotherCredentialInfo.getName().toUpperCase()));
    externalLocationsToDelete.remove("lake_a");
    externalLocationsToDelete.add("lake_b");
    assertThat(updated.getName()).isEqualTo("lake_b");
    assertThat(updated.getCredentialName()).isEqualTo(anotherCredentialInfo.getName());
    externalLocationOperations.deleteExternalLocation("LAKE_B", Optional.empty());
    externalLocationsToDelete.remove("lake_b");
  }

  @Test
  public void testLosingARaceToTheSameNameIsAlreadyExists() throws Exception {
    ExternalLocationInfo first = create("first", "s3://bucket/first");
    create("second", "s3://bucket/second");
    assertLosesNameRace(
        ExternalLocationDAO.class,
        session ->
            session.persist(
                ExternalLocationDAO.builder()
                    .id(UUID.randomUUID())
                    .name("raced")
                    .url("s3://bucket/competitor")
                    .credentialId(UUID.fromString(credentialInfo.getId()))
                    .build()),
        () -> create("raced", "s3://bucket/raced"),
        ErrorCode.EXTERNAL_LOCATION_ALREADY_EXISTS);
    assertLosesNameRace(
        ExternalLocationDAO.class,
        session ->
            TestDatabase.setColumn(
                session,
                ExternalLocationDAO.class,
                UUID.fromString(first.getId()),
                "name",
                "renamed"),
        () ->
            externalLocationOperations.updateExternalLocation(
                "second", new UpdateExternalLocation().newName("renamed")),
        ErrorCode.EXTERNAL_LOCATION_ALREADY_EXISTS);
    // The competing write renamed the first location, which the teardown deletes by name.
    externalLocationsToDelete.remove("first");
    externalLocationsToDelete.add("renamed");
  }

  @Test
  public void testLosingARenameRaceWithAUrlChangeIsAlreadyExists() throws Exception {
    ExternalLocationInfo first = create("first", "s3://bucket/first");
    create("second", "s3://bucket/second");
    assertLosesNameRace(
        ExternalLocationDAO.class,
        session ->
            TestDatabase.setColumn(
                session,
                ExternalLocationDAO.class,
                UUID.fromString(first.getId()),
                "name",
                "renamed"),
        () ->
            externalLocationOperations.updateExternalLocation(
                "second", new UpdateExternalLocation().newName("renamed").url("s3://bucket/moved")),
        ErrorCode.EXTERNAL_LOCATION_ALREADY_EXISTS);
    // The competing write renamed the first location, which the teardown deletes by name.
    externalLocationsToDelete.remove("first");
    externalLocationsToDelete.add("renamed");
  }
}
