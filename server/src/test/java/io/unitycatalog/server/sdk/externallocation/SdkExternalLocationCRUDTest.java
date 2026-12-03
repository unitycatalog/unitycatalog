package io.unitycatalog.server.sdk.externallocation;

import static org.assertj.core.api.Assertions.assertThat;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.CreateExternalLocation;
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
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.storagecredential.SdkCredentialOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.sdk.volume.SdkVolumeOperations;
import io.unitycatalog.server.service.credential.aws.S3BucketRegions;
import io.unitycatalog.server.utils.TestUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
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
  @ValueSource(
      strings = {
        "s3://bucket/data",
        "gs://bucket/data",
        "abfs://c@a.dfs.core.windows.net/data",
        "abfss://c@a.dfs.core.windows.net/data"
      })
  public void testExternalLocationWritesRejectInvalidCloudRoots(String root) throws ApiException {
    String name = "cloud_root";
    create(name, root);
    List<String> suffixes = new ArrayList<>(List.of("?query=1", "#fragment"));
    if (root.startsWith("abfs")) {
      suffixes.add("%20lake");
    }
    for (String suffix : suffixes) {
      String invalidRoot = root + suffix;
      String message =
          suffix.startsWith("%")
              ? "must not contain percent escapes"
              : "must not contain a query or a fragment";
      TestUtils.assertApiException(
          () ->
              externalLocationOperations.createExternalLocation(
                  new CreateExternalLocation()
                      .name("invalid_root")
                      .url(invalidRoot)
                      .credentialName(credentialInfo.getName())),
          ErrorCode.INVALID_ARGUMENT,
          message);
      TestUtils.assertApiException(
          () ->
              externalLocationOperations.updateExternalLocation(
                  name, new UpdateExternalLocation().url(invalidRoot)),
          ErrorCode.INVALID_ARGUMENT,
          message);
      assertThat(externalLocationOperations.getExternalLocation(name).getUrl()).isEqualTo(root);
    }
    TestUtils.assertApiException(
        () -> externalLocationOperations.getExternalLocation("invalid_root"),
        ErrorCode.NOT_FOUND,
        "External location not found");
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
   * The spec marks {@code url} required, but the generated model accepts null, so a body with a
   * null or missing url must be rejected as the caller's fault, naming the field.
   */
  @Test
  public void testCreateExternalLocationNullUrlRaw() {
    WebClient client = WebClient.builder(serverConfig.getServerUrl()).build();
    for (String body :
        List.of(
            "{\"name\":\"e\",\"url\":null,\"credential_name\":\"x\"}",
            "{\"name\":\"e\",\"credential_name\":\"x\"}")) {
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
          .contains("url");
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
}
