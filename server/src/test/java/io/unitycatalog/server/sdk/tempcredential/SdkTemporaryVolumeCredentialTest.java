package io.unitycatalog.server.sdk.tempcredential;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.CreateVolumeRequestContent;
import io.unitycatalog.client.model.GenerateTemporaryVolumeCredential;
import io.unitycatalog.client.model.TemporaryCredentials;
import io.unitycatalog.client.model.VolumeInfo;
import io.unitycatalog.client.model.VolumeOperation;
import io.unitycatalog.client.model.VolumeType;
import io.unitycatalog.server.base.BaseCRUDTestWithMockCredentials;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.base.volume.VolumeOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.volume.SdkVolumeOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URI;
import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

public class SdkTemporaryVolumeCredentialTest extends BaseCRUDTestWithMockCredentials {
  private TemporaryCredentialsApi temporaryCredentialsApi;
  private VolumeOperations volumeOperations;

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  protected VolumeOperations createVolumeOperations(ServerConfig serverConfig) {
    return new SdkVolumeOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig serverConfig) {
    return new SdkSchemaOperations(TestUtils.createApiClient(serverConfig));
  }

  @SneakyThrows
  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    temporaryCredentialsApi = new TemporaryCredentialsApi(TestUtils.createApiClient(serverConfig));
    volumeOperations = createVolumeOperations(serverConfig);
  }

  @ParameterizedTest
  @MethodSource("getArgumentsForParameterizedTests")
  public void testGenerateTemporaryCredentialsWhereConfIsProvided(
      String scheme, boolean isConfiguredPath) throws ApiException {
    String url = getTestCloudPath(scheme, isConfiguredPath);

    URI uri = URI.create(url);
    String volumeName = "testtable-" + uri.getScheme();
    CreateVolumeRequestContent createVolumeRequest =
        new CreateVolumeRequestContent()
            .name(volumeName)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .volumeType(VolumeType.EXTERNAL)
            .storageLocation(url);
    VolumeInfo volumeInfo = volumeOperations.createVolume(createVolumeRequest);

    GenerateTemporaryVolumeCredential generateTemporaryVolumeCredential =
        new GenerateTemporaryVolumeCredential()
            .volumeId(volumeInfo.getVolumeId())
            .operation(VolumeOperation.READ_VOLUME);
    if (isConfiguredPath) {
      TemporaryCredentials temporaryCredentials =
          temporaryCredentialsApi.generateTemporaryVolumeCredentials(
              generateTemporaryVolumeCredential);
      assertTemporaryCredentials(temporaryCredentials, scheme, url);
    } else {
      assertThatThrownBy(
              () ->
                  temporaryCredentialsApi.generateTemporaryVolumeCredentials(
                      generateTemporaryVolumeCredential))
          .isInstanceOf(ApiException.class);
    }
  }

  @Test
  public void testGenerateAwsTemporaryCredentialsFromMasterRole() throws ApiException {
    String volumeLocation = AWS_EXTERNAL_LOCATION_PATH + "/volume";
    String volumeName = "testvolume-" + volumeLocation.hashCode();
    CreateVolumeRequestContent createVolumeRequest =
        new CreateVolumeRequestContent()
            .name(volumeName)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .volumeType(VolumeType.EXTERNAL)
            .storageLocation(volumeLocation);
    VolumeInfo volumeInfo = volumeOperations.createVolume(createVolumeRequest);
    GenerateTemporaryVolumeCredential generateTemporaryVolumeCredential =
        new GenerateTemporaryVolumeCredential()
            .volumeId(volumeInfo.getVolumeId())
            .operation(VolumeOperation.WRITE_VOLUME);
    TemporaryCredentials temporaryCredentials =
        temporaryCredentialsApi.generateTemporaryVolumeCredentials(
            generateTemporaryVolumeCredential);
    EchoAwsStsClient.assertAwsCredential(temporaryCredentials);
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "{\"volume_id\":\"not-a-uuid\",\"operation\":\"READ_VOLUME\"} | Invalid UUID string:"
            + " not-a-uuid",
        "{\"volume_id\":\"\",\"operation\":\"READ_VOLUME\"} | Volume ID is required.",
        "{\"volume_id\":null,\"operation\":\"READ_VOLUME\"} | Volume ID is required.",
        "{\"operation\":\"READ_VOLUME\"} | Volume ID is required.",
        "{} | Volume ID is required.",
        "{\"volume_id\":\"%s\",\"operation\":null} | operation is required.",
        "{\"volume_id\":\"%s\"} | operation is required."
      })
  public void testInvalidRequestIsRejectedRaw(String bodyTemplate, String message)
      throws Exception {
    VolumeInfo volumeInfo =
        volumeOperations.createVolume(
            new CreateVolumeRequestContent()
                .name("rawvolume")
                .catalogName(CATALOG_NAME)
                .schemaName(SCHEMA_NAME)
                .volumeType(VolumeType.EXTERNAL)
                .storageLocation(AWS_EXTERNAL_LOCATION_PATH + "/volume"));
    var response =
        TestUtils.sendRawJsonPost(
            serverConfig,
            "/api/2.1/unity-catalog/temporary-volume-credentials",
            bodyTemplate.formatted(volumeInfo.getVolumeId()),
            "application/json");
    TestUtils.assertHttpApiException(response, ErrorCode.INVALID_ARGUMENT, message);
  }
}
