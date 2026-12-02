package io.unitycatalog.server.sdk.tempcredential;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.GenerateTemporaryPathCredential;
import io.unitycatalog.client.model.PathOperation;
import io.unitycatalog.client.model.TemporaryCredentials;
import io.unitycatalog.server.base.BaseCRUDTestWithMockCredentials;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class SdkTemporaryPathCredentialTest extends BaseCRUDTestWithMockCredentials {
  private TemporaryCredentialsApi temporaryCredentialsApi;

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig serverConfig) {
    return new SdkSchemaOperations(TestUtils.createApiClient(serverConfig));
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    temporaryCredentialsApi = new TemporaryCredentialsApi(TestUtils.createApiClient(serverConfig));
  }

  @ParameterizedTest
  @MethodSource("getArgumentsForParameterizedTests")
  public void testGenerateTemporaryCredentialsWhereConfIsProvided(
      String scheme, boolean isConfiguredPath) throws ApiException {
    String url = getTestCloudPath(scheme, isConfiguredPath);
    GenerateTemporaryPathCredential generateTemporaryPathCredential =
        new GenerateTemporaryPathCredential().url(url).operation(PathOperation.PATH_READ);
    if (isConfiguredPath) {
      TemporaryCredentials temporaryCredentials =
          temporaryCredentialsApi.generateTemporaryPathCredentials(generateTemporaryPathCredential);
      assertTemporaryCredentials(temporaryCredentials, scheme, url);
    } else {
      assertThatThrownBy(
              () ->
                  temporaryCredentialsApi.generateTemporaryPathCredentials(
                      generateTemporaryPathCredential))
          .isInstanceOf(ApiException.class);
    }
  }

  @Test
  public void testGenerateAwsTemporaryCredentialsFromMasterRole() throws ApiException {
    for (String url : List.of(AWS_EXTERNAL_LOCATION_PATH, AWS_EXTERNAL_LOCATION_PATH + "/table1")) {
      GenerateTemporaryPathCredential generateTemporaryPathCredential =
          new GenerateTemporaryPathCredential().url(url).operation(PathOperation.PATH_READ_WRITE);
      TemporaryCredentials temporaryCredentials =
          temporaryCredentialsApi.generateTemporaryPathCredentials(generateTemporaryPathCredential);
      EchoAwsStsClient.assertAwsCredential(temporaryCredentials);
    }
    // Should fail because the path is not covered by external location
    TestUtils.assertApiException(
        () ->
            temporaryCredentialsApi.generateTemporaryPathCredentials(
                new GenerateTemporaryPathCredential()
                    .url(AWS_EXTERNAL_LOCATION_PARENT_PATH)
                    .operation(PathOperation.PATH_READ_WRITE)),
        ErrorCode.FAILED_PRECONDITION,
        "S3 bucket configuration not found");
  }

  @Test
  public void testPathCredentialsForLocationWithForceDeletedCredential() throws ApiException {
    credentialsApi.deleteCredential(AWS_CREDENTIAL_NAME, true);
    String url = AWS_EXTERNAL_LOCATION_PATH + "/table1";
    Executable vend =
        () ->
            temporaryCredentialsApi.generateTemporaryPathCredentials(
                new GenerateTemporaryPathCredential().url(url).operation(PathOperation.PATH_READ));
    TestUtils.assertApiException(
        vend, ErrorCode.INTERNAL, "The storage credential for '" + url + "' no longer exists");
    assertThatThrownBy(vend::execute)
        .isInstanceOfSatisfying(
            ApiException.class,
            e -> assertThat(e.getResponseBody()).doesNotContain(AWS_EXTERNAL_LOCATION_NAME));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"{\"url\":\"file:/tmp/q\",\"operation\":null}", "{\"url\":\"file:/tmp/q\"}"})
  public void testMissingOperationIsRejectedRaw(String body) throws Exception {
    var response =
        TestUtils.sendRawJsonPost(
            serverConfig,
            "/api/2.1/unity-catalog/temporary-path-credentials",
            body,
            "application/json");
    TestUtils.assertHttpApiException(response, ErrorCode.INVALID_ARGUMENT, "operation");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"{\"operation\":\"PATH_READ\"}", "{\"url\":null,\"operation\":\"PATH_READ\"}"})
  public void testMissingUrlIsRejectedRaw(String body) throws Exception {
    var response =
        TestUtils.sendRawJsonPost(
            serverConfig,
            "/api/2.1/unity-catalog/temporary-path-credentials",
            body,
            "application/json");
    TestUtils.assertHttpApiException(
        response, ErrorCode.INVALID_ARGUMENT, "Storage location is null.");
  }
}
