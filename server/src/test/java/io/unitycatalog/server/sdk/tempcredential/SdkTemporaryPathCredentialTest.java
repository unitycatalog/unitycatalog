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
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.StorageCleanupTaskRepository;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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

  @ParameterizedTest
  @ValueSource(strings = {"s3", "gs", "abfs"})
  public void testPathCredentialsRejectAmbiguousCloudRoots(String scheme) {
    for (String suffix : List.of("?query=1", "#fragment")) {
      String url = getTestCloudPath(scheme, true) + suffix;
      for (PathOperation operation :
          List.of(
              PathOperation.PATH_READ,
              PathOperation.PATH_READ_WRITE,
              PathOperation.PATH_CREATE_TABLE)) {
        TestUtils.assertApiException(
            () ->
                temporaryCredentialsApi.generateTemporaryPathCredentials(
                    new GenerateTemporaryPathCredential().url(url).operation(operation)),
            ErrorCode.INVALID_ARGUMENT,
            "Cloud storage path ('" + url + "') must not contain a query or a fragment.");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3", "gs"})
  public void testPathCredentialsPreservePercentKeys(String scheme) throws ApiException {
    for (String suffix : List.of("/a%20b", "/x%2Fy", "/t%61bles", "/value=%25")) {
      String url = getTestCloudPath(scheme, true) + suffix;
      for (PathOperation operation :
          List.of(
              PathOperation.PATH_READ,
              PathOperation.PATH_READ_WRITE,
              PathOperation.PATH_CREATE_TABLE)) {
        assertTemporaryCredentials(
            temporaryCredentialsApi.generateTemporaryPathCredentials(
                new GenerateTemporaryPathCredential().url(url).operation(operation)),
            scheme,
            url);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss"})
  public void testPathCredentialsPreserveStoredAzureEscapes(String scheme) throws ApiException {
    String root = getTestCloudPath(scheme, true).replace("abfs:", scheme + ":");
    for (String suffix : List.of("/a%20b", "/a%2Db", "/a%2db", "/%2520", "/caf%c3%a9", "/café")) {
      String url = root + suffix;
      assertTemporaryCredentials(
          temporaryCredentialsApi.generateTemporaryPathCredentials(
              new GenerateTemporaryPathCredential().url(url).operation(PathOperation.PATH_READ)),
          scheme,
          url);
    }
    for (String suffix : List.of("/a%2Fb", "/%2e%2e/other")) {
      String url = root + suffix;
      TestUtils.assertApiException(
          () ->
              temporaryCredentialsApi.generateTemporaryPathCredentials(
                  new GenerateTemporaryPathCredential()
                      .url(url)
                      .operation(PathOperation.PATH_READ)),
          ErrorCode.INVALID_ARGUMENT,
          "Azure storage path ('"
              + url
              + "') must have a hierarchical path without encoded separators or dot segments.");
    }
  }

  @Test
  public void testPathCredentialsRejectMissingUrl() {
    TestUtils.assertApiException(
        () ->
            temporaryCredentialsApi.generateTemporaryPathCredentials(
                new GenerateTemporaryPathCredential().operation(PathOperation.PATH_READ)),
        ErrorCode.INVALID_ARGUMENT,
        "Storage location is null.");
  }

  @ParameterizedTest
  @CsvSource({"REGISTERED_TABLE,false", "REGISTERED_TABLE,true", "VOLUME,false"})
  public void testPathCredentialsRejectCleanupWithoutAuthorization(
      ManagedResourceType resourceType, boolean completed) throws ApiException {
    String root = getTestCloudPath("s3", true);
    String retired = root + "/retired";
    var factory = hibernateConfigurator.getSessionFactory();
    factory.inTransaction(
        session -> {
          var task =
              new StorageCleanupTaskRepository(factory)
                  .create(session, resourceType, UUID.randomUUID(), "retired", retired);
          if (completed) {
            task.setCompletedAt(new Date());
          }
        });
    for (String url : List.of(root, retired, retired + "/child")) {
      for (PathOperation operation :
          List.of(
              PathOperation.PATH_READ,
              PathOperation.PATH_READ_WRITE,
              PathOperation.PATH_CREATE_TABLE)) {
        TestUtils.assertApiException(
            () ->
                temporaryCredentialsApi.generateTemporaryPathCredentials(
                    new GenerateTemporaryPathCredential().url(url).operation(operation)),
            ErrorCode.PERMISSION_DENIED,
            "Input path overlaps pending storage cleanup or a retired registered directory.");
      }
    }
    String sibling = root + "/sibling";
    assertTemporaryCredentials(
        temporaryCredentialsApi.generateTemporaryPathCredentials(
            new GenerateTemporaryPathCredential()
                .url(sibling)
                .operation(PathOperation.PATH_READ_WRITE)),
        "s3",
        sibling);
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
