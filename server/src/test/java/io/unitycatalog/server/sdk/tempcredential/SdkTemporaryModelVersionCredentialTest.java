package io.unitycatalog.server.sdk.tempcredential;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.COMMENT;
import static io.unitycatalog.server.utils.TestUtils.MODEL_FULL_NAME;
import static io.unitycatalog.server.utils.TestUtils.MODEL_NAME;
import static io.unitycatalog.server.utils.TestUtils.MV_COMMENT;
import static io.unitycatalog.server.utils.TestUtils.MV_RUNID;
import static io.unitycatalog.server.utils.TestUtils.MV_RUNID2;
import static io.unitycatalog.server.utils.TestUtils.MV_SOURCE;
import static io.unitycatalog.server.utils.TestUtils.MV_SOURCE2;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.CreateModelVersion;
import io.unitycatalog.client.model.CreateRegisteredModel;
import io.unitycatalog.client.model.FinalizeModelVersion;
import io.unitycatalog.client.model.GenerateTemporaryModelVersionCredential;
import io.unitycatalog.client.model.ModelVersionOperation;
import io.unitycatalog.client.model.RegisteredModelInfo;
import io.unitycatalog.client.model.TemporaryCredentials;
import io.unitycatalog.server.base.BaseCRUDTestWithMockCredentials;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.model.ModelOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ModelVersionInfo;
import io.unitycatalog.server.model.ModelVersionStatus;
import io.unitycatalog.server.persist.dao.ModelVersionInfoDAO;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.models.SdkModelOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.utils.JsonUtils;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import org.hibernate.Session;
import org.hibernate.Transaction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class SdkTemporaryModelVersionCredentialTest extends BaseCRUDTestWithMockCredentials {
  private ModelOperations modelOperations;
  private TemporaryCredentialsApi temporaryCredentialsApi;

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig config) {
    return new SdkSchemaOperations(TestUtils.createApiClient(config));
  }

  protected ModelOperations createModelOperations(ServerConfig config) {
    return new SdkModelOperations(TestUtils.createApiClient(config));
  }

  @TempDir Path rootBase;

  @Override
  public void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.MODEL_STORAGE_ROOT.getKey(), rootBase.toString());
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    modelOperations = createModelOperations(serverConfig);
    temporaryCredentialsApi = new TemporaryCredentialsApi(TestUtils.createApiClient(serverConfig));
  }

  protected void createNonFileModelVersion(
      String modelId, long version, ModelVersionStatus status, String storageLocation) {
    long createTime = 1L;
    String modelVersionId = UUID.randomUUID().toString();
    ModelVersionInfo modelVersionInfo =
        new ModelVersionInfo()
            .id(modelVersionId)
            .modelName(MODEL_NAME)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .runId(MV_RUNID2)
            .source(MV_SOURCE2)
            .status(status)
            .version(version)
            .storageLocation(storageLocation)
            .comment(COMMENT)
            .createdAt(createTime)
            .updatedAt(createTime);
    Transaction tx;
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      tx = session.beginTransaction();
      try {
        ModelVersionInfoDAO modelVersionInfoDAO = ModelVersionInfoDAO.from(modelVersionInfo);
        modelVersionInfoDAO.setRegisteredModelId(UUID.fromString(modelId));
        session.persist(modelVersionInfoDAO);
        tx.commit();
        session.close();
      } catch (RuntimeException e) {
        if (tx != null && tx.getStatus().canRollback()) {
          tx.rollback();
        }
        throw e;
      }
    } catch (RuntimeException e) {
      if (e instanceof BaseException) {
        throw e;
      }
      throw new BaseException(ErrorCode.INTERNAL, "Error creating test model version", e);
    }
  }

  protected void createCommonResources(String storageLocation) throws ApiException {
    CreateRegisteredModel createRm =
        new CreateRegisteredModel()
            .name(MODEL_NAME)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .comment(COMMENT);
    RegisteredModelInfo rmInfo = modelOperations.createRegisteredModel(createRm);
    CreateModelVersion createMv =
        new CreateModelVersion()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .modelName(MODEL_NAME)
            .comment(MV_COMMENT)
            .source(MV_SOURCE)
            .runId(MV_RUNID);
    modelOperations.createModelVersion(createMv);
    createNonFileModelVersion(
        rmInfo.getId(), 2L, ModelVersionStatus.PENDING_REGISTRATION, storageLocation);
    createNonFileModelVersion(
        rmInfo.getId(), 3L, ModelVersionStatus.FAILED_REGISTRATION, storageLocation);
    createNonFileModelVersion(
        rmInfo.getId(), 4L, ModelVersionStatus.MODEL_VERSION_STATUS_UNKNOWN, storageLocation);
    createNonFileModelVersion(rmInfo.getId(), 5L, ModelVersionStatus.READY, storageLocation);
  }

  @Test
  public void testModelCRUD() throws ApiException {
    // Setup common resources
    createCommonResources("s3://mybucket");
    io.unitycatalog.client.model.ModelVersionInfo fileMv =
        modelOperations.getModelVersion(MODEL_FULL_NAME, 1L);
    io.unitycatalog.client.model.ModelVersionInfo pendingCloudMv =
        modelOperations.getModelVersion(MODEL_FULL_NAME, 2L);
    io.unitycatalog.client.model.ModelVersionInfo failedCloudMv =
        modelOperations.getModelVersion(MODEL_FULL_NAME, 3L);
    io.unitycatalog.client.model.ModelVersionInfo unknownCloudMv =
        modelOperations.getModelVersion(MODEL_FULL_NAME, 4L);
    io.unitycatalog.client.model.ModelVersionInfo readyCloudMv =
        modelOperations.getModelVersion(MODEL_FULL_NAME, 5L);
    assertThat(fileMv.getVersion()).isEqualTo(1L);
    assertThat(fileMv.getStatus().getValue())
        .isEqualTo(ModelVersionStatus.PENDING_REGISTRATION.getValue());
    assertThat(pendingCloudMv.getVersion()).isEqualTo(2L);
    assertThat(pendingCloudMv.getStatus().getValue())
        .isEqualTo(ModelVersionStatus.PENDING_REGISTRATION.getValue());
    assertThat(failedCloudMv.getVersion()).isEqualTo(3L);
    assertThat(failedCloudMv.getStatus().getValue())
        .isEqualTo(ModelVersionStatus.FAILED_REGISTRATION.getValue());
    assertThat(unknownCloudMv.getVersion()).isEqualTo(4L);
    assertThat(unknownCloudMv.getStatus().getValue())
        .isEqualTo(ModelVersionStatus.MODEL_VERSION_STATUS_UNKNOWN.getValue());
    assertThat(readyCloudMv.getVersion()).isEqualTo(5L);
    assertThat(readyCloudMv.getStatus().getValue()).isEqualTo(ModelVersionStatus.READY.getValue());

    // Cannot get credentials for a file based storage location
    GenerateTemporaryModelVersionCredential generateFileCreds =
        new GenerateTemporaryModelVersionCredential()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .modelName(MODEL_NAME)
            .version(1L)
            .operation(ModelVersionOperation.READ_WRITE_MODEL_VERSION);

    assertThatThrownBy(
            () ->
                temporaryCredentialsApi.generateTemporaryModelVersionCredentials(generateFileCreds))
        .isInstanceOf(ApiException.class)
        .hasFieldOrPropertyWithValue("code", ErrorCode.INVALID_ARGUMENT.getHttpStatus().code());

    // Cannot get credentials for a failed status model version
    GenerateTemporaryModelVersionCredential generateCloudFailedCreds =
        new GenerateTemporaryModelVersionCredential()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .modelName(MODEL_NAME)
            .version(3L)
            .operation(ModelVersionOperation.READ_WRITE_MODEL_VERSION);

    assertThatThrownBy(
            () ->
                temporaryCredentialsApi.generateTemporaryModelVersionCredentials(
                    generateCloudFailedCreds))
        .isInstanceOf(ApiException.class)
        .hasFieldOrPropertyWithValue("code", ErrorCode.INVALID_ARGUMENT.getHttpStatus().code());

    // Cannot get credentials for an unknown status model version
    GenerateTemporaryModelVersionCredential generateCloudUnknownCreds =
        new GenerateTemporaryModelVersionCredential()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .modelName(MODEL_NAME)
            .version(4L)
            .operation(ModelVersionOperation.READ_WRITE_MODEL_VERSION);

    assertThatThrownBy(
            () ->
                temporaryCredentialsApi.generateTemporaryModelVersionCredentials(
                    generateCloudUnknownCreds))
        .isInstanceOf(ApiException.class)
        .hasFieldOrPropertyWithValue("code", ErrorCode.INVALID_ARGUMENT.getHttpStatus().code());

    // Cannot get read/write credentials for a ready status model version
    GenerateTemporaryModelVersionCredential generateCloudReadyCreds =
        new GenerateTemporaryModelVersionCredential()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .modelName(MODEL_NAME)
            .version(5L)
            .operation(ModelVersionOperation.READ_WRITE_MODEL_VERSION);

    assertThatThrownBy(
            () ->
                temporaryCredentialsApi.generateTemporaryModelVersionCredentials(
                    generateCloudReadyCreds))
        .isInstanceOf(ApiException.class)
        .hasFieldOrPropertyWithValue("code", ErrorCode.INVALID_ARGUMENT.getHttpStatus().code());

    // Cannot get read credentials for a pending model version.
    GenerateTemporaryModelVersionCredential generateCloudPendingCreds =
        new GenerateTemporaryModelVersionCredential()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .modelName(MODEL_NAME)
            .version(2L)
            .operation(ModelVersionOperation.READ_MODEL_VERSION);

    assertApiException(
        () ->
            temporaryCredentialsApi.generateTemporaryModelVersionCredentials(
                generateCloudPendingCreds),
        ErrorCode.INVALID_ARGUMENT,
        "model version that is not ready");

    // Cannot pass in an unknown operation.
    generateCloudPendingCreds.operation(ModelVersionOperation.UNKNOWN_MODEL_VERSION_OPERATION);
    assertThatThrownBy(
            () ->
                temporaryCredentialsApi.generateTemporaryModelVersionCredentials(
                    generateCloudPendingCreds))
        .isInstanceOf(ApiException.class)
        .hasFieldOrPropertyWithValue("code", ErrorCode.INVALID_ARGUMENT.getHttpStatus().code());

    // Authorization is disabled, so a named creator does not restrict finalization.
    TransactionManager.executeWithTransaction(
        hibernateConfigurator.getSessionFactory(),
        session -> {
          session
              .get(ModelVersionInfoDAO.class, UUID.fromString(pendingCloudMv.getId()))
              .setCreatedBy("alice");
          return null;
        },
        "Failed to set test model version creator",
        /* readOnly= */ false);
    io.unitycatalog.client.model.ModelVersionInfo finalized =
        modelOperations.finalizeModelVersion(
            MODEL_FULL_NAME,
            pendingCloudMv.getVersion(),
            new FinalizeModelVersion()
                .fullName(MODEL_FULL_NAME)
                .version(pendingCloudMv.getVersion()));
    assertThat(finalized.getStatus().getValue()).isEqualTo(ModelVersionStatus.READY.getValue());
    assertThat(finalized.getCreatedBy()).isEqualTo("alice");
    assertThat(modelOperations.getModelVersion(MODEL_FULL_NAME, pendingCloudMv.getVersion()))
        .isEqualTo(finalized);
  }

  @ParameterizedTest
  @MethodSource("getArgumentsForParameterizedTests")
  public void testGenerateTemporaryCredentialsWhereConfIsProvided(
      String scheme, boolean isConfiguredPath) throws ApiException {
    String url = getTestCloudPath(scheme, isConfiguredPath);
    // Setup common resources
    createCommonResources(url);
    GenerateTemporaryModelVersionCredential generateCloudReadyCreds =
        new GenerateTemporaryModelVersionCredential()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .modelName(MODEL_NAME)
            .version(5L)
            .operation(ModelVersionOperation.READ_MODEL_VERSION);
    if (isConfiguredPath) {
      TemporaryCredentials temporaryCredentials =
          temporaryCredentialsApi.generateTemporaryModelVersionCredentials(generateCloudReadyCreds);
      assertTemporaryCredentials(temporaryCredentials, scheme, url);
    } else {
      assertThatThrownBy(
              () ->
                  temporaryCredentialsApi.generateTemporaryModelVersionCredentials(
                      generateCloudReadyCreds))
          .isInstanceOf(ApiException.class);
    }
  }

  @Test
  public void testGenerateAwsTemporaryCredentialsFromMasterRole() throws ApiException {
    String modelVersionLocation = AWS_EXTERNAL_LOCATION_PATH + "/model";
    createCommonResources(modelVersionLocation);
    GenerateTemporaryModelVersionCredential generateTemporaryModelVersionCredential =
        new GenerateTemporaryModelVersionCredential()
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .modelName(MODEL_NAME)
            .version(2L)
            .operation(ModelVersionOperation.READ_WRITE_MODEL_VERSION);
    TemporaryCredentials temporaryCredentials =
        temporaryCredentialsApi.generateTemporaryModelVersionCredentials(
            generateTemporaryModelVersionCredential);
    EchoAwsStsClient.assertAwsCredential(temporaryCredentials);
  }

  @Test
  public void testInvalidRequestIsRejectedRaw() throws Exception {
    // Version 5 is a ready cloud model version, so only the missing field fails the request.
    // One method so the server starts once; a parameterized row would start its own.
    createCommonResources(AWS_EXTERNAL_LOCATION_PATH + "/model");
    String[][] invalidRequests = {
      {"\"operation\":\"READ_MODEL_VERSION\"", "version is required."},
      {"\"version\":null,\"operation\":\"READ_MODEL_VERSION\"", "version is required."},
      {"\"version\":5", "operation is required."},
      {"\"version\":5,\"operation\":null", "operation is required."},
      {"\"version\":null,\"operation\":null", "version is required."}
    };
    for (String[] invalidRequest : invalidRequests) {
      var response =
          TestUtils.sendRawJsonPost(
              serverConfig,
              "/api/2.1/unity-catalog/temporary-model-version-credentials",
              "{\"catalog_name\":\"%s\",\"schema_name\":\"%s\",\"model_name\":\"%s\",%s}"
                  .formatted(CATALOG_NAME, SCHEMA_NAME, MODEL_NAME, invalidRequest[0]),
              "application/json");
      TestUtils.assertHttpApiException(response, ErrorCode.INVALID_ARGUMENT, invalidRequest[1]);
    }
    ObjectNode identityRequest =
        JsonUtils.getInstance()
            .createObjectNode()
            .put("catalog_name", CATALOG_NAME)
            .put("schema_name", SCHEMA_NAME)
            .put("model_name", MODEL_NAME)
            .put("version", 5)
            .put("operation", ModelVersionOperation.READ_MODEL_VERSION.getValue());
    for (String field : List.of("catalog_name", "schema_name", "model_name")) {
      ObjectNode missing = identityRequest.deepCopy();
      missing.remove(field);
      var missingResponse =
          TestUtils.sendRawJsonPost(
              serverConfig,
              "/api/2.1/unity-catalog/temporary-model-version-credentials",
              missing.toString(),
              "application/json");
      TestUtils.assertHttpApiException(
          missingResponse, ErrorCode.INVALID_ARGUMENT, field + " is required.");

      ObjectNode empty = identityRequest.deepCopy();
      empty.put(field, "");
      var emptyResponse =
          TestUtils.sendRawJsonPost(
              serverConfig,
              "/api/2.1/unity-catalog/temporary-model-version-credentials",
              empty.toString(),
              "application/json");
      TestUtils.assertHttpApiException(
          emptyResponse, ErrorCode.INVALID_ARGUMENT, field + " is required.");
    }
  }
}
