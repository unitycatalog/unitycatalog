package io.unitycatalog.server.sdk.externallocation;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.ExternalLocationInfo;
import io.unitycatalog.client.model.GenerateTemporaryPathCredential;
import io.unitycatalog.client.model.PathOperation;
import io.unitycatalog.client.model.S3CompatibleSettings;
import io.unitycatalog.client.model.TableType;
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
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.secret.EncryptedCredentialSecretStore;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.storagecredential.SdkCredentialOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.sdk.volume.SdkVolumeOperations;
import io.unitycatalog.server.service.credential.aws.S3BucketRegions;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Date;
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

  /**
   * Runs the base scenario, then the races between a write and an operation that waits for it. Each
   * case has its own location at its own URL, so none overlaps another or the scenario's.
   */
  @Test
  @Override
  public void testExternalLocationCRUD() throws Exception {
    super.testExternalLocationCRUD();

    assertDropRacingARenameDoesNotDeleteTheRenamedExternalLocation();
    assertRenameKeepsAConcurrentCommentEdit();
    assertCommentUpdateReturnsTheConcurrentlyChangedCredentialName();
    assertCommentUpdateReturnsTheNameOfAConcurrentlyCreatedCredential();
    assertUpdateRacingARenameIsNotFound();
    assertDeleteWaitingBehindAWriteSeesATableItCreated();
  }

  /** A drop that waits for a concurrent rename must not delete the renamed external location. */
  private void assertDropRacingARenameDoesNotDeleteTheRenamedExternalLocation() throws Exception {
    UUID id = UUID.fromString(create("drop_race", raceUrl("drop_race")).getId());
    externalLocationsToDelete.remove("drop_race");
    externalLocationsToDelete.add("drop_race_renamed");

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held ->
                    TestDatabase.setColumn(
                        held, ExternalLocationDAO.class, id, "name", "drop_race_renamed"),
                () -> {
                  externalLocationOperations.deleteExternalLocation("drop_race", Optional.empty());
                  return null;
                }),
        ErrorCode.NOT_FOUND,
        "External location not found");

    assertThat(externalLocationOperations.getExternalLocation("drop_race_renamed").getId())
        .isEqualTo(id.toString());
  }

  /** A rename that waits for a concurrent edit of another column keeps that edit. */
  private void assertRenameKeepsAConcurrentCommentEdit() throws Exception {
    UUID id = UUID.fromString(create("edit_race", raceUrl("edit_race")).getId());
    externalLocationsToDelete.remove("edit_race");
    externalLocationsToDelete.add("edited");

    runBlockedByHeldWrite(
        held ->
            TestDatabase.setColumn(held, ExternalLocationDAO.class, id, "comment", "held comment"),
        () ->
            externalLocationOperations.updateExternalLocation(
                "edit_race", new UpdateExternalLocation().newName("edited")));

    ExternalLocationInfo renamed = externalLocationOperations.getExternalLocation("edited");
    assertThat(renamed.getId()).isEqualTo(id.toString());
    assertThat(renamed.getComment()).isEqualTo("held comment");
  }

  /** A comment-only update that waits for a concurrent credential change names that credential. */
  private void assertCommentUpdateReturnsTheConcurrentlyChangedCredentialName() throws Exception {
    UUID id = UUID.fromString(create("cred_race", raceUrl("cred_race")).getId());
    UUID anotherCredentialId = UUID.fromString(anotherCredentialInfo.getId());

    ExternalLocationInfo updated =
        runBlockedByHeldWrite(
            held ->
                TestDatabase.setColumn(
                    held, ExternalLocationDAO.class, id, "credentialId", anotherCredentialId),
            () ->
                externalLocationOperations.updateExternalLocation(
                    "cred_race", new UpdateExternalLocation().comment("patched")));

    assertThat(updated.getCredentialId()).isEqualTo(anotherCredentialInfo.getId());
    assertThat(updated.getCredentialName()).isEqualTo(ANOTHER_CREDENTIAL_NAME);
    assertThat(updated.getComment()).isEqualTo("patched");
    ExternalLocationInfo stored = externalLocationOperations.getExternalLocation("cred_race");
    assertThat(stored.getComment()).isEqualTo("patched");
    assertThat(stored.getCredentialName()).isEqualTo(ANOTHER_CREDENTIAL_NAME);
  }

  /** A comment-only update that waits for a credential created after it started names that one. */
  private void assertCommentUpdateReturnsTheNameOfAConcurrentlyCreatedCredential()
      throws Exception {
    UUID id = UUID.fromString(create("new_cred_race", raceUrl("new_cred_race")).getId());
    CredentialDAO newCredential =
        CredentialDAO.from(
            new io.unitycatalog.server.model.CreateCredentialRequest()
                .name(NEW_CREDENTIAL_NAME)
                .purpose(io.unitycatalog.server.model.CredentialPurpose.STORAGE)
                .awsIamRole(
                    new io.unitycatalog.server.model.AwsIamRoleRequest().roleArn(DUMMY_ROLE_ARN)),
            "test-user",
            new EncryptedCredentialSecretStore(Optional.empty()));

    ExternalLocationInfo updated =
        runBlockedByHeldWrite(
            held -> {
              held.persist(newCredential);
              TestDatabase.setColumn(
                  held, ExternalLocationDAO.class, id, "credentialId", newCredential.getId());
            },
            () ->
                externalLocationOperations.updateExternalLocation(
                    "new_cred_race", new UpdateExternalLocation().comment("patched")));

    assertThat(updated.getCredentialId()).isEqualTo(newCredential.getId().toString());
    assertThat(updated.getCredentialName()).isEqualTo(NEW_CREDENTIAL_NAME);
    assertThat(updated.getComment()).isEqualTo("patched");
    ExternalLocationInfo stored = externalLocationOperations.getExternalLocation("new_cred_race");
    assertThat(stored.getComment()).isEqualTo("patched");
    assertThat(stored.getCredentialName()).isEqualTo(NEW_CREDENTIAL_NAME);
    credentialOperations.deleteCredential(NEW_CREDENTIAL_NAME, Optional.of(true));
  }

  /** An update that waits for a concurrent rename of the location misses it, changing nothing. */
  private void assertUpdateRacingARenameIsNotFound() throws Exception {
    UUID id = UUID.fromString(create("update_race", raceUrl("update_race")).getId());
    externalLocationsToDelete.remove("update_race");
    externalLocationsToDelete.add("update_race_renamed");

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held ->
                    TestDatabase.setColumn(
                        held, ExternalLocationDAO.class, id, "name", "update_race_renamed"),
                () ->
                    externalLocationOperations.updateExternalLocation(
                        "update_race", new UpdateExternalLocation().comment("lost"))),
        ErrorCode.NOT_FOUND,
        "External location not found");

    ExternalLocationInfo renamed =
        externalLocationOperations.getExternalLocation("update_race_renamed");
    assertThat(renamed.getId()).isEqualTo(id.toString());
    assertThat(renamed.getComment()).isNull();
  }

  /** A delete sees the table inserted by a transaction that simulates a writer holding the row. */
  private void assertDeleteWaitingBehindAWriteSeesATableItCreated() throws Exception {
    String url = raceUrl("delete_race");
    UUID id = UUID.fromString(create("delete_race", url).getId());
    UUID tableId = UUID.randomUUID();
    UUID schemaId =
        UUID.fromString(schemaOperations.getSchema(CATALOG_NAME + "." + SCHEMA_NAME).getSchemaId());

    assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  // Holds the location row, and creates a table under it in the same commit.
                  TestDatabase.setColumn(held, ExternalLocationDAO.class, id, "comment", "held");
                  held.persist(
                      TableInfoDAO.builder()
                          .id(tableId)
                          .name("race_table")
                          .schemaId(schemaId)
                          .type(TableType.EXTERNAL.getValue())
                          .dataSourceFormat(DataSourceFormat.DELTA.getValue())
                          .url(url + "/t")
                          .columnCount(0)
                          .createdAt(new Date())
                          .build());
                },
                () -> {
                  delete("delete_race", Optional.of(false));
                  return null;
                }),
        ErrorCode.INVALID_ARGUMENT,
        "External location still used by table '" + tableId + "'");

    assertThat(externalLocationOperations.getExternalLocation("delete_race").getId())
        .isEqualTo(id.toString());
    assertThat(
            tableOperations.getTable(CATALOG_NAME + "." + SCHEMA_NAME + ".race_table").getTableId())
        .isEqualTo(tableId.toString());
  }

  /** A URL of its own for a race case, outside every other location's. */
  private String raceUrl(String name) {
    return testUrl() + "/" + name;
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
