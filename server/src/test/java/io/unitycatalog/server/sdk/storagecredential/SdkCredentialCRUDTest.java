package io.unitycatalog.server.sdk.storagecredential;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.AwsIamRoleRequest;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CredentialInfo;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.UpdateCredentialRequest;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.credential.BaseCredentialCRUDTest;
import io.unitycatalog.server.base.credential.CredentialOperations;
import io.unitycatalog.server.base.externallocation.ExternalLocationOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.externallocation.SdkExternalLocationOperations;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Date;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

public class SdkCredentialCRUDTest extends BaseCredentialCRUDTest {
  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected CredentialOperations createCredentialOperations(ServerConfig config) {
    return new SdkCredentialOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected ExternalLocationOperations createExternalLocationOperations(ServerConfig config) {
    return new SdkExternalLocationOperations(TestUtils.createApiClient(config));
  }

  // The CLI always sends a purpose, so only a request built through the client can leave it out.
  @Test
  public void testCreateCredentialWithoutPurposeIsRejected() throws ApiException {
    assertApiException(
        () ->
            credentialOperations.createCredential(
                new CreateCredentialRequest()
                    .name("uc_testcredential")
                    .awsIamRole(
                        new AwsIamRoleRequest()
                            .roleArn("arn:aws:iam::123456789012:role/role-name"))),
        ErrorCode.INVALID_ARGUMENT,
        "purpose is required.");
    assertThat(credentialOperations.listCredentials(Optional.empty(), CredentialPurpose.STORAGE))
        .isEmpty();
  }

  // The client sends only valid purposes, so a raw request checks that an unknown one is rejected.
  @Test
  public void testListCredentialsByPurpose() throws Exception {
    credentialOperations.createCredential(
        new CreateCredentialRequest()
            .name("uc_testcredential")
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(
                new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/role-name")));
    for (CredentialPurpose purpose : new CredentialPurpose[] {CredentialPurpose.STORAGE, null}) {
      assertThat(credentialOperations.listCredentials(Optional.empty(), purpose))
          .extracting(CredentialInfo::getName)
          .containsExactly("uc_testcredential");
    }

    AggregatedHttpResponse response =
        WebClient.of(serverConfig.getServerUrl())
            .blocking()
            .get("/api/2.1/unity-catalog/credentials?purpose=BOGUS");
    assertThat(response.status().code()).isEqualTo(400);
    JsonNode json = new ObjectMapper().readTree(response.contentUtf8());
    assertThat(json.get("error_code").asText()).isEqualTo("INVALID_ARGUMENT");
    assertThat(json.get("message").asText())
        .isEqualTo("unknown enum value: BOGUS (expected: [STORAGE])");
  }

  private static CreateCredentialRequest credentialNamed(String name) {
    return new CreateCredentialRequest()
        .name(name)
        .purpose(CredentialPurpose.STORAGE)
        .awsIamRole(new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/role-name"));
  }

  @Test
  public void testMixedCaseNamesAreLowercased() throws ApiException {
    assertThat(credentialOperations.createCredential(credentialNamed("Prod_Role")).getName())
        .isEqualTo("prod_role");
    assertThat(credentialOperations.getCredential("PROD_ROLE").getName()).isEqualTo("prod_role");
    assertThat(
            credentialOperations
                .updateCredential("Prod_Role", new UpdateCredentialRequest().newName("Dev_Role"))
                .getName())
        .isEqualTo("dev_role");
    credentialOperations.deleteCredential("DEV_ROLE", Optional.empty());
    assertThat(credentialOperations.listCredentials(Optional.empty(), CredentialPurpose.STORAGE))
        .isEmpty();
  }

  @Test
  public void testLosingARaceToTheSameNameIsAlreadyExists() throws Exception {
    CredentialInfo first = credentialOperations.createCredential(credentialNamed("first"));
    credentialOperations.createCredential(credentialNamed("second"));
    assertLosesNameRace(
        CredentialDAO.class,
        session ->
            session.persist(
                CredentialDAO.builder()
                    .id(UUID.randomUUID())
                    .name("raced")
                    .credentialType(CredentialDAO.CredentialType.AWS_IAM_ROLE)
                    .credential("{}")
                    .purpose(io.unitycatalog.server.model.CredentialPurpose.STORAGE)
                    .createdAt(new Date())
                    .build()),
        () -> credentialOperations.createCredential(credentialNamed("raced")),
        ErrorCode.STORAGE_CREDENTIAL_ALREADY_EXISTS);
    assertLosesNameRace(
        CredentialDAO.class,
        session ->
            TestDatabase.setColumn(
                session, CredentialDAO.class, UUID.fromString(first.getId()), "name", "renamed"),
        () ->
            credentialOperations.updateCredential(
                "second", new UpdateCredentialRequest().newName("renamed")),
        ErrorCode.STORAGE_CREDENTIAL_ALREADY_EXISTS);
  }
}
