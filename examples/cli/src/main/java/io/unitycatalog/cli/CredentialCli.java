package io.unitycatalog.cli;

import static io.unitycatalog.cli.utils.CliUtils.postProcessAndPrintOutput;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import io.unitycatalog.cli.utils.CliException;
import io.unitycatalog.cli.utils.CliParams;
import io.unitycatalog.cli.utils.CliUtils;
import io.unitycatalog.cli.utils.Pagination;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CredentialsApi;
import io.unitycatalog.client.model.AwsIamRoleRequest;
import io.unitycatalog.client.model.AzureServicePrincipalRequest;
import io.unitycatalog.client.model.CreateCredentialRequest;
import io.unitycatalog.client.model.CredentialInfo;
import io.unitycatalog.client.model.CredentialPurpose;
import io.unitycatalog.client.model.GcpServiceAccountKeyRequest;
import io.unitycatalog.client.model.GcpServiceAccountRequest;
import io.unitycatalog.client.model.ListCredentialsResponse;
import io.unitycatalog.client.model.S3CompatibleAccessKeyRequest;
import io.unitycatalog.client.model.UpdateCredentialRequest;
import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import org.apache.commons.cli.CommandLine;
import org.json.JSONObject;

public class CredentialCli {

  private static ObjectWriter objectWriter;

  public static void handle(CommandLine cmd, ApiClient apiClient)
      throws JsonProcessingException, ApiException {
    CredentialsApi credentialsApi = new CredentialsApi(apiClient);
    String[] subArgs = cmd.getArgs();
    objectWriter = CliUtils.getObjectWriter(cmd);
    String subCommand = subArgs[1];
    JSONObject json = CliUtils.createJsonFromOptions(cmd);
    String output = CliUtils.EMPTY;
    switch (subCommand) {
      case CliUtils.CREATE:
        output = createCredential(credentialsApi, json);
        break;
      case CliUtils.LIST:
        output = listCredentials(credentialsApi, json);
        break;
      case CliUtils.GET:
        output = getCredential(credentialsApi, json);
        break;
      case CliUtils.UPDATE:
        output = updateCredential(credentialsApi, json);
        break;
      case CliUtils.DELETE:
        output = deleteCredential(credentialsApi, json);
        break;
      default:
        CliUtils.printEntityHelp(CliUtils.CREDENTIAL);
    }
    postProcessAndPrintOutput(cmd, output, subCommand);
  }

  private static Optional<AwsIamRoleRequest> extractAwsIamRole(JSONObject json) {
    if (json.has(CliParams.AWS_IAM_ROLE_ARN.getServerParam())) {
      String awsIamRoleArnStr = json.getString(CliParams.AWS_IAM_ROLE_ARN.getServerParam());
      return Optional.of(new AwsIamRoleRequest().roleArn(awsIamRoleArnStr));
    } else {
      return Optional.empty();
    }
  }

  /**
   * Builds an {@code s3_compatible_access_key} credential from the {@code s3_*} options, if any is
   * given.
   */
  private static Optional<S3CompatibleAccessKeyRequest> extractS3CompatibleAccessKey(
      JSONObject json) {
    List<CliParams> params =
        List.of(
            CliParams.S3_ACCESS_KEY_ID,
            CliParams.S3_SECRET_ACCESS_KEY,
            CliParams.S3_STS_ENDPOINT,
            CliParams.S3_ROLE_ARN);
    if (params.stream().noneMatch(param -> json.has(param.getServerParam()))) {
      return Optional.empty();
    }
    return Optional.of(
        new S3CompatibleAccessKeyRequest()
            .accessKeyId(json.optString(CliParams.S3_ACCESS_KEY_ID.getServerParam(), null))
            .secretAccessKey(json.optString(CliParams.S3_SECRET_ACCESS_KEY.getServerParam(), null))
            .stsEndpoint(json.optString(CliParams.S3_STS_ENDPOINT.getServerParam(), null))
            .roleArn(json.optString(CliParams.S3_ROLE_ARN.getServerParam(), null)));
  }

  /**
   * Builds a {@code gcp_service_account_key} credential from the service account's JSON key file,
   * if one is given.
   */
  private static Optional<GcpServiceAccountKeyRequest> extractGcpServiceAccountKey(
      JSONObject json) {
    String path = json.optString(CliParams.GCP_SERVICE_ACCOUNT_KEY_FILE.getServerParam(), null);
    if (path == null) {
      return Optional.empty();
    }
    JsonNode key;
    try {
      key = new ObjectMapper().readTree(new File(path));
    } catch (JsonProcessingException e) {
      // Not e.getMessage(): the parser quotes the offending token, which can be part of the key.
      throw new CliException("The key file " + path + " is not valid JSON.");
    } catch (IOException e) {
      throw new CliException("Cannot read the key file " + path + ": " + e.getMessage());
    }
    // A field the file lacks is left for the server to report.
    return Optional.of(
        new GcpServiceAccountKeyRequest()
            .email(key.path("client_email").asText(null))
            .privateKeyId(key.path("private_key_id").asText(null))
            .privateKey(key.path("private_key").asText(null)));
  }

  /**
   * Builds an {@code azure_service_principal} credential from the {@code azure_*} options, if any
   * is given.
   */
  private static Optional<AzureServicePrincipalRequest> extractAzureServicePrincipal(
      JSONObject json) {
    List<CliParams> params =
        List.of(
            CliParams.AZURE_DIRECTORY_ID,
            CliParams.AZURE_APPLICATION_ID,
            CliParams.AZURE_CLIENT_SECRET);
    if (params.stream().noneMatch(param -> json.has(param.getServerParam()))) {
      return Optional.empty();
    }
    return Optional.of(
        new AzureServicePrincipalRequest()
            .directoryId(json.optString(CliParams.AZURE_DIRECTORY_ID.getServerParam(), null))
            .applicationId(json.optString(CliParams.AZURE_APPLICATION_ID.getServerParam(), null))
            .clientSecret(json.optString(CliParams.AZURE_CLIENT_SECRET.getServerParam(), null)));
  }

  private static Optional<GcpServiceAccountRequest> extractGcpServiceAccount(JSONObject json) {
    if (json.has(CliParams.GCP_SERVICE_ACCOUNT_EMAIL.getServerParam())) {
      String email = json.getString(CliParams.GCP_SERVICE_ACCOUNT_EMAIL.getServerParam());
      return Optional.of(new GcpServiceAccountRequest().serviceAccountEmail(email));
    }
    return Optional.empty();
  }

  private static String createCredential(CredentialsApi credentialsApi, JSONObject json)
      throws JsonProcessingException, ApiException {
    CreateCredentialRequest createCredentialRequest =
        new CreateCredentialRequest()
            .name(json.getString(CliParams.NAME.getServerParam()))
            .comment(json.optString(CliParams.COMMENT.getServerParam(), null))
            .purpose(CredentialPurpose.STORAGE)
            .awsIamRole(extractAwsIamRole(json).orElse(null))
            .s3CompatibleAccessKey(extractS3CompatibleAccessKey(json).orElse(null))
            .gcpServiceAccountKey(extractGcpServiceAccountKey(json).orElse(null))
            .gcpServiceAccount(extractGcpServiceAccount(json).orElse(null))
            .azureServicePrincipal(extractAzureServicePrincipal(json).orElse(null));
    CredentialInfo credentialInfo = credentialsApi.createCredential(createCredentialRequest);
    return objectWriter.writeValueAsString(credentialInfo);
  }

  private static String listCredentials(CredentialsApi credentialsApi, JSONObject json)
      throws JsonProcessingException, ApiException {
    return objectWriter.writeValueAsString(
        Pagination.listAllPages(
            json,
            (maxResults, pageToken) -> credentialsApi.listCredentials(maxResults, pageToken, null),
            ListCredentialsResponse::getCredentials,
            ListCredentialsResponse::getNextPageToken));
  }

  private static String getCredential(CredentialsApi credentialsApi, JSONObject json)
      throws JsonProcessingException, ApiException {
    String name = json.getString(CliParams.NAME.getServerParam());
    CredentialInfo credentialInfo = credentialsApi.getCredential(name);
    return objectWriter.writeValueAsString(credentialInfo);
  }

  private static String updateCredential(CredentialsApi credentialsApi, JSONObject json)
      throws JsonProcessingException, ApiException {
    String name = json.getString(CliParams.NAME.getServerParam());
    json.remove(CliParams.NAME.getServerParam());
    CliUtils.validateUpdateParameters(json, CliUtils.CREDENTIAL, CliUtils.UPDATE);
    UpdateCredentialRequest updateCredentialRequest =
        new UpdateCredentialRequest()
            .newName(json.optString(CliParams.NEW_NAME.getServerParam(), null))
            .comment(json.optString(CliParams.COMMENT.getServerParam(), null))
            .awsIamRole(extractAwsIamRole(json).orElse(null))
            .s3CompatibleAccessKey(extractS3CompatibleAccessKey(json).orElse(null))
            .gcpServiceAccountKey(extractGcpServiceAccountKey(json).orElse(null))
            .gcpServiceAccount(extractGcpServiceAccount(json).orElse(null));
    CredentialInfo credentialInfo = credentialsApi.updateCredential(name, updateCredentialRequest);
    return objectWriter.writeValueAsString(credentialInfo);
  }

  private static String deleteCredential(CredentialsApi credentialsApi, JSONObject json)
      throws ApiException {
    String name = json.getString(CliParams.NAME.getServerParam());
    boolean force = json.optBoolean(CliParams.FORCE.getServerParam(), false);
    credentialsApi.deleteCredential(name, force);
    return CliUtils.EMPTY_JSON;
  }
}
