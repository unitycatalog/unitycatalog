package io.unitycatalog.server.service.credential;

import com.google.auth.oauth2.AccessToken;
import io.unitycatalog.server.model.AwsCredentials;
import io.unitycatalog.server.model.AzureUserDelegationSAS;
import io.unitycatalog.server.model.ExternalLocationSettings;
import io.unitycatalog.server.model.GcpOauthToken;
import io.unitycatalog.server.model.S3CompatibleSettings;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.service.credential.aws.AwsCredentialVendor;
import io.unitycatalog.server.service.credential.azure.AzureCredential;
import io.unitycatalog.server.service.credential.azure.AzureCredentialVendor;
import io.unitycatalog.server.service.credential.gcp.GcpCredentialVendor;
import io.unitycatalog.server.utils.GcpApplicationDefaultCredentials;
import io.unitycatalog.server.utils.ServerProperties;
import software.amazon.awssdk.services.sts.model.Credentials;

public class CloudCredentialVendor implements AutoCloseable {

  private final AwsCredentialVendor awsCredentialVendor;
  private final AzureCredentialVendor azureCredentialVendor;
  private final GcpCredentialVendor gcpCredentialVendor;

  public CloudCredentialVendor(ServerProperties serverProperties) {
    this(serverProperties, GcpApplicationDefaultCredentials.DEFAULT);
  }

  public CloudCredentialVendor(
      ServerProperties serverProperties, GcpApplicationDefaultCredentials gcpDefaultCredentials) {
    this.awsCredentialVendor = new AwsCredentialVendor(serverProperties);
    this.azureCredentialVendor = new AzureCredentialVendor(serverProperties);
    this.gcpCredentialVendor = new GcpCredentialVendor(serverProperties, gcpDefaultCredentials);
  }

  public CloudCredentialVendor(
      AwsCredentialVendor awsCredentialVendor,
      AzureCredentialVendor azureCredentialVendor,
      GcpCredentialVendor gcpCredentialVendor) {
    this.awsCredentialVendor = awsCredentialVendor;
    this.azureCredentialVendor = azureCredentialVendor;
    this.gcpCredentialVendor = gcpCredentialVendor;
  }

  /** Closes the clients of the AWS and Azure vendors. */
  @Override
  public void close() {
    try {
      if (awsCredentialVendor != null) {
        awsCredentialVendor.close();
      }
    } finally {
      if (azureCredentialVendor != null) {
        azureCredentialVendor.close();
      }
    }
  }

  public TemporaryCredentials vendCredential(CredentialContext context) {
    return switch (context.getStorageScheme()) {
      case ABFS, ABFSS -> vendAzureCredential(context);
      case GS -> vendGcpCredential(context);
      case S3 -> vendAwsCredential(context);
      // For local file system, we return empty credentials
      case FILE, NULL -> new TemporaryCredentials();
    };
  }

  private TemporaryCredentials vendAzureCredential(CredentialContext context) {
    AzureCredential azureCredential = azureCredentialVendor.vendAzureCredential(context);
    return new TemporaryCredentials()
        .azureUserDelegationSas(
            new AzureUserDelegationSAS().sasToken(azureCredential.getSasToken()))
        .expirationTime(azureCredential.getExpirationTimeInEpochMillis());
  }

  private TemporaryCredentials vendGcpCredential(CredentialContext context) {
    AccessToken gcpToken = gcpCredentialVendor.vendGcpCredential(context);
    return new TemporaryCredentials()
        .gcpOauthToken(new GcpOauthToken().oauthToken(gcpToken.getTokenValue()))
        .expirationTime(gcpToken.getExpirationTime().getTime());
  }

  private TemporaryCredentials vendAwsCredential(CredentialContext context) {
    TemporaryCredentials temporaryCredentials =
        new TemporaryCredentials().externalLocationSettings(s3CompatibleSettings(context));
    Credentials credentials = awsCredentialVendor.vendAwsCredentials(context);
    temporaryCredentials.awsTempCredentials(
        new AwsCredentials()
            .accessKeyId(credentials.accessKeyId())
            .secretAccessKey(credentials.secretAccessKey())
            .sessionToken(credentials.sessionToken()));
    // Explicitly set the expiration time for the temporary credentials if it's a non-static
    // credential. For static credential, the expiration time can be nullable.
    if (credentials.expiration() != null) {
      temporaryCredentials.expirationTime(credentials.expiration().toEpochMilli());
    }
    return temporaryCredentials;
  }

  /**
   * @return the settings of the external location covering the path, which a client needs beside
   *     the keys to reach S3-compatible storage, or null for AWS S3
   */
  static ExternalLocationSettings s3CompatibleSettings(CredentialContext context) {
    return context
        .getS3Endpoint()
        .map(
            endpoint ->
                new ExternalLocationSettings()
                    .s3Compatible(
                        new S3CompatibleSettings()
                            .endpoint(endpoint)
                            .region(context.getS3Region().orElse(null))
                            .pathStyleAccess(context.getS3PathStyleAccess().orElse(false))))
        .orElse(null);
  }
}
