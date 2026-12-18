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
import io.unitycatalog.server.utils.UriScheme;
import java.util.Optional;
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

  /**
   * Checks the cloud limits a vend for this context, or storing objects at its locations, would
   * hit, without calling the cloud.
   *
   * @param extent whether objects are stored under the locations, or a location may name one
   * @return why the locations can't be used, or empty
   */
  public Optional<String> limitViolation(CredentialContext context, StorageLimits.Extent extent) {
    return switch (context.getStorageScheme()) {
      case ABFS, ABFSS -> azureCredentialVendor.limitViolation(context, extent);
      case GS -> gcpCredentialVendor.limitViolation(context, extent);
      case S3 -> awsCredentialVendor.limitViolation(context, extent);
      case FILE, NULL -> Optional.empty();
    };
  }

  /**
   * Checks only the cloud limits of {@link #limitViolation} that hold whatever the storage
   * credential is, for a location whose credential can't be resolved: the GCS object name limit and
   * the Azure limits. Whether S3 limits apply at all depends on the credential, since S3-compatible
   * storage is not checked.
   *
   * @return why the locations can't be used with any credential, or empty
   */
  public Optional<String> credentialIndependentLimitViolation(
      CredentialContext context, StorageLimits.Extent extent) {
    return switch (context.getStorageScheme()) {
      case ABFS, ABFSS -> azureCredentialVendor.limitViolation(context, extent);
      case GS -> gcpCredentialVendor.objectNameViolation(context, extent);
      case S3, FILE, NULL -> Optional.empty();
    };
  }

  /**
   * Checks only the cloud limits of {@link #limitViolation} that depend on the storage credential
   * of the context: the AWS STS session policy and the GCS access boundary.
   *
   * @return why a vend for the context would fail on its credential, or empty
   */
  public Optional<String> credentialLimitViolation(CredentialContext context) {
    return switch (context.getStorageScheme()) {
      case S3 -> awsCredentialVendor.sessionPolicyViolation(context);
      case GS -> gcpCredentialVendor.accessBoundaryViolation(context);
      case ABFS, ABFSS, FILE, NULL -> Optional.empty();
    };
  }

  /**
   * Whether {@link #limitViolation} reads the storage credential of a location with this scheme. S3
   * builds its policy from the credential. GCS builds an access boundary only for a location
   * without one, since it can't vend with a storage credential yet.
   */
  public boolean limitsDependOnCredential(UriScheme scheme) {
    return switch (scheme) {
      case S3, GS -> true;
      case ABFS, ABFSS, FILE, NULL -> false;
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
