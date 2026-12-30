package io.unitycatalog.server.persist.utils;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsCredentials;
import io.unitycatalog.server.model.AzureUserDelegationSAS;
import io.unitycatalog.server.model.ExternalLocationSettings;
import io.unitycatalog.server.model.GcpOauthToken;
import io.unitycatalog.server.model.S3CompatibleSettings;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.LocationCredential;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.CredentialUse;
import io.unitycatalog.server.service.credential.StorageCredentialVendor;
import io.unitycatalog.server.service.credential.aws.S3BucketRegions;
import io.unitycatalog.server.service.credential.azure.ADLSLocationUtils;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.UriScheme;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.azure.adlsv2.ADLSFileIO;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

/** Default {@link FileOperations}: builds credential-vended Iceberg {@link FileIO}s. */
public class FileOperationsImpl implements FileOperations {

  private static final Logger LOGGER = LoggerFactory.getLogger(FileOperationsImpl.class);

  private final StorageCredentialVendor storageCredentialVendor;
  // Holds the configured s3.region.N per bucket, and looks up the others.
  private final S3BucketRegions s3BucketRegions;

  public FileOperationsImpl(
      StorageCredentialVendor storageCredentialVendor, ServerProperties serverProperties) {
    this(storageCredentialVendor, serverProperties, S3Client::builder);
  }

  /**
   * Creates file operations that resolve an unconfigured bucket's region with the given S3 client
   * builder; the no-supplier constructor uses {@link S3Client#builder}.
   *
   * @param s3ClientBuilderSupplier supplies the builder for the anonymous region-discovery client
   */
  public FileOperationsImpl(
      StorageCredentialVendor storageCredentialVendor,
      ServerProperties serverProperties,
      Supplier<S3ClientBuilder> s3ClientBuilderSupplier) {
    this(
        storageCredentialVendor,
        new S3BucketRegions(serverProperties.getS3Configurations(), s3ClientBuilderSupplier));
  }

  /**
   * Creates file operations that look up bucket regions through the given, shared, lookup, which
   * holds the server's configured regions.
   */
  public FileOperationsImpl(
      StorageCredentialVendor storageCredentialVendor, S3BucketRegions s3BucketRegions) {
    this.storageCredentialVendor = storageCredentialVendor;
    this.s3BucketRegions = s3BucketRegions;
  }

  // TODO: Cache fileIOs
  @Override
  public FileIO getFileIO(NormalizedURL rootPath, Set<CredentialContext.Privilege> privileges) {
    return createFileIO(
        rootPath, () -> serverFileIOConfig(rootPath, privileges, CredentialUse.SERVER));
  }

  @Override
  public FileIO getFileIO(
      NormalizedURL rootPath,
      Set<CredentialContext.Privilege> privileges,
      Optional<LocationCredential> credential) {
    return createFileIO(
        rootPath,
        () ->
            toFileIOConfig(
                rootPath,
                storageCredentialVendor.vendCredential(
                    rootPath, privileges, CredentialUse.SERVER, credential),
                Optional.empty()));
  }

  private FileIO createFileIO(NormalizedURL rootPath, Supplier<Map<String, String>> config) {
    return switch (UriScheme.fromURI(rootPath.toUri())) {
      // Local paths are served by SimpleLocalFileIO (backed by java.nio + iceberg-core). We
      // deliberately do NOT route these through ResolvingFileIO: it resolves the file:// scheme to
      // Iceberg's HadoopFileIO, which requires hadoop-client-runtime on the classpath. The server
      // only depends on hadoop-client-api, and SimpleLocalFileIO covers the local read and
      // directory operations we need without that heavy runtime dependency.
      case FILE, NULL -> new SimpleLocalFileIO(Paths.get(rootPath.toUri()));
      case S3, GS, ABFS, ABFSS -> {
        ResolvingFileIO fileio = new ResolvingFileIO();
        fileio.initialize(config.get());
        yield fileio;
      }
    };
  }

  /**
   * Returns fresh, write-enabled prefix operations sharing the attempt's cancellation checks.
   *
   * <p>Cloud cleanup uses the provider's default request settings. Cancellation is checked between
   * batches and does not impose a timeout on an in-flight storage call.
   */
  @Override
  public SupportsPrefixOperations getCleanupFileIO(
      NormalizedURL rootPath, UUID resourceId, CooperativeDeadline deadline) {
    return switch (UriScheme.fromURI(rootPath.toUri())) {
      case FILE, NULL -> new SimpleLocalFileIO(Paths.get(rootPath.toUri()), deadline);
      case S3 -> {
        // Not a ResolvingFileIO: deleting objects by their exact keys needs the S3FileIO's client.
        S3FileIO fileIO = new S3FileIO();
        fileIO.initialize(
            serverFileIOConfig(
                rootPath, CredentialContext.READ_WRITE, CredentialUse.cleanup(resourceId)));
        yield new InterruptiblePrefixOperations(fileIO, rootPath + "/", deadline);
      }
      case GS -> {
        // Not a ResolvingFileIO: deleting objects by their exact names needs the GCSFileIO's
        // client.
        GCSFileIO fileIO = new GCSFileIO();
        fileIO.initialize(
            serverFileIOConfig(
                rootPath, CredentialContext.READ_WRITE, CredentialUse.cleanup(resourceId)));
        yield new InterruptiblePrefixOperations(fileIO, rootPath + "/", deadline);
      }
      case ABFS, ABFSS -> {
        ADLSFileIO fileIO = new ADLSFileIO();
        fileIO.initialize(
            serverFileIOConfig(
                rootPath, CredentialContext.READ_WRITE, CredentialUse.cleanup(resourceId)));
        yield new ADLSPrefixOperations(fileIO, rootPath + "/", deadline);
      }
    };
  }

  @Override
  public Map<String, String> getFileIOConfig(
      NormalizedURL path,
      Set<CredentialContext.Privilege> privileges,
      Optional<String> credentialsEndpoint) {
    UriScheme scheme = UriScheme.fromURI(path.toUri());
    if (scheme == UriScheme.FILE || scheme == UriScheme.NULL) {
      // Local (file://) paths need no FileIO config. The vend returns no credential, but an
      // audited vendor records the access.
      storageCredentialVendor.vendCredential(path, privileges, CredentialUse.CLIENT);
      return Map.of();
    }
    return toFileIOConfig(
        path,
        storageCredentialVendor.vendCredential(path, privileges, CredentialUse.CLIENT),
        credentialsEndpoint);
  }

  @Override
  public Map<String, String> getFileIOConfig(
      NormalizedURL path,
      Set<CredentialContext.Privilege> privileges,
      Optional<String> credentialsEndpoint,
      Optional<LocationCredential> credential) {
    TemporaryCredentials vended =
        storageCredentialVendor.vendCredential(path, privileges, CredentialUse.CLIENT, credential);
    UriScheme scheme = UriScheme.fromURI(path.toUri());
    return scheme == UriScheme.FILE || scheme == UriScheme.NULL
        ? Map.of()
        : toFileIOConfig(path, vended, credentialsEndpoint);
  }

  /** The FileIO config for credentials the server uses itself, labeled with their purpose. */
  private Map<String, String> serverFileIOConfig(
      NormalizedURL path, Set<CredentialContext.Privilege> privileges, CredentialUse use) {
    return toFileIOConfig(
        path, storageCredentialVendor.vendCredential(path, privileges, use), Optional.empty());
  }

  private Map<String, String> toFileIOConfig(
      NormalizedURL path, TemporaryCredentials cred, Optional<String> credentialsEndpoint) {
    if (cred.getAzureUserDelegationSas() != null) {
      return getADLSConfig(
          path, cred.getAzureUserDelegationSas(), cred.getExpirationTime(), credentialsEndpoint);
    } else if (cred.getGcpOauthToken() != null) {
      return getGCSConfig(cred.getGcpOauthToken(), cred.getExpirationTime(), credentialsEndpoint);
    } else if (cred.getAwsTempCredentials() != null || cred.getExternalLocationSettings() != null) {
      // A vend for S3-compatible storage without keys carries only the location's settings.
      return getS3Config(
          path,
          Optional.ofNullable(cred.getAwsTempCredentials()).orElseGet(AwsCredentials::new),
          Optional.ofNullable(cred.getExternalLocationSettings())
              .map(ExternalLocationSettings::getS3Compatible),
          cred.getExpirationTime(),
          credentialsEndpoint);
    } else {
      // Cloud vend returned no recognized credential type. This should not happen for a cloud
      // scheme, so fail loudly rather than silently returning an empty (credential-less) config
      // that would later surface as an opaque access-denied error.
      throw new BaseException(
          ErrorCode.INTERNAL, "No recognized storage credential was vended for location: " + path);
    }
  }

  private Map<String, String> getADLSConfig(
      NormalizedURL path,
      AzureUserDelegationSAS azureUserDelegationSAS,
      Long expirationTime,
      Optional<String> credentialsEndpoint) {
    ADLSLocationUtils.ADLSLocationParts locationParts = ADLSLocationUtils.parseLocation(path);
    Map<String, String> config = new HashMap<>();
    config.put(
        AzureProperties.ADLS_SAS_TOKEN_PREFIX + locationParts.account(),
        azureUserDelegationSAS.getSasToken());
    if (expirationTime != null) {
      config.put(
          AzureProperties.ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX + locationParts.account(),
          Long.toString(expirationTime));
    }
    credentialsEndpoint.ifPresent(
        endpoint -> config.put(AzureProperties.ADLS_REFRESH_CREDENTIALS_ENDPOINT, endpoint));
    return Map.copyOf(config);
  }

  private Map<String, String> getGCSConfig(
      GcpOauthToken gcpOauthToken, Long expirationTime, Optional<String> credentialsEndpoint) {
    Map<String, String> config = new HashMap<>();
    config.put(GCPProperties.GCS_OAUTH2_TOKEN, gcpOauthToken.getOauthToken());
    if (expirationTime != null) {
      config.put(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT, Long.toString(expirationTime));
    }
    credentialsEndpoint.ifPresent(
        endpoint -> config.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT, endpoint));
    return Map.copyOf(config);
  }

  private Map<String, String> getS3Config(
      NormalizedURL path,
      AwsCredentials awsCredentials,
      Optional<S3CompatibleSettings> s3Compatible,
      Long expirationTime,
      Optional<String> credentialsEndpoint) {
    Map<String, String> config = new HashMap<>();
    // Keys are absent when the path's credential vends only the location's settings (endpoint,
    // region, path style), and the session token is absent for a static key pair.
    Optional.ofNullable(awsCredentials.getAccessKeyId())
        .ifPresent(v -> config.put(S3FileIOProperties.ACCESS_KEY_ID, v));
    Optional.ofNullable(awsCredentials.getSecretAccessKey())
        .ifPresent(v -> config.put(S3FileIOProperties.SECRET_ACCESS_KEY, v));
    Optional.ofNullable(awsCredentials.getSessionToken())
        .ifPresent(v -> config.put(S3FileIOProperties.SESSION_TOKEN, v));
    if (s3Compatible.isPresent()) {
      // S3-compatible storage: the bucket is not on AWS, so its region and addressing style are
      // vended with the endpoint rather than discovered here.
      config.put(S3FileIOProperties.ENDPOINT, s3Compatible.get().getEndpoint());
      config.put(
          S3FileIOProperties.PATH_STYLE_ACCESS,
          String.valueOf(Boolean.TRUE.equals(s3Compatible.get().getPathStyleAccess())));
      config.put(
          AwsClientProperties.CLIENT_REGION,
          Optional.ofNullable(s3Compatible.get().getRegion())
              .orElse(S3BucketRegions.DEFAULT_S3_COMPATIBLE_REGION));
    } else {
      config.put(AwsClientProperties.CLIENT_REGION, getRegion(path));
    }
    // Iceberg's refreshing credentials provider requires a session token, so a vended key pair goes
    // without its lifetime and the refresh endpoint, and an Iceberg client keeps it until the table
    // is loaded again.
    if (awsCredentials.getSessionToken() != null) {
      if (expirationTime != null) {
        // Without this, an Iceberg client cannot tell when the session it was handed dies, so it
        // neither renews ahead of the expiry nor treats the credential as expiring at all.
        config.put(S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS, Long.toString(expirationTime));
      }
      credentialsEndpoint.ifPresent(
          endpoint -> config.put(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT, endpoint));
    }
    return Map.copyOf(config);
  }

  /**
   * The configured region of the AWS bucket of {@code path}, otherwise the region it reports.
   *
   * @throws BaseException {@code INVALID_ARGUMENT} if {@code path} has no valid bucket name, which
   *     is checked as written: {@link NormalizedURL#getStorageBase()} decodes escapes; {@code
   *     FAILED_PRECONDITION} if the region cannot be determined, or {@code INTERNAL} if the lookup
   *     failed transiently (retriable); see {@link S3BucketRegions#getAwsRegion}
   */
  private String getRegion(NormalizedURL path) {
    return s3BucketRegions.getAwsRegion(path.getS3Bucket());
  }
}
