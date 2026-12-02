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
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.azure.adlsv2.ADLSFileIO;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** Default {@link FileOperations}: builds credential-vended Iceberg {@link FileIO}s. */
public class FileOperationsImpl implements FileOperations {

  private static final Logger LOGGER = LoggerFactory.getLogger(FileOperationsImpl.class);

  private final StorageCredentialVendor storageCredentialVendor;
  // Per-bucket S3 region: seeded from the configured s3.region.N, then filled by HeadBucket
  // discovery for buckets that have none configured. A discovered region is cached for reuse.
  private final Map<NormalizedURL, String> s3BucketRegionMap;
  private final Supplier<S3ClientBuilder> s3ClientBuilderSupplier;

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
    this.storageCredentialVendor = storageCredentialVendor;
    this.s3ClientBuilderSupplier = s3ClientBuilderSupplier;
    this.s3BucketRegionMap = new ConcurrentHashMap<>();
    serverProperties
        .getS3Configurations()
        .forEach(
            (bucket, config) -> {
              if (config.getRegion() != null) {
                s3BucketRegionMap.put(bucket, config.getRegion());
              }
            });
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
      case S3, GS -> {
        ResolvingFileIO fileIO = new ResolvingFileIO();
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
      config.put(AwsClientProperties.CLIENT_REGION, getRegion(path.getStorageBase()));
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

  /** The configured region of an AWS bucket, otherwise its discovered region cached per bucket. */
  private String getRegion(NormalizedURL storageBase) {
    // Discovery runs outside any map lock (get + putIfAbsent rather than computeIfAbsent): a bucket
    // whose discovery fails is never cached and so is re-probed on every request, and holding the
    // bin lock across HeadBucket would serialize those probes and pile request threads up on it.
    String s3Region = s3BucketRegionMap.get(storageBase);
    if (s3Region == null) {
      s3Region = discoverRegion(storageBase);
      s3BucketRegionMap.putIfAbsent(storageBase, s3Region);
    }
    return s3Region;
  }

  /**
   * Resolves the AWS region for a bucket via an anonymous HeadBucket. S3 returns the region in the
   * {@code x-amz-bucket-region} header even on cross-region (301) and access-denied (403)
   * responses, so no credentials or bucket permissions are required. A bootstrap region is set only
   * because the SDK needs one to build a client; the anonymous request is not signed against it.
   *
   * @throws BaseException {@code FAILED_PRECONDITION} if the region cannot be determined
   *     (permanent, e.g. no such bucket), or {@code INTERNAL} if discovery failed transiently
   *     (retriable)
   */
  private String discoverRegion(NormalizedURL storageBase) {
    String bucket = storageBase.toUri().getHost();
    try (S3Client s3Client =
        s3ClientBuilderSupplier
            .get()
            .credentialsProvider(AnonymousCredentialsProvider.create())
            .region(Region.US_EAST_1)
            .build()) {
      return S3BucketRegions.headBucketRegion(s3Client, bucket)
          .orElseThrow(() -> permanentRegionError(storageBase, null));
    } catch (S3Exception e) {
      // A 5xx, throttling, or 408 request-timeout response is transient; any other definitive 4xx
      // without the region header (e.g. no such bucket) means the region cannot be determined.
      if (S3BucketRegions.isTransient(e)) {
        throw transientRegionError(storageBase, e);
      }
      throw permanentRegionError(storageBase, e);
    } catch (SdkException e) {
      // Network, timeout, or other SDK failures leave the region undetermined; retriable.
      throw transientRegionError(storageBase, e);
    }
  }

  private static BaseException permanentRegionError(NormalizedURL storageBase, Throwable cause) {
    // The cause is not surfaced to the caller, so log the underlying S3 error for diagnosis.
    LOGGER.warn(
        "Could not resolve the AWS region for S3 bucket {}: {}",
        storageBase,
        cause == null ? "HeadBucket returned no region" : cause.getMessage());
    // FAILED_PRECONDITION, not INVALID_ARGUMENT: the request is well-formed and the caller cannot
    // fix this — the region is unresolvable until an operator configures
    // s3.bucketPath.N/s3.region.N
    // (both map to HTTP 400, so this is a clearer label at no wire cost). It is non-retriable.
    return new BaseException(
        ErrorCode.FAILED_PRECONDITION,
        "Could not resolve the AWS region for S3 bucket "
            + storageBase
            + "; configure the matching s3.bucketPath.N and s3.region.N.",
        cause);
  }

  private static BaseException transientRegionError(NormalizedURL storageBase, Throwable cause) {
    // Transient failures are retried silently by the client, so log the underlying S3 error.
    LOGGER.warn(
        "Transient failure resolving the AWS region for S3 bucket {}: {}",
        storageBase,
        cause == null ? "unknown" : cause.getMessage());
    return new BaseException(
        ErrorCode.INTERNAL,
        "Could not resolve the AWS region for S3 bucket " + storageBase + "; retry the request.",
        cause);
  }
}
