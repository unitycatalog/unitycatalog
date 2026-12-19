package io.unitycatalog.server.service.credential;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO.CredentialType;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.LocationCredential;
import io.unitycatalog.server.service.credential.aws.AwsCredentialGenerator;
import io.unitycatalog.server.service.credential.aws.S3BucketRegions;
import io.unitycatalog.server.service.credential.aws.S3StorageConfig;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.S3CompatibleStaticKeyVending;
import io.unitycatalog.server.utils.UriScheme;
import io.unitycatalog.server.utils.ValidationUtils;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Vends temporary cloud storage credentials for accessing data at specific paths.
 *
 * <p>This class is responsible for:
 *
 * <ul>
 *   <li>Looking up external location credentials based on the requested path
 *   <li>Delegating to cloud-specific credential vendors (AWS, Azure, GCP)
 *   <li>Returning scoped temporary credentials with appropriate privileges
 * </ul>
 */
public class StorageCredentialVendorImpl implements StorageCredentialVendor {

  private final CloudCredentialVendor cloudCredentialVendor;
  private final ExternalLocationUtils externalLocationUtils;
  private final S3BucketRegions s3BucketRegions;
  // Read once at startup, so one server never mixes the two modes.
  private final S3CompatibleStaticKeyVending staticKeyVending;
  // The s3.endpoint.N of per-bucket configs on S3-compatible storage.
  private final Map<NormalizedURL, S3StorageConfig> perBucketS3CompatibleConfigs = new HashMap<>();

  public StorageCredentialVendorImpl(
      CloudCredentialVendor cloudCredentialVendor,
      ExternalLocationUtils externalLocationUtils,
      ServerProperties serverProperties) {
    this(cloudCredentialVendor, externalLocationUtils, serverProperties, new S3BucketRegions());
  }

  /**
   * @param serverProperties says what clients receive of a key pair
   * @param s3BucketRegions discovers the region of buckets on S3-compatible storage
   */
  public StorageCredentialVendorImpl(
      CloudCredentialVendor cloudCredentialVendor,
      ExternalLocationUtils externalLocationUtils,
      ServerProperties serverProperties,
      S3BucketRegions s3BucketRegions) {
    this.cloudCredentialVendor = cloudCredentialVendor;
    this.externalLocationUtils = externalLocationUtils;
    this.s3BucketRegions = s3BucketRegions;
    this.staticKeyVending = serverProperties.getS3CompatibleStaticKeyVending();
    serverProperties
        .getS3Configurations()
        .forEach(
            (bucket, config) -> {
              if (config.getEndpoint() != null) {
                perBucketS3CompatibleConfigs.put(bucket, config);
              }
            });
  }

  /**
   * {@inheritDoc}
   *
   * @throws BaseException if the path is null or a cloud storage root, or credentials cannot be
   *     generated
   */
  @Override
  public TemporaryCredentials vendCredential(
      NormalizedURL path, Set<CredentialContext.Privilege> privileges, CredentialUse use) {
    return vendCredential(
        path,
        privileges,
        use,
        () -> externalLocationUtils.getExternalLocationCredentialForPath(path));
  }

  @Override
  public TemporaryCredentials vendCredential(
      NormalizedURL path,
      Set<CredentialContext.Privilege> privileges,
      CredentialUse use,
      Optional<LocationCredential> credential) {
    return vendCredential(path, privileges, use, () -> credential);
  }

  private TemporaryCredentials vendCredential(
      NormalizedURL path,
      Set<CredentialContext.Privilege> privileges,
      CredentialUse use,
      Supplier<Optional<LocationCredential>> credentialLookup) {
    if (path == null) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Storage location is null.");
    }
    ValidationUtils.checkArgument(
        !path.isCloudStorageRoot(),
        "Storage location must include a non-empty path prefix before credentials can be vended:"
            + " %s",
        path);
    if (privileges == null || privileges.isEmpty()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Privileges cannot be null or empty.");
    }
    UriScheme scheme = UriScheme.fromURI(path.toUri());
    if (scheme == UriScheme.FILE || scheme == UriScheme.NULL) {
      // A local path has no credential to vend, so skip the external-location lookup.
      return new TemporaryCredentials().url(path.toString());
    }

    // Permission authorization is already done before calling this function.
    Optional<LocationCredential> locationCredential = credentialLookup.get();
    Optional<CredentialDAO> credentialDAO = locationCredential.map(LocationCredential::credential);
    // A path on S3-compatible storage reaches the storage at its location's endpoint, addressed as
    // the location says.
    Optional<ExternalLocationDAO> s3CompatibleLocation =
        locationCredential
            .filter(found -> found.credential().getCredentialType() == CredentialType.S3_COMPATIBLE)
            .map(LocationCredential::location);
    // Without a location, a per-bucket config with s3.endpoint.N, which is always path-style.
    Optional<S3StorageConfig> perBucketConfig =
        locationCredential.isPresent()
            ? Optional.empty()
            : Optional.ofNullable(perBucketS3CompatibleConfigs.get(path.getStorageBase()));
    Optional<String> s3Endpoint =
        s3CompatibleLocation
            .map(StorageCredentialVendorImpl::s3Endpoint)
            .or(() -> perBucketConfig.map(S3StorageConfig::getEndpoint));
    Optional<Boolean> s3PathStyleAccess =
        s3CompatibleLocation
            .map(ExternalLocationDAO::getS3PathStyleAccess)
            .or(() -> perBucketConfig.map(config -> true));
    CredentialContext credentialContext =
        CredentialContext.create(
            path,
            privileges,
            credentialDAO,
            s3Endpoint,
            // Requests to S3-compatible storage are signed with the region it reports, which is
            // part of the vend cache key, so a region reported later selects its own entry.
            perBucketConfig
                .map(S3StorageConfig::getRegion)
                .filter(region -> !region.isEmpty())
                .or(
                    () ->
                        s3Endpoint.map(
                            endpoint ->
                                s3BucketRegions.getS3CompatibleRegion(
                                    endpoint,
                                    path.getS3Bucket(),
                                    s3PathStyleAccess.orElseThrow()))),
            s3PathStyleAccess);
    if (isEndpointOnlyForClient(credentialDAO, use)) {
      // The key pair is not vended to clients, so its secret is not loaded: only the location's
      // settings (endpoint, region, path style), and the client uses its own keys. The lifetime, as
      // for a vended key pair, tells clients when they may fetch again to pick up a changed
      // endpoint.
      return new TemporaryCredentials()
          .externalLocationSettings(CloudCredentialVendor.s3CompatibleSettings(credentialContext))
          .expirationTime(
              Instant.now().plus(AwsCredentialGenerator.SESSION_DURATION).toEpochMilli())
          .url(path.toString());
    }
    return cloudCredentialVendor.vendCredential(credentialContext).url(path.toString());
  }

  /**
   * @param location an external location whose credential is {@code s3_compatible_access_key}
   * @return its endpoint, which creating and updating it require
   * @throws BaseException with INTERNAL if it has none, rather than vend credentials that a client
   *     would send to AWS S3
   */
  private static String s3Endpoint(ExternalLocationDAO location) {
    if (location.getEndpoint() == null) {
      throw new BaseException(
          ErrorCode.INTERNAL,
          String.format(
              "External location '%s' has an s3_compatible_access_key credential but no endpoint.",
              location.getName()));
    }
    return location.getEndpoint();
  }

  /**
   * The client policy for {@code s3_compatible_access_key} credentials, applied here rather than in
   * vending or its cache, which serve every caller alike: without {@code role_arn}, a client gets
   * the key pair only when {@code server.s3-compatible-storage.static-key-vending} is {@code
   * static-key}. The server and its storage cleanup always get usable keys.
   *
   * @return whether {@code use} gets only the location's settings for the path's credential
   */
  private boolean isEndpointOnlyForClient(
      Optional<CredentialDAO> credentialDAO, CredentialUse use) {
    // A switch, so that a new purpose has to decide whether it is a client.
    boolean isClient =
        switch (use.getPurpose()) {
          case CLIENT -> true;
          case SERVER, CLEANUP -> false;
        };
    return isClient
        && staticKeyVending == S3CompatibleStaticKeyVending.ENDPOINT_ONLY
        && credentialDAO
            .filter(dao -> dao.getCredentialType() == CredentialType.S3_COMPATIBLE)
            .filter(dao -> dao.getS3CompatibleAccessKeyResponse().getRoleArn() == null)
            .isPresent();
  }
}
