package io.unitycatalog.server.persist.utils;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.StorageLimits.Extent;
import io.unitycatalog.server.service.credential.StorageLimits.Unit;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.UriScheme;
import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.hibernate.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rejects storage locations that their database column, or the cloud storage they are on, can't
 * hold. Cloud limits are the ones {@link CloudCredentialVendor#limitViolation} checks: object name
 * limits, and the limits of the credentials vended for a location.
 *
 * <p>A location given in a request is checked against its column in characters, counted the way the
 * database counts them. A location the server builds, a storage root and the managed locations
 * under it, is checked in UTF-8 bytes, which is stricter and keeps the indexed staging table
 * location within PostgreSQL's 2,704 byte index entry limit.
 */
public class StorageLocationValidator {

  private static final Logger LOGGER = LoggerFactory.getLogger(StorageLocationValidator.class);

  /**
   * Finds the storage credential of the external location that covers a location. Errors other than
   * a deleted credential, such as overlapping external locations, propagate.
   */
  @FunctionalInterface
  public interface CredentialLookup {
    CoveringCredential find(Session session, NormalizedURL location);
  }

  /**
   * Every location the server stores, managed or given in a request, can be vended credentials to
   * write to it, so its limits are checked with the read/write policy.
   */
  private static final Set<CredentialContext.Privilege> READ_WRITE =
      Set.of(CredentialContext.Privilege.SELECT, CredentialContext.Privilege.UPDATE);

  // A location in cloud storage names its bucket or container.
  private static final Set<UriScheme> CLOUD_SCHEMES =
      Set.of(UriScheme.S3, UriScheme.GS, UriScheme.ABFS, UriScheme.ABFSS);

  // Managed locations are laid out the same for every id.
  private static final UUID ANY_ID = new UUID(0, 0);

  private record ManagedLocation(
      String kind, NormalizedURL location, int maxBytes, Extent extent) {}

  /** The storage credential a vend for a location would use. */
  private sealed interface VendCredential {}

  /**
   * The covering credential can't be resolved, so the vend fails and reports that instead. Only the
   * limits that hold for any credential are checked.
   */
  private record Unresolvable() implements VendCredential {}

  /** The credential, or empty when the vend uses none, such as with no covering location. */
  private record Resolved(Optional<CredentialDAO> credential) implements VendCredential {}

  private final CloudCredentialVendor cloudCredentialVendor;
  private final CredentialLookup credentialLookup;
  private final Supplier<Unit> columnUnit;

  /**
   * @param columnUnit how the database counts the length of a varchar column
   */
  public StorageLocationValidator(
      CloudCredentialVendor cloudCredentialVendor,
      CredentialLookup credentialLookup,
      Supplier<Unit> columnUnit) {
    this.cloudCredentialVendor = cloudCredentialVendor;
    this.credentialLookup = credentialLookup;
    this.columnUnit = columnUnit;
  }

  /**
   * Validates a location given in a request, such as an external table or volume location.
   *
   * @param maxLength the width of the column the location is stored in, in characters
   * @param extent {@link Extent#ofTable} for a table, otherwise {@link Extent#PREFIX}
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if the location is too long
   */
  public void validateLocation(
      Session session, NormalizedURL location, int maxLength, Extent extent) {
    validateLocation(
        location,
        maxLength,
        columnUnit.get(),
        extent,
        vendCredential(location, () -> credentialLookup.find(session, location)));
  }

  /**
   * Validates the URL of an external location, whose storage credential is already known. Objects
   * are stored under an external location, so one has to fit under it.
   *
   * @param maxLength the width of the column the URL is stored in, in characters
   * @param credential the location's storage credential, or empty if it was force-deleted. A vend
   *     for an S3 or GCS URL then fails on the missing credential, so only the column width and the
   *     limits that hold for any credential, such as the GCS object name limit, are checked.
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if the URL is too long
   */
  public void validateExternalLocationUrl(
      NormalizedURL url, int maxLength, Optional<CredentialDAO> credential) {
    VendCredential vendCredential =
        vendCredential(
            url,
            () ->
                credential
                    .<CoveringCredential>map(CoveringCredential.Covered::new)
                    .orElseGet(CoveringCredential.Deleted::new));
    validateLocation(url, maxLength, columnUnit.get(), Extent.PREFIX, vendCredential);
  }

  /**
   * Validates the stored URL of an external location whose storage credential changes and whose URL
   * does not. Only the limits that depend on the credential are checked. The column width and the
   * object name limits depend on the URL alone, so a URL stored before they were checked can still
   * change its credential. So can an S3 URL without a valid bucket name, which has no session
   * policy to check.
   *
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if a vend for the URL with the
   *     credential would fail on a limit
   */
  public void validateExternalLocationCredential(NormalizedURL url, CredentialDAO credential) {
    if (UriScheme.fromURI(url.toUri()) == UriScheme.S3 && !NormalizedURL.isS3Path(url.toString())) {
      return;
    }
    cloudCredentialVendor
        .credentialLimitViolation(
            CredentialContext.create(url, READ_WRITE, Optional.of(credential)))
        .ifPresent(
            violation -> {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  String.format("Storage location is too long: %s.", violation));
            });
  }

  /**
   * Validates a location the server derived for a new managed entity.
   *
   * @param maxBytes the width of the column the location is stored in, counted in UTF-8 bytes
   * @param extent {@link Extent#MANAGED_DELTA_TABLE} for a managed Delta table, {@link
   *     Extent#ICEBERG_TABLE} for a managed Iceberg table, otherwise {@link Extent#PREFIX}
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if the location is too long
   */
  public void validateManagedLocation(
      Session session, NormalizedURL location, int maxBytes, Extent extent) {
    validateLocation(location, maxBytes, Unit.UTF8_BYTES, extent, credentialFor(session, location));
  }

  /**
   * Validates the storage root of a new catalog: every kind of managed location the server creates
   * under it has to fit.
   *
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if the root is too long
   */
  public void validateCatalogStorageRoot(Session session, NormalizedURL storageRoot) {
    validateStorageRoot(
        session,
        storageRoot,
        ExternalLocationUtils.getManagedLocationForCatalog(storageRoot, ANY_ID));
  }

  /**
   * Validates the storage root of a new schema: every kind of managed location the server creates
   * under it has to fit.
   *
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if the root is too long
   */
  public void validateSchemaStorageRoot(Session session, NormalizedURL storageRoot) {
    validateStorageRoot(
        session,
        storageRoot,
        ExternalLocationUtils.getManagedLocationForSchema(storageRoot, ANY_ID));
  }

  /**
   * Validates the location of a new registered model and of the versions the server creates under
   * it.
   *
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if a location is too long
   */
  public void validateModelLocation(Session session, NormalizedURL modelLocation) {
    VendCredential credential = credentialFor(session, modelLocation);
    validateLocation(
        modelLocation,
        Constants.MAX_MODEL_LOCATION_LENGTH,
        Unit.UTF8_BYTES,
        Extent.PREFIX,
        credential);
    NormalizedURL versionLocation =
        ExternalLocationUtils.getManagedLocationForModelVersion(modelLocation, ANY_ID);
    violation(
            versionLocation,
            Constants.MAX_MODEL_LOCATION_LENGTH,
            Unit.UTF8_BYTES,
            Extent.PREFIX,
            credential)
        .ifPresent(
            violation -> {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  String.format(
                      "Registered model location is too long. For the location of a model version"
                          + " under it, %s.",
                      violation));
            });
  }

  /**
   * Validates a value stored in a column of {@code maxLength} characters, such as a model version
   * source.
   *
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} if the value is too long
   */
  public void validateLength(String field, String value, int maxLength) {
    lengthViolation(value, maxLength, columnUnit.get())
        .ifPresent(
            violation -> {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  String.format("%s is too long: %s.", field, violation));
            });
  }

  private void validateStorageRoot(
      Session session, NormalizedURL storageRoot, NormalizedURL container) {
    List<ManagedLocation> managedLocations = managedLocationsUnder(container).toList();
    int excessBytes =
        managedLocations.stream()
            .mapToInt(
                managed ->
                    Unit.UTF8_BYTES.length(managed.location().toString()) - managed.maxBytes())
            .max()
            .getAsInt();
    if (excessBytes > 0) {
      int rootBytes = Unit.UTF8_BYTES.length(storageRoot.toString());
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          String.format(
              "Storage root is %d bytes long in UTF-8, but it can be at most %d bytes so that "
                  + "managed table and volume locations under it fit in %d bytes.",
              rootBytes, rootBytes - excessBytes, Constants.MAX_STORAGE_LOCATION_LENGTH));
    }
    VendCredential credential = credentialFor(session, storageRoot);
    managedLocations.forEach(
        managed ->
            cloudLimitViolation(managed.location(), managed.extent(), credential)
                .ifPresent(
                    violation -> {
                      throw new BaseException(
                          ErrorCode.INVALID_ARGUMENT,
                          String.format(
                              "Storage root is too long. For the location of a managed %s under"
                                  + " it, %s.",
                              managed.kind(), violation));
                    }));
  }

  private static Stream<ManagedLocation> managedLocationsUnder(NormalizedURL container) {
    NormalizedURL model = ExternalLocationUtils.getManagedLocationForModel(container, ANY_ID);
    return Stream.of(
        new ManagedLocation(
            "table",
            ExternalLocationUtils.getManagedLocationForTable(container, ANY_ID),
            Constants.MAX_STORAGE_LOCATION_LENGTH,
            Extent.MANAGED_DELTA_TABLE),
        new ManagedLocation(
            "volume",
            ExternalLocationUtils.getManagedLocationForVolume(container, ANY_ID),
            Constants.MAX_STORAGE_LOCATION_LENGTH,
            Extent.PREFIX),
        new ManagedLocation(
            "registered model", model, Constants.MAX_MODEL_LOCATION_LENGTH, Extent.PREFIX),
        new ManagedLocation(
            "model version",
            ExternalLocationUtils.getManagedLocationForModelVersion(model, ANY_ID),
            Constants.MAX_MODEL_LOCATION_LENGTH,
            Extent.PREFIX));
  }

  private VendCredential credentialFor(Session session, NormalizedURL location) {
    return vendCredential(location, () -> credentialLookup.find(session, location));
  }

  /**
   * The storage credential a vend for the location would use. The covering credential is only
   * looked up for the schemes whose limits depend on it, and for {@code abfs://} paths so an {@code
   * azure_service_principal} location refuses {@code abfs://} at create time instead of failing
   * every later vend. It is unresolvable when the covering external location's credential was
   * force-deleted.
   */
  private VendCredential vendCredential(
      NormalizedURL location, Supplier<CoveringCredential> coveringCredential) {
    UriScheme scheme = UriScheme.fromURI(parseNamingBucket(location));
    boolean limitsDependOnCredential = cloudCredentialVendor.limitsDependOnCredential(scheme);
    if (!limitsDependOnCredential && scheme != UriScheme.ABFS) {
      return new Resolved(Optional.empty());
    }
    CoveringCredential covering = coveringCredential.get();
    if (covering instanceof CoveringCredential.Covered covered) {
      if (scheme == UriScheme.ABFS
          && covered.credential().getCredentialType()
              == CredentialDAO.CredentialType.AZURE_SERVICE_PRINCIPAL) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT,
            "Locations under an azure_service_principal credential must use the abfss:// scheme.");
      }
      return new Resolved(Optional.of(covered.credential()));
    }
    if (covering instanceof CoveringCredential.Deleted) {
      if (limitsDependOnCredential) {
        LOGGER.warn(
            "Skipping the cloud limit checks that depend on the storage credential for {}: it was"
                + " deleted",
            location);
        return new Unresolvable();
      }
      return new Resolved(Optional.empty());
    }
    return new Resolved(Optional.empty());
  }

  /**
   * @throws BaseException with {@link ErrorCode#INVALID_ARGUMENT} for a location without a bucket
   *     or container, such as {@code s3:///} or {@code s3:a/b}, which normalizes to a URL that does
   *     not parse or has no authority
   */
  public static void validateNamesBucket(NormalizedURL location) {
    parseNamingBucket(location);
  }

  private static URI parseNamingBucket(NormalizedURL location) {
    URI uri;
    try {
      uri = location.toUri();
    } catch (IllegalArgumentException e) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Invalid storage location: " + location, e);
    }
    if (CLOUD_SCHEMES.contains(UriScheme.fromURI(uri))
        && (uri.isOpaque() || uri.getAuthority() == null)) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid storage location: " + location);
    }
    return uri;
  }

  private void validateLocation(
      NormalizedURL location, int maxLength, Unit unit, Extent extent, VendCredential credential) {
    violation(location, maxLength, unit, extent, credential)
        .ifPresent(
            violation -> {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  String.format("Storage location is too long: %s.", violation));
            });
  }

  private static Optional<String> lengthViolation(String value, int maxLength, Unit unit) {
    int length = unit.length(value);
    return length <= maxLength
        ? Optional.empty()
        : Optional.of(
            String.format("it is %d %s, and the limit is %d", length, unit.label(), maxLength));
  }

  private Optional<String> violation(
      NormalizedURL location, int maxLength, Unit unit, Extent extent, VendCredential credential) {
    return lengthViolation(location.toString(), maxLength, unit)
        .or(() -> cloudLimitViolation(location, extent, credential));
  }

  private Optional<String> cloudLimitViolation(
      NormalizedURL location, Extent extent, VendCredential credential) {
    if (credential instanceof Resolved resolved) {
      return cloudCredentialVendor.limitViolation(
          CredentialContext.create(location, READ_WRITE, resolved.credential()), extent);
    }
    return cloudCredentialVendor.credentialIndependentLimitViolation(
        CredentialContext.create(location, READ_WRITE, Optional.empty()), extent);
  }
}
