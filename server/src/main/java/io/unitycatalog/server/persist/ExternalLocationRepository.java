package io.unitycatalog.server.persist;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateExternalLocation;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.ExternalLocationInfo;
import io.unitycatalog.server.model.ListExternalLocationsResponse;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.UpdateExternalLocation;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO.CredentialType;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.credential.azure.ADLSLocationUtils;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ValidationUtils;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ExternalLocationRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(ExternalLocationRepository.class);
  private final Repositories repositories;
  private final SessionFactory sessionFactory;
  private static final PagedListingHelper<ExternalLocationDAO> LISTING_HELPER =
      new PagedListingHelper<>(ExternalLocationDAO.class);

  public ExternalLocationRepository(Repositories repositories, SessionFactory sessionFactory) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
  }

  /**
   * Validates and retrieves credential DAO for the given credential name.
   *
   * @param session The Hibernate session
   * @param credentialName The name of the credential to validate
   * @return The validated CredentialDAO
   * @throws BaseException if credential doesn't exist or is not of type storage
   */
  private CredentialDAO validateAndGetCredentialDAO(Session session, String credentialName) {
    // Locked, so a concurrent change of the credential's type waits for this check, or this one for
    // that change (see CredentialRepository#getCredentialDAOForUpdate).
    CredentialDAO credentialDAO =
        repositories.getCredentialRepository().getCredentialDAOForUpdate(session, credentialName);
    if (credentialDAO == null) {
      throw new BaseException(ErrorCode.NOT_FOUND, "Credential not found: " + credentialName);
    }
    if (!credentialDAO.getPurpose().equals(CredentialPurpose.STORAGE)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Credential not of type storage: " + credentialName);
    }
    return credentialDAO;
  }

  /** Checks that an external location URL fits its column and the cloud limits of its storage. */
  private void validateUrlLimits(String url, Optional<CredentialDAO> credentialDAO) {
    repositories
        .getStorageLocationValidator()
        .validateExternalLocationUrl(
            NormalizedURL.from(url), Constants.MAX_EXTERNAL_LOCATION_URL_LENGTH, credentialDAO);
  }

  // A bucket name that is also a host name label, which virtual-hosted requests put in the host;
  // no dots, since a dot breaks wildcard TLS certificates.
  private static final Pattern VIRTUAL_HOSTED_BUCKET =
      Pattern.compile("[a-z0-9][a-z0-9-]{1,61}[a-z0-9]");

  /**
   * Checks that a location can be reached with its credential: an {@code s3_compatible_access_key}
   * credential reaches S3-compatible storage, so its locations must be {@code s3://} paths with the
   * storage's endpoint; a {@code gcp_service_account_key} credential reaches Google Cloud Storage,
   * so its locations must be {@code gs://} paths; an {@code azure_service_principal} credential
   * reaches Azure Data Lake Storage Gen2, so its locations must be {@code abfss://} paths on a
   * valid Azure DFS host; and non-S3-compatible credentials' locations have neither an endpoint nor
   * a path-style setting.
   *
   * @param url the location URL
   * @param endpoint the location's endpoint, or null if it has none
   * @param pathStyleAccess whether the location's requests are path-style, or null if not set
   * @param credentialDAO the location's storage credential, or null if it was force-deleted
   * @throws BaseException with INVALID_ARGUMENT if the credential cannot reach the URL
   */
  static void validateForCredential(
      String url, String endpoint, Boolean pathStyleAccess, CredentialDAO credentialDAO) {
    // A force-deleted credential leaves only the location's own settings to check; setting a new
    // one checks again.
    if (credentialDAO == null) {
      if (endpoint != null) {
        ValidationUtils.checkArgument(
            NormalizedURL.isS3Path(url),
            "External locations with an endpoint must be s3:// paths: %s",
            url);
        validateS3CompatibleSettings(url, pathStyleAccess);
      }
      return;
    }
    if (credentialDAO.getCredentialType() != CredentialType.S3_COMPATIBLE) {
      ValidationUtils.checkArgument(
          endpoint == null && pathStyleAccess == null,
          "Storage credential '%s' is not an s3_compatible_access_key credential, so its external"
              + " locations have no endpoint or path_style_access.",
          credentialDAO.getName());
      if (credentialDAO.getCredentialType() == CredentialType.GCP_SERVICE_ACCOUNT_KEY) {
        ValidationUtils.checkArgument(
            NormalizedURL.isGsPath(url),
            "Storage credential '%s' is a gcp_service_account_key credential, so its external"
                + " locations must be gs:// paths: %s",
            credentialDAO.getName(),
            url);
      } else if (credentialDAO.getCredentialType() == CredentialType.AZURE_SERVICE_PRINCIPAL) {
        ValidationUtils.checkArgument(
            ADLSLocationUtils.isAbfssDatalakePath(url),
            "Storage credential '%s' is an azure_service_principal credential, so its external"
                + " locations must be abfss://<container>@<account>.dfs.core.windows.net/<path> or"
                + " abfss://<container>@<account>.z<nn>.dfs.storage.azure.net/<path> with a"
                + " lowercase host and no port, query, or fragment.",
            credentialDAO.getName());
      }
      return;
    }
    // Only s3_compatible_access_key, gcp_service_account_key, and azure_service_principal
    // credentials limit their locations' URLs, so a location an earlier release stored with a URL
    // that no longer parses can still change otherwise; such a URL is not an s3://, gs://, or
    // abfss:// path.
    ValidationUtils.checkArgument(
        NormalizedURL.isS3Path(url),
        "Storage credential '%s' is an s3_compatible_access_key credential, so its external"
            + " locations must be s3:// paths: %s",
        credentialDAO.getName(),
        url);
    ValidationUtils.checkArgument(
        endpoint != null,
        "Storage credential '%s' is an s3_compatible_access_key credential, so its external"
            + " locations need the endpoint of their storage.",
        credentialDAO.getName());
    validateS3CompatibleSettings(url, pathStyleAccess);
  }

  /**
   * Checks an endpoint a request sets.
   *
   * @param endpoint the endpoint, or null if the request sets none
   * @return the endpoint with its scheme and host in lowercase, as it is stored, or null
   * @throws BaseException with INVALID_ARGUMENT if it is too long or not {@code
   *     http[s]://host[:port]}
   */
  private static String normalizeEndpoint(String endpoint) {
    if (endpoint == null) {
      return null;
    }
    ValidationUtils.checkArgument(
        endpoint.length() <= ExternalLocationDAO.MAX_ENDPOINT_LENGTH,
        "Invalid endpoint: must be at most %s characters.",
        ExternalLocationDAO.MAX_ENDPOINT_LENGTH);
    return ValidationUtils.normalizeHttpUrl(endpoint, "endpoint");
  }

  /** Checks, for virtual-hosted addressing, the bucket name of an s3:// path. */
  private static void validateS3CompatibleSettings(String url, Boolean pathStyleAccess) {
    String bucket = NormalizedURL.from(url).getS3Bucket();
    // Virtual-hosted unless path_style_access is true.
    ValidationUtils.checkArgument(
        Boolean.TRUE.equals(pathStyleAccess) || VIRTUAL_HOSTED_BUCKET.matcher(bucket).matches(),
        "Bucket '%s' cannot be addressed virtual-hosted: use 3 to 63 lowercase letters, digits and"
            + " hyphens, starting and ending with a letter or digit, or set path_style_access.",
        bucket);
  }

  /**
   * Creates an external location. The create waits for other creates and URL changes of external
   * locations, so its overlap check sees the locations they committed.
   *
   * @param createExternalLocation The external location to create
   * @return The created external location
   * @throws BaseException with EXTERNAL_LOCATION_ALREADY_EXISTS if the name is taken
   * @throws BaseException with NOT_FOUND if the credential doesn't exist
   * @throws BaseException with INVALID_ARGUMENT if the name, URL, credential name or settings are
   *     invalid, or the URL overlaps another external location or managed storage
   * @throws BaseException with UNAVAILABLE, to retry, if a lock is not acquired within the
   *     database's lock timeout
   * @throws BaseException with INTERNAL if the server has not initialized the metastore
   */
  public ExternalLocationInfo addExternalLocation(CreateExternalLocation createExternalLocation) {
    ValidationUtils.validateSqlObjectName(createExternalLocation.getName());
    ValidationUtils.checkArgument(createExternalLocation.getUrl() != null, "url is required.");
    ValidationUtils.checkArgument(
        createExternalLocation.getCredentialName() != null, "credential_name is required.");
    String callerId = IdentityUtils.findPrincipalEmailAddress();

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          lockExternalLocationUrls(session);
          if (getExternalLocationDAO(session, createExternalLocation.getName()) != null) {
            throw new BaseException(
                ErrorCode.EXTERNAL_LOCATION_ALREADY_EXISTS,
                "External location already exists: " + createExternalLocation.getName());
          }

          NormalizedURL url = NormalizedURL.from(createExternalLocation.getUrl());
          ExternalLocationUtils.validateNotSameOrUnderManagedStoragePrefix(url);
          validateUrlNotUsedByAnyExternalLocation(session, url, Optional.empty());

          CredentialDAO credentialDAO =
              validateAndGetCredentialDAO(session, createExternalLocation.getCredentialName());
          String endpoint = normalizeEndpoint(createExternalLocation.getEndpoint());
          validateForCredential(
              url.toString(), endpoint, createExternalLocation.getPathStyleAccess(), credentialDAO);
          validateUrlLimits(url.toString(), Optional.of(credentialDAO));
          UUID externalLocationId = UUID.randomUUID();
          ExternalLocationDAO externalLocationDAO =
              ExternalLocationDAO.builder()
                  .id(externalLocationId)
                  .name(createExternalLocation.getName())
                  .url(url.toString())
                  .comment(createExternalLocation.getComment())
                  .owner(callerId)
                  .credentialId(credentialDAO.getId())
                  .endpoint(endpoint)
                  // Virtual-hosted is stored as false, so every location with an endpoint has a
                  // value.
                  .pathStyleAccess(
                      endpoint == null
                          ? null
                          : Boolean.TRUE.equals(createExternalLocation.getPathStyleAccess()))
                  .createdAt(new Date())
                  .createdBy(callerId)
                  .build();
          session.persist(externalLocationDAO);
          ExternalLocationUtils.unpinCredentialFromPendingCleanups(session, url);
          repositories
              .getOwnershipRepository()
              .initializeOwner(session, externalLocationDAO.getId(), callerId);
          LOGGER.info("External location added: {}", externalLocationDAO.getName());
          return externalLocationDAO.toExternalLocationInfo(credentialDAO.getName());
        },
        "Failed to add external location",
        /* readOnly= */ false,
        // Reads after the row lock see what was committed while it waited (see
        // RepositoryUtils#getForUpdateByName).
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  public ExternalLocationInfo getExternalLocation(String name) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          ExternalLocationDAO externalLocationDAO = getExternalLocationDAO(session, name);
          if (externalLocationDAO == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "External location not found: " + name);
          }
          LOGGER.debug("External location retrieved: {}", externalLocationDAO.getName());
          String credentialName =
              repositories
                  .getCredentialRepository()
                  .getCredentialName(session, externalLocationDAO.getCredentialId());
          return externalLocationDAO.toExternalLocationInfo(credentialName);
        },
        "Failed to get external location",
        /* readOnly= */ true);
  }

  protected ExternalLocationDAO getExternalLocationDAO(Session session, String name) {
    Query<ExternalLocationDAO> query =
        session.createQuery(
            "FROM ExternalLocationDAO WHERE name = :value", ExternalLocationDAO.class);
    query.setParameter("value", name);
    query.setMaxResults(1);
    return query.uniqueResult();
  }

  /**
   * Reads the location with a write lock on its row, so that concurrent updates of it take turns
   * and none writes back a stale copy over another's change.
   *
   * @return the location, or null if none has the name
   */
  ExternalLocationDAO getExternalLocationDAOForUpdate(Session session, String name) {
    return RepositoryUtils.getForUpdateByName(session, ExternalLocationDAO.class, name);
  }

  public ListExternalLocationsResponse listExternalLocations(
      Optional<Integer> maxResults, Optional<String> pageToken) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          List<ExternalLocationDAO> daoList =
              LISTING_HELPER.listEntity(session, maxResults, pageToken, /* parentEntityId= */ null);
          String nextPageToken = LISTING_HELPER.getNextPageToken(daoList, maxResults);
          List<ExternalLocationInfo> results = new ArrayList<>();
          for (ExternalLocationDAO dao : daoList) {
            String credentialName =
                repositories
                    .getCredentialRepository()
                    .getCredentialName(session, dao.getCredentialId());
            results.add(dao.toExternalLocationInfo(credentialName));
          }
          return new ListExternalLocationsResponse()
              .externalLocations(results)
              .nextPageToken(nextPageToken);
        },
        "Failed to list external locations",
        /* readOnly= */ true);
  }

  /**
   * Updates an external location by name.
   *
   * <p>Changing the URL fails while the external location is in use, as described for {@link
   * #deleteExternalLocation}, unless the new URL is the same as, or a parent of, the current one,
   * so everything under the current URL keeps getting credentials from it. Set force to change the
   * URL anyway. Changing the endpoint or {@code path_style_access} of a location in use fails the
   * same way unless force is set, since it moves where the data under the location is read from. A
   * forced change of a location in use is logged as a warning.
   *
   * <p>A location keeps its storage kind, which its endpoint decides: one with an endpoint can only
   * get another {@code s3_compatible_access_key} credential, and one without can get neither an
   * endpoint nor such a credential. Moving a location to other storage means deleting it and
   * creating a new one.
   *
   * @param name The name of the external location to update
   * @param updateExternalLocation The fields to change
   * @return The updated external location
   * @throws BaseException with NOT_FOUND if the external location doesn't exist
   * @throws BaseException with INVALID_ARGUMENT if the change is refused because the location is in
   *     use, or the new URL is invalid or overlaps another external location, or the update would
   *     change the location's storage kind
   * @throws BaseException with FAILED_PRECONDITION if the change is refused because a storage
   *     cleanup is pending at, above, or under the current URL
   * @throws BaseException with UNAVAILABLE, to retry, if a lock is not acquired within the
   *     database's lock timeout
   * @throws BaseException with INTERNAL if the update includes a URL and the server has not
   *     initialized the metastore
   */
  public ExternalLocationInfo updateExternalLocation(
      String name, UpdateExternalLocation updateExternalLocation) {
    return updateExternalLocation(name, updateExternalLocation, () -> {});
  }

  public ExternalLocationInfo updateExternalLocation(
      String name, UpdateExternalLocation updateExternalLocation, Runnable beforeCommit) {
    if (updateExternalLocation.getNewName() != null) {
      ValidationUtils.validateSqlObjectName(updateExternalLocation.getNewName());
    }
    String callerId = IdentityUtils.findPrincipalEmailAddress();

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          if (updateExternalLocation.getUrl() != null) {
            lockExternalLocationUrls(session);
          }
          // The location, then its credentials, are locked on their first read in this session.
          ExternalLocationDAO existingLocation = getExternalLocationDAOForUpdate(session, name);
          if (existingLocation == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "External location not found: " + name);
          }
          if (updateExternalLocation.getUrl() != null) {
            lockCredentials(session, existingLocation, updateExternalLocation.getCredentialName());
          }
          String storedUrl = existingLocation.getUrl();
          String storedEndpoint = existingLocation.getEndpoint();
          ValidationUtils.checkArgument(
              storedEndpoint != null
                  || (updateExternalLocation.getEndpoint() == null
                      && updateExternalLocation.getPathStyleAccess() == null),
              "External location '%s' is not on S3-compatible storage, so it cannot get an"
                  + " endpoint or path_style_access. To move it to S3-compatible storage, delete it"
                  + " and create a new one.",
              name);
          String endpoint = normalizeEndpoint(updateExternalLocation.getEndpoint());

          if (updateExternalLocation.getOwner() != null) {
            existingLocation.setOwner(
                repositories
                    .getOwnershipRepository()
                    .updateOwner(
                        session,
                        existingLocation,
                        updateExternalLocation.getOwner(),
                        beforeCommit));
          }

          // Update fields if provided
          if (ValidationUtils.isRename(name, updateExternalLocation.getNewName())) {
            if (getExternalLocationDAO(session, updateExternalLocation.getNewName()) != null) {
              throw new BaseException(
                  ErrorCode.EXTERNAL_LOCATION_ALREADY_EXISTS,
                  "External location already exists: " + updateExternalLocation.getNewName());
            }
            existingLocation.setName(updateExternalLocation.getNewName());
          }
          if (updateExternalLocation.getUrl() != null) {
            NormalizedURL url = NormalizedURL.from(updateExternalLocation.getUrl());
            ExternalLocationUtils.validateNotSameOrUnderManagedStoragePrefix(url);
            validateUrlNotUsedByAnyExternalLocation(
                session, url, Optional.of(existingLocation.getId()));
            if (Boolean.TRUE.equals(updateExternalLocation.getForce())) {
              warnAndPinIfInUse(
                  session,
                  existingLocation,
                  Optional.of(url),
                  "Changing the URL of external location '" + name + "' to " + url);
            } else {
              NormalizedURL currentUrl = storedUrlToCheckOrRefuse(existingLocation.getUrl(), name);
              if (!ExternalLocationUtils.stillCovers(url, currentUrl)) {
                ExternalLocationUtils.validateExternalLocationNotInUse(session, currentUrl);
              }
            }
            existingLocation.setUrl(url.toString());
            ExternalLocationUtils.unpinCredentialFromPendingCleanups(session, url);
          }
          if (updateExternalLocation.getComment() != null) {
            existingLocation.setComment(updateExternalLocation.getComment());
          }
          if (changesS3CompatibleSettings(
              existingLocation, endpoint, updateExternalLocation.getPathStyleAccess())) {
            if (Boolean.TRUE.equals(updateExternalLocation.getForce())) {
              warnIfInUse(
                  session,
                  storedUrl,
                  Optional.empty(),
                  "Changing the endpoint or path_style_access of external location '" + name + "'");
            } else {
              ExternalLocationUtils.validateExternalLocationNotInUse(
                  session, storedUrlToCheckOrRefuse(storedUrl, name));
            }
          }
          if (endpoint != null) {
            existingLocation.setEndpoint(endpoint);
          }
          if (updateExternalLocation.getPathStyleAccess() != null) {
            existingLocation.setPathStyleAccess(updateExternalLocation.getPathStyleAccess());
          }
          String credentialName;
          if (updateExternalLocation.getCredentialName() != null) {
            // Setting a new credential
            credentialName = updateExternalLocation.getCredentialName();
            CredentialDAO credentialDAO = validateAndGetCredentialDAO(session, credentialName);
            validateStorageKindKept(name, storedEndpoint, credentialDAO);
            existingLocation.setCredentialId(credentialDAO.getId());
            validateForCredential(
                existingLocation.getUrl(),
                existingLocation.getEndpoint(),
                existingLocation.getPathStyleAccess(),
                credentialDAO);
            if (updateExternalLocation.getUrl() != null) {
              validateUrlLimits(existingLocation.getUrl(), Optional.of(credentialDAO));
            } else {
              // A URL an earlier release stored that no longer parses can still move.
              storedUrlToCheck(existingLocation.getUrl())
                  .ifPresent(
                      url ->
                          repositories
                              .getStorageLocationValidator()
                              .validateExternalLocationCredential(url, credentialDAO));
            }
          } else {
            // Keep the current credential. Locked on its first read in this session: a lock taken
            // on an entity already loaded does not refresh it, so a concurrent type change could go
            // unseen. Null if the credential was force-deleted.
            CredentialDAO current =
                RepositoryUtils.getForUpdate(
                    session, CredentialDAO.class, existingLocation.getCredentialId());
            credentialName = current == null ? null : current.getName();
            // Checked whether or not the URL changes, against the credential's committed type.
            validateForCredential(
                existingLocation.getUrl(),
                existingLocation.getEndpoint(),
                existingLocation.getPathStyleAccess(),
                current);
            if (updateExternalLocation.getUrl() != null) {
              validateUrlLimits(existingLocation.getUrl(), Optional.ofNullable(current));
            }
          }

          existingLocation.setUpdatedAt(new Date());
          existingLocation.setUpdatedBy(callerId);

          session.merge(existingLocation);
          LOGGER.info("Updated external location: {}", name);
          return existingLocation.toExternalLocationInfo(credentialName);
        },
        "Failed to update external location",
        /* readOnly= */ false,
        // Reads after the row lock see what was committed while it waited (see
        // RepositoryUtils#getForUpdateByName).
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /**
   * Whether an update sets an endpoint or path style other than the stored one.
   *
   * @param endpoint the normalized endpoint the update sets, or null if none
   * @param pathStyleAccess the path style the update sets, or null if none
   */
  private static boolean changesS3CompatibleSettings(
      ExternalLocationDAO location, String endpoint, Boolean pathStyleAccess) {
    return (endpoint != null && !endpoint.equals(location.getEndpoint()))
        || (pathStyleAccess != null
            && pathStyleAccess != Boolean.TRUE.equals(location.getPathStyleAccess()));
  }

  /**
   * Rejects a credential that would change the location's storage kind. The stored endpoint decides
   * the kind, so it holds also when the location's credential was force-deleted.
   *
   * @param name the location's name
   * @param storedEndpoint the location's endpoint before the update, or null if it has none
   * @param next the credential the update sets
   */
  private static void validateStorageKindKept(
      String name, String storedEndpoint, CredentialDAO next) {
    boolean isS3Compatible = next.getCredentialType() == CredentialType.S3_COMPATIBLE;
    ValidationUtils.checkArgument(
        storedEndpoint == null || isS3Compatible,
        "External location '%s' is on S3-compatible storage, so its credential must be an"
            + " s3_compatible_access_key credential: %s. To move it to other storage, delete it and"
            + " create a new one.",
        name,
        next.getName());
    ValidationUtils.checkArgument(
        storedEndpoint != null || !isS3Compatible,
        "External location '%s' is not on S3-compatible storage, so its credential cannot be an"
            + " s3_compatible_access_key credential: %s. To move it to S3-compatible storage,"
            + " delete it and create a new one.",
        name,
        next.getName());
  }

  /**
   * Deletes an external location by name.
   *
   * <p>By default, deletion will fail if the external location is still in use by any tables,
   * volumes, registered models, managed storage of catalogs or schemas, or pending storage cleanup.
   * Use the force parameter to bypass this check and delete the external location even if it is
   * still referenced.
   *
   * @param name The name of the external location to delete
   * @param force If true, delete the external location even if it's still in use by other entities
   * @return The deleted ExternalLocationDAO
   * @throws BaseException with NOT_FOUND if the external location doesn't exist
   * @throws BaseException with INVALID_ARGUMENT if the external location is in use and force is
   *     false
   * @throws BaseException with FAILED_PRECONDITION if a storage cleanup is pending at, above, or
   *     under the external location's URL and force is false
   */
  public ExternalLocationDAO deleteExternalLocation(String name, boolean force) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          ExternalLocationDAO existingLocation = getExternalLocationDAOForUpdate(session, name);
          if (existingLocation == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "External location not found: " + name);
          }
          if (force) {
            lockCredentials(session, existingLocation, /* newCredentialName= */ null);
            warnAndPinIfInUse(
                session,
                existingLocation,
                Optional.empty(),
                "Deleting external location '" + name + "'");
          } else {
            ExternalLocationUtils.validateExternalLocationNotInUse(
                session, storedUrlToCheckOrRefuse(existingLocation.getUrl(), name));
          }
          session.remove(existingLocation);
          LOGGER.info("Deleted external location: {}", name);
          return existingLocation;
        },
        "Failed to delete external location",
        /* readOnly= */ false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /**
   * Locks the metastore row until the transaction ends. Every change that checks a URL against the
   * other external locations takes it first, before any other lock, so the checks take turns and
   * each sees the locations the others committed. No unique constraint can keep one URL from being
   * under another, and two unlocked checks would each miss the other's uncommitted location.
   *
   * @throws BaseException with INTERNAL if the server has not initialized the metastore
   */
  private void lockExternalLocationUrls(Session session) {
    if (repositories.getMetastoreRepository().getMetastoreDAOForUpdate(session) == null) {
      throw new BaseException(
          ErrorCode.INTERNAL,
          "No metastore found. Please check if the server is initialized properly.");
    }
  }

  /**
   * Locks the location's credential and the one an update sets, if any. Call it before changing
   * pending cleanups: a forced credential delete also locks the credential first and its cleanups
   * second, so the two can't deadlock, and it either finds the cleanups that kept the credential or
   * is seen here as committed.
   *
   * @param newCredentialName the credential the update sets, or null if it sets none
   */
  private static void lockCredentials(
      Session session, ExternalLocationDAO location, String newCredentialName) {
    session
        // In id order, as the startup re-encryption locks them. Only the ids are read here, so the
        // lock comes with the first read of each credential.
        .createSelectionQuery(
            "SELECT id FROM CredentialDAO WHERE id = :id OR name = :name ORDER BY id", UUID.class)
        .setParameter("id", location.getCredentialId())
        .setParameter("name", newCredentialName, String.class)
        .getResultList()
        .forEach(id -> RepositoryUtils.getForUpdate(session, CredentialDAO.class, id));
  }

  /**
   * Validates that no other external location has a URL that overlaps with the given URL.
   *
   * <p>This method ensures that external locations have non-overlapping URL hierarchies. It checks
   * for three types of overlap:
   *
   * <ol>
   *   <li>Exact match: An existing location has the same URL
   *   <li>Parent match: An existing location's URL is a parent directory of the given URL
   *   <li>Subdirectory match: An existing location's URL is a subdirectory of the given URL
   * </ol>
   *
   * <p>If any overlap is found, this method throws a BaseException with INVALID_ARGUMENT error
   * code.
   *
   * @param session The Hibernate session for database access
   * @param url The URL to validate (must be standardized)
   * @param currentExternalLocationId The ID of the current external location it's validating. This
   *     is only set for updating an existing external location. For creating new ones it's empty.
   * @throws BaseException if an overlapping external location exists
   */
  private void validateUrlNotUsedByAnyExternalLocation(
      Session session, NormalizedURL url, Optional<UUID> currentExternalLocationId) {
    ExternalLocationUtils.<ExternalLocationDAO>getEntityDAOsWithURLOverlap(
            session,
            url,
            SecurableType.EXTERNAL_LOCATION,
            // If it needs to find *another* besides the current one, it has to find at least 2.
            /* limit= */ currentExternalLocationId.map(current -> 2).orElse(1),
            /* includeParent= */ true,
            /* includeSelf= */ true,
            /* includeSubdir= */ true)
        .stream()
        .filter(
            otherExternalLocation ->
                currentExternalLocationId
                    .map(id -> !id.equals(otherExternalLocation.getId()))
                    .orElse(true))
        .findAny()
        .ifPresent(
            otherExternalLocation -> {
              LOGGER.error(
                  "Cannot have external location with a URL {} that overlaps/duplicates with "
                      + "existing external location {} with url {}",
                  url,
                  otherExternalLocation.getName(),
                  otherExternalLocation.getUrl());
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  "Cannot accept an external location that duplicates or overlaps with existing "
                      + "external location");
            });
  }

  /**
   * Before a forced delete, or a forced change to {@code newUrl}, warns if that leaves the external
   * location in use, and keeps its credential on the pending cleanups that lose it. The credential
   * ID is kept even if the credential was already deleted: the cleanup is then abandoned on its
   * next attempt, rather than run with the server's own configuration.
   */
  private static void warnAndPinIfInUse(
      Session session,
      ExternalLocationDAO location,
      Optional<NormalizedURL> newUrl,
      String action) {
    warnIfInUse(session, location.getUrl(), newUrl, action);
    storedUrlToCheck(location.getUrl())
        .filter(url -> newUrl.isEmpty() || !ExternalLocationUtils.stillCovers(newUrl.get(), url))
        .ifPresent(
            url -> ExternalLocationUtils.pinCredentialToPendingCleanups(session, url, location));
  }

  /**
   * Logs a warning when a forced delete, or a forced change to {@code newUrl}, leaves the external
   * location stored at {@code storedUrl} in use. This only logs, so a URL stored by an earlier
   * release that no longer parses doesn't block the forced change.
   */
  private static void warnIfInUse(
      Session session, String storedUrl, Optional<NormalizedURL> newUrl, String action) {
    Optional<NormalizedURL> currentUrl = storedUrlToCheck(storedUrl);
    if (currentUrl.isEmpty()) {
      LOGGER.warn("{} with force. Its stored URL cannot be checked, as it does not parse.", action);
      return;
    }
    if (newUrl.isPresent() && ExternalLocationUtils.stillCovers(newUrl.get(), currentUrl.get())) {
      return;
    }
    ExternalLocationUtils.LocationUse use =
        ExternalLocationUtils.findLocationUse(session, currentUrl.get());
    if (use.inUse()) {
      LOGGER.warn(
          "{} with force while it is in use. Pending storage cleanup: {}. Still used by: {}.",
          action,
          use.pendingCleanup(),
          use.storageUser().orElse("nothing"));
    }
  }

  /**
   * Parses a stored URL for the in-use check. Empty when an earlier release stored a URL that the
   * current parser rejects, or one whose parent paths can't be built, such as s3:///.
   */
  private static Optional<NormalizedURL> storedUrlToCheck(String storedUrl) {
    try {
      NormalizedURL url = NormalizedURL.from(storedUrl);
      return ExternalLocationUtils.canBuildParentPaths(url) ? Optional.of(url) : Optional.empty();
    } catch (BaseException | IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /** The error leaves the stored URL out, since the caller did not send it. */
  private static NormalizedURL storedUrlToCheckOrRefuse(String storedUrl, String name) {
    return storedUrlToCheck(storedUrl)
        .orElseThrow(
            () ->
                new BaseException(
                    ErrorCode.INVALID_ARGUMENT,
                    "The stored URL of external location '"
                        + name
                        + "' cannot be checked for use, as it does not parse. Set force to true"
                        + " to skip this check."));
  }
}
