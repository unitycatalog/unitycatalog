package io.unitycatalog.server.persist.utils;

import static io.unitycatalog.server.utils.Constants.MANAGED_STORAGE_CATALOG_PREFIX;
import static io.unitycatalog.server.utils.Constants.MANAGED_STORAGE_SCHEMA_PREFIX;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.CharMatcher;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.persist.ManagedResourceType;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.dao.IdentifiableDAO;
import io.unitycatalog.server.persist.dao.MetastoreDAO;
import io.unitycatalog.server.persist.dao.RegisteredModelInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.StorageCleanupTaskDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.UriScheme;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.fs.Path;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.Query;
import org.hibernate.query.SelectionQuery;

/**
 * Utility class for performing path-based database queries on Unity Catalog entities.
 *
 * <p>This class provides methods to find entities (tables, volumes, registered models, external
 * locations) whose URLs overlap with a given URL. URL overlap includes:
 *
 * <ul>
 *   <li>Exact match: The entity has the same URL
 *   <li>Parent match: The entity's URL is a parent directory of the given URL
 *   <li>Subdirectory match: The entity's URL is a subdirectory of the given URL
 * </ul>
 *
 * <p>This is particularly useful for validating that external locations do not overlap, as Unity
 * Catalog requires external locations to have non-overlapping URL hierarchies.
 *
 * <p>The class uses Hadoop's {@link org.apache.hadoop.fs.Path} for URI manipulation, which provides
 * correct handling of different storage schemes (file://, s3://, gs://, abfs://, etc.).
 */
public class ExternalLocationUtils {

  private final SessionFactory sessionFactory;
  private final List<NormalizedURL> defaultManagedStorage;

  /**
   * @param defaultStorageRoots the server's default storage roots for managed tables and models,
   *     which no catalog or schema row records
   */
  public ExternalLocationUtils(
      SessionFactory sessionFactory, List<NormalizedURL> defaultStorageRoots) {
    this.sessionFactory = sessionFactory;
    this.defaultManagedStorage =
        defaultStorageRoots.stream().map(ExternalLocationUtils::managedStorageUnder).toList();
  }

  /** Refuses equal or nested stored Azure locations, including same-scheme and alias pairs. */
  public void validateStoredAzureLocations() {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          List<ExternalLocationDAO> locations =
              session
                  .createSelectionQuery(
                      "FROM ExternalLocationDAO WHERE url LIKE 'abfs:%' OR url LIKE 'abfss:%'",
                      ExternalLocationDAO.class)
                  .getResultList();
          locations.sort(
              Comparator.comparing(
                  location ->
                      NormalizedURL.from(location.getUrl())
                              .toString()
                              .replaceFirst("^abfss:", "abfs:")
                          + "/"));
          for (int i = 1; i < locations.size(); i++) {
            ExternalLocationDAO first = locations.get(i - 1);
            ExternalLocationDAO second = locations.get(i);
            NormalizedURL firstUrl = NormalizedURL.from(first.getUrl());
            NormalizedURL secondUrl = NormalizedURL.from(second.getUrl());
            if (stillCovers(firstUrl, secondUrl) || stillCovers(secondUrl, firstUrl)) {
              throw new BaseException(
                  ErrorCode.FAILED_PRECONDITION,
                  String.format(
                      "Azure external locations '%s' and '%s' overlap. Before upgrading, use"
                          + " the earlier server to reconcile their credentials and grants and"
                          + " retain one covering location.",
                      first.getName(), second.getName()));
            }
          }
          return null;
        },
        "Failed to validate stored Azure external locations",
        /* readOnly= */ true);
  }

  /**
   * Internal record holding metadata about a DAO class for URL overlap queries.
   *
   * @param clazz the DAO class type
   * @param urlFieldName the name of the field containing the URL in the DAO
   * @param filterCondition additional HQL filter condition (empty string if none)
   */
  private record DaoClassInfo(
      Class<? extends IdentifiableDAO> clazz, String urlFieldName, String filterCondition) {
    DaoClassInfo(Class<? extends IdentifiableDAO> clazz, String urlFieldName) {
      this(clazz, urlFieldName, "");
    }
  }

  private static final Map<SecurableType, DaoClassInfo> SECURABLE_TYPE_TO_DAO_MAP =
      Map.of(
          SecurableType.TABLE, new DaoClassInfo(TableInfoDAO.class, "url"),
          SecurableType.VOLUME, new DaoClassInfo(VolumeInfoDAO.class, "storageLocation"),
          SecurableType.REGISTERED_MODEL, new DaoClassInfo(RegisteredModelInfoDAO.class, "url"),
          SecurableType.EXTERNAL_LOCATION, new DaoClassInfo(ExternalLocationDAO.class, "url"),
          SecurableType.CATALOG, new DaoClassInfo(CatalogInfoDAO.class, "storageLocation"),
          SecurableType.SCHEMA, new DaoClassInfo(SchemaInfoDAO.class, "storageLocation"));

  // Uncommitted staging tables does not have a corresponding SecurableType.
  @VisibleForTesting
  static final DaoClassInfo UNCOMMITTED_STAGING_TABLE_DAO_INFO =
      new DaoClassInfo(StagingTableDAO.class, "stagingLocation", "stageCommitted=false");

  // Live managed tables, including registered tables (registrationStorageRoot IS NOT NULL).
  private static final DaoClassInfo MANAGED_TABLE_DAO_INFO =
      new DaoClassInfo(TableInfoDAO.class, "url", "type='%s'".formatted(TableType.MANAGED.name()));

  // Cleanup tasks reserve paths but are not securables and cannot own path credentials.
  private static final DaoClassInfo STORAGE_CLEANUP_TASK_DAO_INFO =
      new DaoClassInfo(StorageCleanupTaskDAO.class, "storageLocation");

  private static final DaoClassInfo PENDING_CLEANUP_TASK_DAO_INFO =
      new DaoClassInfo(StorageCleanupTaskDAO.class, "storageLocation", "completedAt IS NULL");

  private static final DaoClassInfo REGISTERED_TABLE_RESERVATION_DAO_INFO =
      new DaoClassInfo(
          StorageCleanupTaskDAO.class,
          "storageLocation",
          "resourceType='%s'".formatted(ManagedResourceType.REGISTERED_TABLE.name()));

  private static final DaoClassInfo REGISTERED_TABLE_DAO_INFO =
      new DaoClassInfo(TableInfoDAO.class, "url", "registrationStorageRoot IS NOT NULL");

  /**
   * List of securable types that represent data objects (tables, volumes, registered models). Used
   * to check which entities are using an external location's URL path.
   */
  public static final List<SecurableType> DATA_SECURABLE_TYPES =
      List.of(SecurableType.TABLE, SecurableType.VOLUME, SecurableType.REGISTERED_MODEL);

  private static final List<SecurableType> EXTERNAL_LOCATION_AND_DATA_SECURABLE_TYPES =
      Stream.concat(Stream.of(SecurableType.EXTERNAL_LOCATION), DATA_SECURABLE_TYPES.stream())
          .toList();

  /** Catalogs and schemas are containers of managed securables. */
  private static final List<SecurableType> MANAGED_SECURABLE_TYPE_CONTAINERS =
      List.of(SecurableType.CATALOG, SecurableType.SCHEMA);

  /**
   * Stored locations that no external location privilege reaches. Models are listed because one
   * whose catalog and schema have no storage location sits under the server's default models root,
   * which no catalog or schema row records.
   */
  private static final List<DaoClassInfo> MANAGED_STORAGE_DAO_INFOS =
      List.of(
          SECURABLE_TYPE_TO_DAO_MAP.get(SecurableType.CATALOG),
          SECURABLE_TYPE_TO_DAO_MAP.get(SecurableType.SCHEMA),
          SECURABLE_TYPE_TO_DAO_MAP.get(SecurableType.REGISTERED_MODEL),
          UNCOMMITTED_STAGING_TABLE_DAO_INFO);

  /** {@link #MANAGED_STORAGE_DAO_INFOS} and managed tables, some of which are stored outside it. */
  private static final List<DaoClassInfo> MANAGED_STORAGE_AND_TABLE_DAO_INFOS =
      Stream.concat(MANAGED_STORAGE_DAO_INFOS.stream(), Stream.of(MANAGED_TABLE_DAO_INFO)).toList();

  /**
   * Managed storage that a location without an escape, a query or a fragment can be a different
   * spelling of: catalogs and schemas, whose locations contain the managed storage allocated under
   * them, and managed tables that were registered at a location outside it.
   */
  private static final List<DaoClassInfo> MANAGED_STORAGE_ROOT_DAO_INFOS =
      Stream.concat(
              MANAGED_SECURABLE_TYPE_CONTAINERS.stream().map(SECURABLE_TYPE_TO_DAO_MAP::get),
              Stream.of(outsideManagedStorage(MANAGED_TABLE_DAO_INFO)))
          .toList();

  /** Tables, volumes and models, without those that are in managed storage as written. */
  private static final List<DaoClassInfo> DATA_OUTSIDE_MANAGED_STORAGE_DAO_INFOS =
      DATA_SECURABLE_TYPES.stream()
          .map(SECURABLE_TYPE_TO_DAO_MAP::get)
          .map(ExternalLocationUtils::outsideManagedStorage)
          .toList();

  private static DaoClassInfo outsideManagedStorage(DaoClassInfo type) {
    String filter = type.filterCondition.isEmpty() ? "" : type.filterCondition + " AND ";
    return new DaoClassInfo(
        type.clazz,
        type.urlFieldName,
        filter + type.urlFieldName + " NOT LIKE '%!_!_unitystorage%' ESCAPE '!'");
  }

  /**
   * LIKE patterns, with {@code !} as the escape character, of stored cloud locations that can name
   * the same storage as a differently written one: with an escape, a query or a fragment, or not in
   * the form {@link NormalizedURL} writes (a trailing or repeated slash, or a dot segment).
   */
  @VisibleForTesting
  static final List<String> ALIAS_SPELLING_PATTERNS =
      List.of("%!%%", "%?%", "%#%", "%/", "%/.%", "%://%//%");

  private static final String FORCE_HINT = "Set force to true to skip this check.";

  /**
   * Securables that store data under an external location and get credentials from it. Uncommitted
   * staging tables are left out, unlike in the create-time overlap check, because a staging row
   * whose schema no longer exists is never removed and would keep the location in use forever.
   */
  private static final List<SecurableType> STORAGE_USER_TYPES =
      Stream.concat(DATA_SECURABLE_TYPES.stream(), MANAGED_SECURABLE_TYPE_CONTAINERS.stream())
          .toList();

  /**
   * For a input URL, find out the actual owner securables of the URL.
   *
   * <ul>
   *   <li>If the URL overlaps pending cleanup or a retired registered directory, deny path access.
   *       A namespace raw storage root may contain these paths; its allocation is checked
   *       separately.
   *   <li>If the URL is a parent path of one or more securable, we can not figure out the actual
   *       owner but have to deny the access
   *   <li>If the URL is under or the same path of any data securable, we'll figure out the UUID of
   *       that data securable along with its catalog and schema UUIDs and return the result.
   *   <li>If the URL is not owned by any data securable but only by external locations, return UUID
   *       of that external location.
   *   <li>Lastly if no securable is found, return empty map.
   * </ul>
   *
   * @param url the input URL to search securables for
   * @return A map of SecurableType->UUID. For external location, this will be a 1-entry map. For
   *     data securables, this will be a 3-entry map.
   */
  public Map<SecurableType, UUID> getMapResourceIdsForPath(NormalizedURL url) {
    return getMapResourceIdsForPath(url, /* isStorageRoot= */ false);
  }

  /**
   * Rejects cleanup reservations, managed table storage, managed storage not owned by a data
   * securable, and conflicting Azure identities before credentials are vended, in either
   * authorization mode.
   *
   * <p>A path at, under, or above a managed table's storage location is always refused, in the
   * spelling as written and in the decoded or storage-alias spelling. External tables, volumes, and
   * registered models keep their path-credential ownership checks.
   *
   * <p>The checks run at snapshot isolation so the managed-table lookup and the owner lookup cannot
   * see different committed states of a table that is being created.
   *
   * @param url the normalized request path
   */
  public void validatePathAccess(NormalizedURL url) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          validatePathAccess(session, url);
          return null;
        },
        "Failed to check storage cleanup reservations",
        /* readOnly= */ true,
        Optional.of(TransactionManager.snapshotIsolation(sessionFactory)));
  }

  private void validatePathAccess(Session session, NormalizedURL url) {
    validateNoCleanupReservation(session, url, /* includeSubdir= */ true);
    validateNotManagedTable(session, url);
    validateNotUnownedManagedStorage(session, url);
    validateAzurePathIdentity(session, url);
  }

  /**
   * Checks a requested path like {@link #validatePathAccess(NormalizedURL)} and finds its
   * credential like {@link #getExternalLocationCredentialForPath(NormalizedURL)}, both in one
   * snapshot. The path check covers managed storage, so the credential can be vended to a client
   * without {@link #getClientCredentialForPath}.
   *
   * @param url the normalized request path
   * @return the covering location and its credential, or empty if there is none or the path is
   *     local
   */
  public Optional<LocationCredential> getPathAccessCredential(NormalizedURL url) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          validatePathAccess(session, url);
          return UriScheme.fromURI(url.toUri()) == UriScheme.FILE
              ? Optional.<LocationCredential>empty()
              : getExternalLocationCredentialForPath(session, url, () -> {});
        },
        "Failed to check path access",
        /* readOnly= */ true,
        Optional.of(TransactionManager.snapshotIsolation(sessionFactory)));
  }

  /**
   * Refuses any path at, under, or above a managed table, including registered tables, in the
   * spelling as written or as a decoded or storage alias. Whoever asks, the table owner included,
   * cannot receive a temporary path credential for that storage.
   */
  private static void validateNotManagedTable(Session session, NormalizedURL url) {
    if (hasOverlap(session, url, MANAGED_TABLE_DAO_INFO, /* includeSubdir= */ true)
        || hasStorageAlias(
            session, url, List.of(MANAGED_TABLE_DAO_INFO), /* includeSubdir= */ true)) {
      throw pathNotAccessibleThroughExternalLocation(url);
    }
  }

  private static BaseException pathNotAccessibleThroughExternalLocation(NormalizedURL url) {
    return new BaseException(
        ErrorCode.PERMISSION_DENIED,
        "Input path '" + url + "' is not accessible through an external location.");
  }

  /**
   * External tables, volumes, and registered models are reached only through the data securable
   * that owns the path, never through the external location that holds managed storage. Managed
   * table storage is always refused by {@link #validateNotManagedTable}. The request as written and
   * its decoded form, which credential scopes and local file access use, must have the same owner:
   *
   * <ul>
   *   <li>A path under a data securable is accepted only if its decoded form stays inside that
   *       securable's decoded location, and only if an external one does not reach managed storage
   *       through a different spelling.
   *   <li>Any other path is denied when either form has a {@code __unitystorage} segment, is above
   *       a catalog or schema managed location, is a different spelling of a path that overlaps the
   *       managed storage under a default storage root, is at, under, or above an uncommitted
   *       staging location, or decodes to a path above a registered model. Older uncommitted
   *       staging locations were stored outside {@code __unitystorage}. Dropped managed tables stay
   *       covered by their cleanup reservation.
   * </ul>
   *
   * <p>The message names only the requested path, so it does not reveal what lies beneath it.
   */
  private void validateNotUnownedManagedStorage(Session session, NormalizedURL url) {
    NormalizedURL identity = storageIdentity(url);
    Optional<Pair<SecurableType, IdentifiableDAO>> owner =
        getAllEntityDAOsWithURLOverlap(
                session,
                url,
                DATA_SECURABLE_TYPES,
                /* limit= */ 1,
                /* includeParent= */ true,
                /* includeSelf= */ true,
                /* includeSubdir= */ false)
            .stream()
            .findFirst();
    if (owner.isPresent()
        ? !stillCovers(storageIdentity(getStorageLocation(owner.get())), identity)
            || isExternalPathInManagedStorage(session, getStorageLocation(owner.get()), url)
        : overlapsManagedStorage(session, url)) {
      throw pathNotAccessibleThroughExternalLocation(url);
    }
  }

  /**
   * Whether a path of a data securable reaches managed storage in a different spelling, unless the
   * securable itself is stored in managed storage. Its stored location decides that, not the
   * requested path: a path under an external table or volume can have a {@code __unitystorage}
   * segment too.
   */
  private boolean isExternalPathInManagedStorage(
      Session session, NormalizedURL ownerLocation, NormalizedURL url) {
    return !ownerLocation.toString().contains(Constants.MANAGED_STORAGE_PREFIX)
        && (hasCloudStorageAlias(session, url, MANAGED_STORAGE_DAO_INFOS, /* includeSubdir= */ true)
            || isDefaultManagedStorageAlias(url));
  }

  private static NormalizedURL getStorageLocation(Pair<SecurableType, IdentifiableDAO> securable) {
    IdentifiableDAO dao = securable.getRight();
    return NormalizedURL.from(
        switch (securable.getLeft()) {
          case TABLE -> ((TableInfoDAO) dao).getUrl();
          case VOLUME -> ((VolumeInfoDAO) dao).getStorageLocation();
          case REGISTERED_MODEL -> ((RegisteredModelInfoDAO) dao).getUrl();
          default ->
              throw new BaseException(
                  ErrorCode.UNIMPLEMENTED, "Unknown securable type: " + securable.getLeft());
        });
  }

  /**
   * Whether the path reaches managed storage as written or decoded. A stored location spelled
   * differently from the request is found through its decoded path.
   */
  private boolean overlapsManagedStorage(Session session, NormalizedURL url) {
    return hasManagedStorageSegment(url)
        || isAboveManagedStorageContainer(session, url)
        || hasOverlap(session, url, UNCOMMITTED_STAGING_TABLE_DAO_INFO, /* includeSubdir= */ true)
        || hasStorageAlias(session, url, MANAGED_STORAGE_DAO_INFOS, /* includeSubdir= */ true)
        || isDefaultManagedStorageAlias(url);
  }

  /** Whether a catalog or schema keeps its managed storage under {@code url}. */
  private static boolean isAboveManagedStorageContainer(Session session, NormalizedURL url) {
    return !getAllEntityDAOsWithURLOverlap(
            session,
            url,
            MANAGED_SECURABLE_TYPE_CONTAINERS,
            /* limit= */ 1,
            /* includeParent= */ false,
            /* includeSelf= */ false,
            /* includeSubdir= */ true)
        .isEmpty();
  }

  /**
   * Whether a segment of the decoded path, which credential scopes use, is {@code __unitystorage}.
   */
  private static boolean hasManagedStorageSegment(NormalizedURL url) {
    return Stream.of(url.toUri().getPath().split("/"))
        .anyMatch(Constants.MANAGED_STORAGE_PREFIX::equals);
  }

  /** Checks the decoded Azure identity before a stored spelling can receive credentials. */
  private void validateAzurePathIdentity(Session session, NormalizedURL url) {
    URI uri = url.toUri();
    UriScheme scheme = UriScheme.fromURI(uri);
    if (scheme != UriScheme.ABFS && scheme != UriScheme.ABFSS) {
      return;
    }
    if (hasAliasOfAnotherLocation(
        session,
        url,
        EXTERNAL_LOCATION_AND_DATA_SECURABLE_TYPES.stream()
            .map(SECURABLE_TYPE_TO_DAO_MAP::get)
            .toList(),
        true)) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED,
          "Azure path spelling resolves to a different storage resource.");
    }
    NormalizedURL canonical;
    try {
      String path = new URI(null, null, uri.getPath(), null).toASCIIString();
      canonical = NormalizedURL.from(uri.getScheme() + "://" + uri.getRawAuthority() + path);
    } catch (URISyntaxException e) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid Azure storage path.", e);
    }
    if (canonical.equals(url)) {
      return;
    }
    Map<SecurableType, UUID> canonicalIds = getMapResourceIdsForPath(session, canonical);
    if (!canonicalIds.isEmpty() && !canonicalIds.equals(getMapResourceIdsForPath(session, url))) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED,
          "Azure path spelling resolves to a different storage resource.");
    }
  }

  /** A namespace storage root allocates a separate directory; it does not grant path access. */
  public Map<SecurableType, UUID> getMapResourceIdsForPath(
      NormalizedURL url, boolean isStorageRoot) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> getMapResourceIdsForPath(session, url, isStorageRoot),
        "Failed to resolve resource IDs for path",
        /* readOnly= */ true);
  }

  @VisibleForTesting
  Map<SecurableType, UUID> getMapResourceIdsForPath(Session session, NormalizedURL url) {
    return getMapResourceIdsForPath(session, url, /* isStorageRoot= */ false);
  }

  private Map<SecurableType, UUID> getMapResourceIdsForPath(
      Session session, NormalizedURL url, boolean isStorageRoot) {
    // 1. A raw storage root grants allocation, not broad path credentials.
    validateNoCleanupReservation(session, url, !isStorageRoot);

    // 2. Fail if it's parent of any of the data securable or external location
    if (!getAllEntityDAOsWithURLOverlap(
            session,
            url,
            EXTERNAL_LOCATION_AND_DATA_SECURABLE_TYPES,
            /* limit= */ 1,
            /* includeParent= */ false,
            /* includeSelf= */ false,
            /* includeSubdir= */ true)
        .isEmpty()) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED, "Input path '" + url + "' overlaps with other entities.");
    }

    // 3. If it's under only one data securable, use that securable as resource id
    Optional<Map<SecurableType, UUID>> result =
        getResourceIdOfOwnerEntity(session, url, DATA_SECURABLE_TYPES);
    if (result.isPresent()) {
      return result.get();
    }

    // 4. If it's under only one external location, use that external location as resource id
    return getResourceIdOfOwnerEntity(session, url, List.of(SecurableType.EXTERNAL_LOCATION))
        .orElse(Map.of());
  }

  private Optional<Map<SecurableType, UUID>> getResourceIdOfOwnerEntity(
      Session session, NormalizedURL url, List<SecurableType> securableTypes) {
    List<Pair<SecurableType, IdentifiableDAO>> securablesContainUrl =
        getAllEntityDAOsWithURLOverlap(
            session,
            url,
            securableTypes,
            /* limit= */ 2,
            /* includeParent= */ true,
            /* includeSelf= */ true,
            /* includeSubdir= */ false);
    if (securablesContainUrl.size() > 1) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Input path '" + url + "' overlaps with multiple entities.");
    } else if (securablesContainUrl.isEmpty()) {
      return Optional.empty();
    }

    SecurableType securableType = securablesContainUrl.get(0).getLeft();
    IdentifiableDAO dao = securablesContainUrl.get(0).getRight();
    if (securableType == SecurableType.EXTERNAL_LOCATION) {
      return Optional.of(Map.of(securableType, dao.getId()));
    }

    UUID schemaId = getSchemaId(securableType, dao);
    SchemaInfoDAO schemaInfoDAO = session.get(SchemaInfoDAO.class, schemaId);
    if (schemaInfoDAO == null) {
      throw new BaseException(ErrorCode.INTERNAL, "Schema not found: " + schemaId);
    }
    UUID catalogId = schemaInfoDAO.getCatalogId();

    return Optional.of(
        Map.of(
            SecurableType.CATALOG,
            catalogId,
            SecurableType.SCHEMA,
            schemaId,
            securableType,
            dao.getId()));
  }

  private UUID getSchemaId(SecurableType securableType, IdentifiableDAO dao) {
    return switch (securableType) {
      case TABLE -> ((TableInfoDAO) dao).getSchemaId();
      case VOLUME -> ((VolumeInfoDAO) dao).getSchemaId();
      case REGISTERED_MODEL -> ((RegisteredModelInfoDAO) dao).getSchemaId();
      default ->
          throw new BaseException(
              ErrorCode.UNIMPLEMENTED, "Unknown securable type: " + securableType);
    };
  }

  /**
   * Finds all entities across multiple securable types whose URLs overlap with the given URL.
   *
   * <p>This is a convenience method that queries multiple securable types at once and returns
   * results as pairs of (SecurableType, IdentifiableDAO). Results are limited by 'limit' globally
   * across all types, not per type. For each SecurableType, multiple IdentifiableDAO objects can be
   * returned. For example, if it's called with securableTypes=[TABLE, VOLUME] and limit=3, and
   * there are a total of 2 matching tables and 2 matching volumes in the database, it returns:
   *
   * <p>[(TABLE, table1), (TABLE, table2), (VOLUME, volume1)] // volume2 isn't returned
   *
   * @param session The Hibernate session for database access
   * @param url The URL to check for overlaps
   * @param securableTypes List of securable types to search across (e.g., TABLE, VOLUME,
   *     REGISTERED_MODEL)
   * @param limit Maximum number of total results to return across all types
   * @param includeParent If true, include entities whose URL is a parent of the given URL
   * @param includeSelf If true, include entities with the exact same URL
   * @param includeSubdir If true, include entities whose URL is a subdirectory of the given URL
   * @return List of pairs containing the securable type and matching entity DAO, limited to the
   *     specified number of results
   * @throws IllegalArgumentException if any securableType is not supported for URL overlap checks
   */
  public static List<Pair<SecurableType, IdentifiableDAO>> getAllEntityDAOsWithURLOverlap(
      Session session,
      NormalizedURL url,
      List<SecurableType> securableTypes,
      int limit,
      boolean includeParent,
      boolean includeSelf,
      boolean includeSubdir) {
    // The flatMap().limit(limit) will stop executing next query once it finds enough entities.
    return securableTypes.stream()
        .flatMap(
            securableType ->
                generateEntitiesDAOsWithURLOverlapQuery(
                        session,
                        url,
                        securableType,
                        limit,
                        includeParent,
                        includeSelf,
                        includeSubdir)
                    .stream()
                    .map(entity -> Pair.<SecurableType, IdentifiableDAO>of(securableType, entity)))
        .limit(limit)
        .toList();
  }

  /** Returns the URL of every external location on the local file system, as stored. */
  public List<String> listLocalExternalLocationUrls() {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session ->
            session
                .createQuery(
                    "SELECT url FROM ExternalLocationDAO WHERE url LIKE 'file:%'", String.class)
                .list(),
        "Failed to list local external locations",
        /* readOnly= */ true);
  }

  /** The external location covering a path, and its storage credential. */
  public record LocationCredential(ExternalLocationDAO location, CredentialDAO credential) {}

  /**
   * Finds the external location that covers the given path, and its storage credential.
   *
   * <p>This method looks up external locations whose URL is a parent of or equals the given path,
   * then returns that external location with its storage credential. The credential can be used to
   * vend a temporary credential for data access; the location holds the storage's S3 endpoint for
   * S3-compatible storage.
   *
   * <p>Both are read from one snapshot ({@link TransactionManager#snapshotIsolation}), so a
   * concurrent update can never pair the location with a credential from another committed state,
   * such as a credential of another type after the location moved to a new one.
   *
   * @param url the storage path to find credentials for (e.g., s3://bucket/path/to/data)
   * @return the location and its credential if an external location covers this path, empty
   *     otherwise
   * @throws BaseException with INTERNAL if multiple external locations cover the path (invalid
   *     state), or if the credential referenced by the external location was deleted
   */
  public Optional<LocationCredential> getExternalLocationCredentialForPath(NormalizedURL url) {
    return getExternalLocationCredentialForPath(url, () -> {});
  }

  /**
   * Like {@link #getExternalLocationCredentialForPath(NormalizedURL)}, running {@code
   * afterLocationRead} between reading the location and reading its credential.
   */
  Optional<LocationCredential> getExternalLocationCredentialForPath(
      NormalizedURL url, Runnable afterLocationRead) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> getExternalLocationCredentialForPath(session, url, afterLocationRead),
        "Failed to get storage credential by URL",
        /* readOnly= */ true,
        Optional.of(TransactionManager.snapshotIsolation(sessionFactory)));
  }

  /**
   * Like {@link #getExternalLocationCredentialForPath(NormalizedURL)}, for a credential that a
   * client gets. In the same snapshot, it refuses a stored location that reaches managed storage
   * through a different spelling. {@link #validateExternalStorageAvailable} refuses such a location
   * for a new external table or volume; this covers the ones stored before it did.
   *
   * <p>The server allocates managed storage by adding plain segments to a catalog, schema or
   * default storage location. So for a {@linkplain #isPlainLocation plain} location, only those and
   * the managed tables registered outside them are compared. The other tables, staging tables and
   * models, which can be many, are read only for a location with an escape, a query or a fragment,
   * or with a capital letter in an Azure container or host.
   *
   * @throws BaseException with PERMISSION_DENIED if the location overlaps managed storage
   */
  public Optional<LocationCredential> getClientCredentialForPath(NormalizedURL url) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          if (hasManagedStorageAlias(
              session,
              url,
              isPlainLocation(url)
                  ? MANAGED_STORAGE_ROOT_DAO_INFOS
                  : MANAGED_STORAGE_AND_TABLE_DAO_INFOS)) {
            throw new BaseException(
                ErrorCode.PERMISSION_DENIED,
                "Input path '" + url + "' overlaps with managed storage.");
          }
          return getExternalLocationCredentialForPath(session, url, () -> {});
        },
        "Failed to get storage credential by URL",
        /* readOnly= */ true,
        Optional.of(TransactionManager.snapshotIsolation(sessionFactory)));
  }

  /**
   * Whether a cloud URL is a different spelling of a path that overlaps the managed storage under a
   * default storage root. No catalog or schema row records those, so they are compared even when
   * nothing is stored there yet.
   */
  private boolean isDefaultManagedStorageAlias(NormalizedURL url) {
    return UriScheme.fromURI(url.toUri()) != UriScheme.FILE
        && defaultManagedStorage.stream()
            .anyMatch(root -> hasStorageAlias(url, root.toString(), /* includeSubdir= */ true));
  }

  private static Optional<LocationCredential> getExternalLocationCredentialForPath(
      Session session, NormalizedURL url, Runnable afterLocationRead) {
    return getExternalLocationForPath(session, url)
        .map(
            location -> {
              afterLocationRead.run();
              return new LocationCredential(
                  location, getLocationCredential(session, location, url));
            });
  }

  /**
   * Finds the storage credential of the external location that covers the URL.
   *
   * @throws BaseException with INTERNAL if multiple external locations cover the path (invalid
   *     state)
   */
  public CoveringCredential findCoveringCredential(Session session, NormalizedURL url) {
    return getExternalLocationForPath(session, url)
        .<CoveringCredential>map(
            location -> {
              CredentialDAO credentialDAO =
                  session.get(CredentialDAO.class, location.getCredentialId());
              return credentialDAO == null
                  ? new CoveringCredential.Deleted()
                  : new CoveringCredential.Covered(credentialDAO);
            })
        .orElseGet(CoveringCredential.NotCovered::new);
  }

  private static Optional<ExternalLocationDAO> getExternalLocationForPath(
      Session session, NormalizedURL url) {
    // Get the external location
    // Find out the external location that covers the input URL. Either the external location is
    // a parent path of input URL, or is the same URL.
    // It also tries to find two instead of one. If two are found, that is an invalid state that
    // should never happen and in that case server can't decide which external location to use.
    List<ExternalLocationDAO> externalLocationDAOs =
        ExternalLocationUtils.<ExternalLocationDAO>getEntityDAOsWithURLOverlap(
                session,
                url,
                SecurableType.EXTERNAL_LOCATION,
                /* limit= */ 2,
                /* includeParent= */ true,
                /* includeSelf= */ true,
                /* includeSubdir= */ false)
            .stream()
            .toList();
    // Every spelling of the path must find the same location, so refuse it when another stored
    // location covers it under another spelling.
    UriScheme scheme = UriScheme.fromURI(url.toUri());
    if ((scheme == UriScheme.ABFS || scheme == UriScheme.ABFSS)
        && hasAliasOfAnotherLocation(
            session,
            url,
            List.of(SECURABLE_TYPE_TO_DAO_MAP.get(SecurableType.EXTERNAL_LOCATION)),
            /* includeSubdir= */ false)) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED,
          "Azure path spelling resolves to a different storage resource.");
    }
    if (externalLocationDAOs.isEmpty()) {
      // Not found
      return Optional.empty();
    } else if (externalLocationDAOs.size() > 1) {
      // This is an invalid internal state. We never allow external locations with
      // overlapping URLs.
      throw new BaseException(
          ErrorCode.INTERNAL, "More than one external location with URL '" + url + "' exist.");
    }

    return Optional.of(externalLocationDAOs.get(0));
  }

  private static CredentialDAO getLocationCredential(
      Session session, ExternalLocationDAO location, NormalizedURL requestedPath) {
    CredentialDAO credentialDAO = session.get(CredentialDAO.class, location.getCredentialId());
    if (credentialDAO == null) {
      throw new BaseException(
          ErrorCode.INTERNAL,
          String.format(
              "The storage credential for '%s' no longer exists. Update the external location "
                  + "that covers this path with a new credential.",
              requestedPath));
    }
    return credentialDAO;
  }

  /**
   * Finds entities of the specified type whose URLs overlap with the given URL. Refer to
   * generateEntitiesDAOsWithURLOverlapQuery for the details.
   *
   * @param <T> The DAO type to return, must extend IdentifiableDAO
   * @param session The Hibernate session for database access
   * @param url The normalized URL to check for overlaps
   * @param securableType The type of securable entity to search (TABLE, VOLUME, REGISTERED_MODEL,
   *     EXTERNAL_LOCATION)
   * @param limit Maximum number of results to return
   * @param includeParent If true, include entities whose URL is a parent of the given URL
   * @param includeSelf If true, include entities with the exact same URL
   * @param includeSubdir If true, include entities whose URL is a subdirectory of the given URL
   * @return List of matching entity DAOs, ordered by URL length descending
   * @throws IllegalArgumentException if the securableType is not supported for URL overlap checks
   */
  public static <T extends IdentifiableDAO> List<T> getEntityDAOsWithURLOverlap(
      Session session,
      NormalizedURL url,
      SecurableType securableType,
      int limit,
      boolean includeParent,
      boolean includeSelf,
      boolean includeSubdir) {
    Query<T> query =
        generateEntitiesDAOsWithURLOverlapQuery(
            session, url, securableType, limit, includeParent, includeSelf, includeSubdir);
    return query.stream().toList();
  }

  /**
   * Generate a query to find entities of the specified securableType whose URLs overlap with the
   * given URL.
   *
   * <p>The query would search the database for entities that have URLs that overlap with the
   * provided URL. The type of overlap to check is controlled by the boolean flags:
   *
   * <ul>
   *   <li>{@code includeParent}: Include entities whose URL is a parent directory of the given URL
   *   <li>{@code includeSelf}: Include entities with the exact same URL
   *   <li>{@code includeSubdir}: Include entities whose URL is a subdirectory of the given URL
   * </ul>
   *
   * <p>Results are ordered by URL length (descending), so closer matches appear first.
   *
   * @param <T> The DAO type to return, must extend IdentifiableDAO
   * @param session The Hibernate session for database access
   * @param url The normalized URL to check for overlaps
   * @param securableType The type of securable entity to search (TABLE, VOLUME, REGISTERED_MODEL,
   *     EXTERNAL_LOCATION)
   * @param limit Maximum number of results to return
   * @param includeParent If true, include entities whose URL is a parent of the given URL
   * @param includeSelf If true, include entities with the exact same URL
   * @param includeSubdir If true, include entities whose URL is a subdirectory of the given URL
   * @return Query to find matching entity DAOs, ordered by URL length descending
   * @throws IllegalArgumentException if the securableType is not supported for URL overlap checks
   */
  @VisibleForTesting
  static <T extends IdentifiableDAO> Query<T> generateEntitiesDAOsWithURLOverlapQuery(
      Session session,
      NormalizedURL url,
      SecurableType securableType,
      int limit,
      boolean includeParent,
      boolean includeSelf,
      boolean includeSubdir) {
    DaoClassInfo daoClassInfo = SECURABLE_TYPE_TO_DAO_MAP.get(securableType);
    if (daoClassInfo == null) {
      throw new IllegalArgumentException(
          "Unsupported securable type for URL overlap check: " + securableType);
    }
    return generateEntitiesDAOsWithURLOverlapQuery(
        session, url, daoClassInfo, limit, includeParent, includeSelf, includeSubdir);
  }

  @VisibleForTesting
  static <T extends IdentifiableDAO> Query<T> generateEntitiesDAOsWithURLOverlapQuery(
      Session session,
      NormalizedURL url,
      DaoClassInfo daoClassInfo,
      int limit,
      boolean includeParent,
      boolean includeSelf,
      boolean includeSubdir) {
    assert (includeParent || includeSelf || includeSubdir);
    boolean hasInCondition = false;
    // parent paths + self
    List<NormalizedURL> matchPaths = includeParent ? getParentPathsList(url) : new ArrayList<>();
    if (includeSelf) {
      matchPaths.add(url);
    }
    if (!matchPaths.isEmpty()) {
      hasInCondition = true;
    }

    String likePattern = "";
    boolean hasLikeCondition = false;
    if (includeSubdir) {
      likePattern = childrenLikePattern(url.toString());
      hasLikeCondition = true;
    }

    String inCondition = String.format("%s IN (:matchPaths)", daoClassInfo.urlFieldName);
    String likeCondition =
        String.format("%s LIKE :likePattern ESCAPE '\\'", daoClassInfo.urlFieldName);
    List<NormalizedURL> spellings = storageLocationSpellings(url);
    if (includeSubdir && spellings.size() > 1) {
      likeCondition =
          "("
              + likeCondition
              + " OR "
              + daoClassInfo.urlFieldName
              + " LIKE :alternateLikePattern ESCAPE '\\')";
    }
    String condition = null;
    if (hasInCondition && hasLikeCondition) {
      condition = inCondition + " OR " + likeCondition;
    } else if (hasInCondition) {
      condition = inCondition;
    } else if (hasLikeCondition) {
      condition = likeCondition;
    } else {
      // This is not supposed to happen unless there's a bug.
      throw new RuntimeException("At least one condition must be provided");
    }

    if (!daoClassInfo.filterCondition.isEmpty()) {
      condition = String.format("%s AND (%s)", daoClassInfo.filterCondition, condition);
    }

    String queryString =
        String.format(
            "FROM %s WHERE %s ORDER BY LENGTH(%s) DESC",
            daoClassInfo.clazz.getSimpleName(), condition, daoClassInfo.urlFieldName);

    Query<T> query = session.createQuery(queryString, (Class<T>) daoClassInfo.clazz);
    if (!matchPaths.isEmpty()) {
      List<String> matchPathsList =
          matchPaths.stream()
              .flatMap(path -> storageLocationSpellings(path).stream())
              .map(NormalizedURL::toString)
              .toList();
      query.setParameter("matchPaths", matchPathsList);
    }
    if (!likePattern.isEmpty()) {
      query.setParameter("likePattern", likePattern);
      if (spellings.size() > 1) {
        query.setParameter(
            "alternateLikePattern", escapeLikePattern(spellings.get(1).toString()) + "/%");
      }
    }
    query.setMaxResults(limit);
    return query;
  }

  /**
   * Generates a list of all parent paths for a given URL, from immediate parent to root.
   *
   * <p>This method walks up the directory tree, collecting each parent URL until reaching the root.
   * For example, for "s3://bucket/a/b/c", it returns ["s3://bucket/a/b", "s3://bucket/a",
   * "s3://bucket"].
   *
   * <p>Special handling is applied for file:// URLs to ensure proper formatting (file:/// instead
   * of file:/), as Hadoop's Path class normalizes file URLs differently than other schemes.
   *
   * @param url The URL to extract parent paths from
   * @return List of parent paths from immediate parent to root, empty list if URL has no parent
   */
  @VisibleForTesting
  public static List<NormalizedURL> getParentPathsList(NormalizedURL url) {
    List<NormalizedURL> parentPaths = new ArrayList<>();

    // Use Hadoop's Path class which handles URLs natively
    Path path = new Path(url.toString()).getParent();
    // Iterate from parent URL up to the root using getParent()
    while (path != null) {
      parentPaths.add(NormalizedURL.from(path.toString()));
      path = path.getParent();
    }
    return parentPaths;
  }

  /**
   * Escapes special LIKE pattern characters (% and _) in a string. Uses backslash as the escape
   * character.
   *
   * @param value The string to escape
   * @return The escaped string safe for use in LIKE patterns
   */
  @VisibleForTesting
  static String escapeLikePattern(String value) {
    // Escape backslash first, then % and _
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
  }

  /**
   * A LIKE pattern, for {@code ESCAPE '\'}, that matches the locations strictly under a URL. A
   * filesystem root already ends in '/', but a child must add at least one character.
   */
  private static String childrenLikePattern(String url) {
    String escaped = escapeLikePattern(url);
    return escaped + (escaped.endsWith("/") ? "_%" : "/%");
  }

  /**
   * Validates that a URL does not contain the reserved managed storage prefix.
   *
   * <p>This check ensures that user-specified paths (such as external location URLs or storage
   * roots for catalogs/schemas) do not use or interfere with the reserved {@code __unitystorage}
   * namespace used for managed entities.
   *
   * @param url the URL to validate
   * @throws BaseException with ErrorCode.INVALID_ARGUMENT if the URL contains the managed storage
   *     prefix
   */
  public static void validateNotSameOrUnderManagedStoragePrefix(NormalizedURL url) {
    // url does not contain the reserved namespace `__unitystorage`
    if (url.toString().contains(Constants.MANAGED_STORAGE_PREFIX)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          String.format(
              "Input path '%s' contains managed storage prefix %s.",
              url, Constants.MANAGED_STORAGE_PREFIX));
    }
  }

  /**
   * Validates that a URL is not a parent directory of any managed storage locations.
   *
   * <p>This prevents external locations from being created at paths that would encompass managed
   * catalog/schema storage locations or uncommitted staging tables.
   */
  private static void validateNotAboveManagedStorage(Session session, NormalizedURL url) {
    if (isAboveManagedStorageContainer(session, url)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Input path '" + url + "' overlaps with managed storage.");
    }

    // volumes, committed tables, and models are checked by validateExternalStorageAvailable.
    // Uncommitted staging tables aren't yet.
    // In normal cases the staging tables are under catalogs or schemas so the above check already
    // makes sure the input url doesn't cover any staging tables or tables. This check covers an
    // uncommitted staging row whose schema no longer exists.
    if (generateEntitiesDAOsWithURLOverlapQuery(
            session,
            url,
            UNCOMMITTED_STAGING_TABLE_DAO_INFO,
            /* limit= */ 1,
            /* includeParent= */ false,
            /* includeSelf= */ false,
            /* includeSubdir= */ true)
        .stream()
        .findAny()
        .isPresent()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Input path '" + url + "' overlaps with staging table.");
    }
  }

  /**
   * Validates that a URL does not overlap with any managed storage locations.
   *
   * <p>This performs three checks:
   *
   * <ol>
   *   <li>The URL does not contain the {@code __unitystorage} prefix (same or under managed
   *       storage)
   *   <li>The URL is not a parent directory that would contain managed storage locations (above
   *       managed storage)
   *   <li>On cloud storage, the URL is not a different spelling of a path that overlaps managed
   *       storage
   * </ol>
   *
   * <p>{@link #validateExternalStorageAvailable} calls this when an external table or volume claims
   * a URL, so that it can't interfere with managed storage.
   *
   * @param session the Hibernate session for database queries
   * @param url the URL to validate
   * @throws BaseException with ErrorCode.INVALID_ARGUMENT if the URL overlaps with managed storage
   */
  private void validateNotOverlapWithManagedStorage(Session session, NormalizedURL url) {
    validateNotSameOrUnderManagedStoragePrefix(url);
    validateNotAboveManagedStorage(session, url);
    if (hasManagedStorageAlias(session, url, MANAGED_STORAGE_AND_TABLE_DAO_INFOS)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Input path '" + url + "' overlaps with managed storage.");
    }
  }

  /**
   * Whether a cloud URL overlaps managed storage that is stored in a different spelling, or that a
   * default storage root holds. A location that is in managed storage as written was allocated by
   * the server, so it is not checked. A new external table or volume and a client credential both
   * use this check, so that no location is accepted and then refused credentials.
   */
  private boolean hasManagedStorageAlias(
      Session session, NormalizedURL url, List<DaoClassInfo> managedStorage) {
    return !url.toString().contains(Constants.MANAGED_STORAGE_PREFIX)
        && (hasCloudStorageAlias(session, url, managedStorage, /* includeSubdir= */ true)
            || isDefaultManagedStorageAlias(url));
  }

  /**
   * Validates that an external location at the given URL is not in use, so that removing the URL
   * from it does not leave anything without credentials. It is in use when:
   *
   * <ul>
   *   <li>a storage cleanup is pending above, at, or under the URL
   *   <li>a table, volume, or registered model is stored at or under the URL
   *   <li>a catalog or schema keeps its managed storage under the URL
   * </ul>
   *
   * @param session the caller's Hibernate session
   * @param url the URL of the external location
   * @throws BaseException with FAILED_PRECONDITION for a pending cleanup, INVALID_ARGUMENT
   *     otherwise
   */
  public static void validateExternalLocationNotInUse(Session session, NormalizedURL url) {
    LocationUse use = findLocationUse(session, url);
    if (use.pendingCleanup()) {
      throw new BaseException(
          ErrorCode.FAILED_PRECONDITION,
          "Input path overlaps pending storage cleanup. " + FORCE_HINT);
    }
    use.storageUser()
        .ifPresent(
            user -> {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  "External location still used by " + user + ". " + FORCE_HINT);
            });
  }

  /**
   * What keeps an external location at a URL in use, as checked by {@link
   * #validateExternalLocationNotInUse}.
   *
   * @param pendingCleanup whether a storage cleanup is pending above, at, or under the URL
   * @param storageUser the first securable found that stores data at or under the URL, such as
   *     {@code volume '<id>'} or {@code a catalog}
   */
  public record LocationUse(boolean pendingCleanup, Optional<String> storageUser) {
    public boolean inUse() {
      return pendingCleanup || storageUser.isPresent();
    }
  }

  /**
   * Finds what keeps an external location at the URL in use, without throwing merely because the
   * location is in use.
   */
  public static LocationUse findLocationUse(Session session, NormalizedURL url) {
    // Look for users first. A drop removes the user and queues its cleanup in one commit, so the
    // cleanup query sees the task of any drop that hid its user from the first query.
    Optional<String> storageUser = findStorageUser(session, url);
    return new LocationUse(hasPendingCleanupOverlap(session, url), storageUser);
  }

  private static Optional<String> findStorageUser(Session session, NormalizedURL url) {
    return getAllEntityDAOsWithURLOverlap(
            session,
            url,
            STORAGE_USER_TYPES,
            /* limit= */ 1,
            /* includeParent= */ false,
            /* includeSelf= */ true,
            /* includeSubdir= */ true)
        .stream()
        .findAny()
        .map(pair -> describeStorageUser(pair.getLeft(), pair.getRight().getId()));
  }

  /**
   * Catalogs and schemas are named by type only, so a caller who can manage the location but not
   * see the catalog or schema doesn't learn its ID.
   */
  private static String describeStorageUser(SecurableType type, UUID id) {
    return MANAGED_SECURABLE_TYPE_CONTAINERS.contains(type)
        ? "a " + type
        : String.format("%s '%s'", type, id);
  }

  /**
   * Returns whether an external location moved from {@code currentUrl} to {@code newUrl} still
   * covers everything under {@code currentUrl}, which holds when the new URL is the same or a
   * parent. A narrowed or unrelated URL does not, so the in-use check applies to it.
   */
  public static boolean stillCovers(NormalizedURL newUrl, NormalizedURL currentUrl) {
    List<NormalizedURL> spellings = storageLocationSpellings(newUrl);
    return spellings.contains(currentUrl)
        || getParentPathsList(currentUrl).stream().anyMatch(spellings::contains);
  }

  /** ADLS uses the same account, container, and path for both supported URI schemes. */
  private static List<NormalizedURL> storageLocationSpellings(NormalizedURL url) {
    String location = url.toString();
    if (location.startsWith("abfs://")) {
      return List.of(url, NormalizedURL.from("abfss" + location.substring("abfs".length())));
    }
    if (location.startsWith("abfss://")) {
      return List.of(url, NormalizedURL.from("abfs" + location.substring("abfss".length())));
    }
    return List.of(url);
  }

  /** Returns whether the parent paths of {@code url} can be built, which fails for s3:///. */
  public static boolean canBuildParentPaths(NormalizedURL url) {
    try {
      getParentPathsList(url);
      return true;
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  /**
   * Checks whether unfinished cleanup overlaps the given path.
   *
   * @param session the caller's Hibernate session
   * @param url the normalized path to check
   * @return whether unfinished cleanup overlaps the path
   */
  public static boolean hasPendingCleanupOverlap(Session session, NormalizedURL url) {
    return hasOverlap(session, url, PENDING_CLEANUP_TASK_DAO_INFO, true)
        || hasCloudStorageAlias(session, url, List.of(PENDING_CLEANUP_TASK_DAO_INFO), true);
  }

  private static boolean hasCleanupReservationOverlap(
      Session session, NormalizedURL url, boolean includeSubdir) {
    return hasOverlap(session, url, STORAGE_CLEANUP_TASK_DAO_INFO, includeSubdir)
        || hasCloudStorageAlias(
            session, url, List.of(STORAGE_CLEANUP_TASK_DAO_INFO), includeSubdir);
  }

  private static boolean hasCloudStorageAlias(
      Session session, NormalizedURL url, List<DaoClassInfo> types, boolean includeSubdir) {
    UriScheme scheme = UriScheme.fromURI(url.toUri());
    return (scheme == UriScheme.ABFS
            || scheme == UriScheme.ABFSS
            || scheme == UriScheme.S3
            || scheme == UriScheme.GS)
        && hasStorageAlias(session, url, types, includeSubdir);
  }

  private static void validateNoCleanupReservation(
      Session session, NormalizedURL url, boolean includeSubdir) {
    if (hasCleanupReservationOverlap(session, url, includeSubdir)
        || (includeSubdir
            && hasStorageAlias(
                session, url, List.of(REGISTERED_TABLE_RESERVATION_DAO_INFO), true))) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED,
          "Input path overlaps pending storage cleanup or a retired registered directory.");
    }
  }

  private static boolean hasRegisteredTableReservationOverlap(Session session, NormalizedURL url) {
    return hasOverlap(session, url, REGISTERED_TABLE_RESERVATION_DAO_INFO, true)
        || hasStorageAlias(session, url, List.of(REGISTERED_TABLE_RESERVATION_DAO_INFO), true);
  }

  private static boolean hasOverlap(
      Session session, NormalizedURL url, DaoClassInfo type, boolean includeSubdir) {
    return !generateEntitiesDAOsWithURLOverlapQuery(
            session,
            url,
            type,
            /* limit= */ 1,
            /* includeParent= */ true,
            /* includeSelf= */ true,
            includeSubdir)
        .getResultList()
        .isEmpty();
  }

  /** The storage identity checked before and after registration reads storage. */
  public record RegistrationCredential(
      UUID locationId,
      NormalizedURL location,
      UUID credentialId,
      String fingerprint,
      String endpoint,
      Boolean pathStyleAccess) {}

  /** A configured storage boundary and destination identities for adopting an Iceberg table. */
  public record RegistrationStorage(
      NormalizedURL location,
      UUID catalogId,
      UUID schemaId,
      Optional<UUID> externalLocationId,
      Optional<RegistrationCredential> credential) {}

  private static RegistrationStorage registrationStorage(
      Session session,
      RepositoryUtils.CatalogAndSchemaDao parents,
      NormalizedURL location,
      Optional<UUID> externalLocationId) {
    Optional<RegistrationCredential> credential =
        (UriScheme.fromURI(location.toUri()) == UriScheme.FILE
                ? Optional.<ExternalLocationDAO>empty()
                : getExternalLocationForPath(session, location))
            .map(
                externalLocation -> {
                  CredentialDAO dao = getLocationCredential(session, externalLocation, location);
                  return new RegistrationCredential(
                      externalLocation.getId(), NormalizedURL.from(externalLocation.getUrl()),
                      dao.getId(), dao.getCredentialFingerprint(),
                      externalLocation.getEndpoint(), externalLocation.getS3PathStyleAccess());
                });
    return new RegistrationStorage(
        location,
        parents.catalogInfoDAO().getId(),
        parents.schemaInfoDAO().getId(),
        externalLocationId,
        credential);
  }

  /**
   * Resolves a path before reading registration metadata. Managed directories belonging to another
   * catalog or schema cannot be adopted through a covering external location.
   *
   * @param session the caller's transaction
   * @param parents the destination catalog and schema
   * @param path the metadata file or table directory
   * @param defaultRoot the server's managed table storage root, if configured
   * @param defaultModelRoot the server's managed model storage root, if configured
   * @return the storage boundary and, for external storage, the location to authorize
   * @throws BaseException if the path has no permitted storage boundary
   */
  public static RegistrationStorage resolveRegistrationStorage(
      Session session,
      RepositoryUtils.CatalogAndSchemaDao parents,
      NormalizedURL path,
      Optional<NormalizedURL> defaultRoot,
      Optional<NormalizedURL> defaultModelRoot) {
    LocalStorageLocationValidator.validateCanonicalLocalLocation(path);
    // Default roots have no namespace row. Keep their allocation directories reserved after
    // cleanup.
    if (Stream.concat(defaultRoot.stream(), defaultModelRoot.stream())
        .map(ExternalLocationUtils::managedStorageUnder)
        .anyMatch(
            root -> stillCovers(path, root) || hasStorageAlias(path, root.toString(), true))) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "The table path must not contain or equal a shared managed storage directory.");
    }
    validateNoRegistrationAliases(session, path);
    validateRegistrationPathAvailable(session, path);
    var managedOwners =
        getAllEntityDAOsWithURLOverlap(
            session,
            path,
            MANAGED_SECURABLE_TYPE_CONTAINERS,
            Integer.MAX_VALUE,
            /* includeParent= */ true,
            /* includeSelf= */ true,
            /* includeSubdir= */ false);
    for (var owner : managedOwners) {
      UUID expected =
          owner.getLeft() == SecurableType.CATALOG
              ? parents.catalogInfoDAO().getId()
              : parents.schemaInfoDAO().getId();
      if (!expected.equals(owner.getRight().getId())) {
        throw new BaseException(
            ErrorCode.PERMISSION_DENIED,
            "The path is inside another catalog or schema's managed storage.");
      }
    }
    Optional<NormalizedURL> managedRoot =
        Stream.of(
                parents.schemaInfoDAO().getStorageLocation(),
                parents.catalogInfoDAO().getStorageLocation(),
                defaultRoot
                    .map(ExternalLocationUtils::managedStorageUnder)
                    .map(NormalizedURL::toString)
                    .orElse(null))
            .filter(java.util.Objects::nonNull)
            .map(NormalizedURL::from)
            .filter(root -> isStrictSubpath(path, root))
            .max(Comparator.comparingInt(root -> root.toString().length()));
    if (managedRoot.isPresent()) {
      // ID-based directories can have old cleanup calls in flight after their task is removed.
      if (Stream.concat(
              Stream.of(
                      ManagedResourceType.TABLE,
                      ManagedResourceType.VOLUME,
                      ManagedResourceType.REGISTERED_MODEL)
                  .map(ManagedResourceType::pathSegment),
              Stream.of(
                  Constants.MANAGED_STORAGE_CATALOG_SEGMENT,
                  Constants.MANAGED_STORAGE_SCHEMA_SEGMENT))
          .map(segment -> NormalizedURL.from(managedRoot.get() + "/" + segment))
          .anyMatch(
              root -> stillCovers(root, path) || hasStorageAlias(path, root.toString(), true))) {
        throw new BaseException(
            ErrorCode.INVALID_ARGUMENT,
            "The table path must not use a shared managed storage directory.");
      }
      return registrationStorage(session, parents, managedRoot.get(), Optional.empty());
    }
    validateNotSameOrUnderManagedStoragePrefix(path);
    List<ExternalLocationDAO> locations =
        getEntityDAOsWithURLOverlap(
            session,
            path,
            SecurableType.EXTERNAL_LOCATION,
            1,
            /* includeParent= */ true,
            /* includeSelf= */ false,
            /* includeSubdir= */ false);
    if (locations.isEmpty()) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED,
          "The path must be inside an external location or the destination's managed storage"
              + " root.");
    }
    ExternalLocationDAO location = locations.get(0);
    return registrationStorage(
        session, parents, NormalizedURL.from(location.getUrl()), Optional.of(location.getId()));
  }

  /** Filesystem aliases and decoded cloud escapes can hide an occupied storage directory. */
  private static void validateNoRegistrationAliases(Session session, NormalizedURL path) {
    List<DaoClassInfo> types =
        Stream.concat(
                SECURABLE_TYPE_TO_DAO_MAP.values().stream(),
                Stream.of(UNCOMMITTED_STAGING_TABLE_DAO_INFO, STORAGE_CLEANUP_TASK_DAO_INFO))
            .toList();
    if (hasStorageAlias(session, path, types, true)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "Registration path overlaps a stored URL through a storage alias."
              + " Resolve the existing storage entry before registration.");
    }
  }

  private static boolean hasStorageAlias(
      Session session, NormalizedURL path, List<DaoClassInfo> types, boolean includeSubdir) {
    return anyAliasCandidate(
        session, path, types, stored -> hasStorageAlias(path, stored, includeSubdir));
  }

  /**
   * Like {@link #hasStorageAlias(Session, NormalizedURL, List, boolean)}, for a check that refuses
   * a path because another resource is stored there in a different spelling. A stored location that
   * covers the path, or is under it, once it is normalized is not another one, even if an earlier
   * release stored it with, for example, a trailing slash.
   */
  private static boolean hasAliasOfAnotherLocation(
      Session session, NormalizedURL path, List<DaoClassInfo> types, boolean includeSubdir) {
    return anyAliasCandidate(
        session,
        path,
        types,
        stored -> {
          NormalizedURL storedUrl = NormalizedURL.from(stored);
          return !stillCovers(path, storedUrl)
              && !stillCovers(storedUrl, path)
              && hasStorageAlias(path, stored, includeSubdir);
        });
  }

  private static boolean anyAliasCandidate(
      Session session, NormalizedURL path, List<DaoClassInfo> types, Predicate<String> isAlias) {
    for (DaoClassInfo type : types) {
      Optional<AliasCandidates> candidates = aliasCandidates(path, type.urlFieldName);
      if (candidates.isEmpty()) {
        return false;
      }
      String filter = type.filterCondition.isEmpty() ? "" : type.filterCondition + " AND ";
      SelectionQuery<String> query =
          session.createSelectionQuery(
              "SELECT "
                  + type.urlFieldName
                  + " FROM "
                  + type.clazz.getSimpleName()
                  + " WHERE "
                  + filter
                  + "("
                  + candidates.get().condition()
                  + ")",
              String.class);
      candidates.get().parameters().forEach(query::setParameter);
      candidates.get().listParameters().forEach(query::setParameterList);
      try (Stream<String> locations = query.getResultStream()) {
        if (locations.anyMatch(isAlias)) {
          return true;
        }
      }
    }
    return false;
  }

  /** An HQL condition for the stored locations to compare with a path, and its parameters. */
  private record AliasCandidates(
      String condition,
      Map<String, String> parameters,
      Map<String, Collection<String>> listParameters) {}

  /**
   * Whether a location names its storage as written: it has no escape, query or fragment, and no
   * capital letter in an Azure container or host.
   */
  private static boolean isPlainLocation(NormalizedURL url) {
    if (!CharMatcher.anyOf("%?#").matchesNoneOf(url.toString())) {
      return false;
    }
    URI uri = url.toUri();
    String authority = uri.getRawAuthority();
    return !uri.getScheme().startsWith("abfs")
        || authority == null
        || authority.equals(authority.toLowerCase(Locale.ROOT));
  }

  /**
   * Selects the stored locations that can be a different spelling of {@code path}, so that the
   * others are not read. Two {@linkplain #isPlainLocation plain} cloud locations overlap only as
   * written, which the SQL overlap checks handle. So a plain path is compared only with the stored
   * locations that match {@link #ALIAS_SPELLING_PATTERNS} or have a capital letter in an Azure
   * host. Any other path is also compared with the stored locations that overlap its decoded form
   * as written.
   *
   * @return the condition, or empty if the path's scheme has no aliases
   */
  private static Optional<AliasCandidates> aliasCandidates(NormalizedURL path, String field) {
    URI uri = path.toUri();
    Map<String, String> parameters = new HashMap<>();
    Map<String, Collection<String>> listParameters = new HashMap<>();
    String condition =
        switch (UriScheme.fromURI(uri)) {
          case FILE -> field + " LIKE 'file:%'";
          // Credentials are scoped by the bucket as written, so only its locations are read.
          case S3, GS -> {
            String inBucket =
                isAtOrUnderRoot(field, uri.getScheme() + "://" + uri.getRawAuthority(), parameters);
            yield inBucket + " AND " + hasAliasSpelling(field, parameters);
          }
          // Credentials use the decoded container and account, so an escaped spelling of the
          // container is read too, and so are both schemes.
          case ABFS, ABFSS ->
              field
                  + " LIKE 'abfs%' AND ("
                  + hasAliasSpelling(field, parameters)
                  + " OR "
                  + hasCapitalInAzureAuthority(field)
                  + ")";
          default -> null;
        };
    if (condition == null) {
      return Optional.empty();
    }
    if (UriScheme.fromURI(uri) != UriScheme.FILE && !isPlainLocation(path)) {
      condition =
          "(" + condition + ") OR " + overlapsDecodedPath(field, path, parameters, listParameters);
    }
    return Optional.of(new AliasCandidates(condition, parameters, listParameters));
  }

  /**
   * Matches the stored locations without an escape that are at, above or under the decoded form of
   * {@code path}, by {@link #storageIdentity} or, on S3 and GCS, by its literal key. A location
   * under the literal key but not under the identity has a dot segment or a repeated slash, so
   * {@link #ALIAS_SPELLING_PATTERNS} match it.
   */
  private static String overlapsDecodedPath(
      String field,
      NormalizedURL path,
      Map<String, String> parameters,
      Map<String, Collection<String>> listParameters) {
    NormalizedURL identity = storageIdentity(path);
    Set<String> atOrAbove =
        Stream.concat(Stream.of(identity), getParentPathsList(identity).stream())
            .flatMap(location -> storageLocationSpellings(location).stream())
            .map(NormalizedURL::toString)
            .collect(Collectors.toCollection(HashSet::new));
    URI uri = path.toUri();
    if (!uri.getScheme().startsWith("abfs")) {
      String bucket = uri.getScheme() + "://" + uri.getRawAuthority();
      String key = CharMatcher.is('/').trimLeadingFrom(uri.getPath());
      IntStream.rangeClosed(1, key.length())
          .filter(end -> end == key.length() || key.charAt(end) == '/')
          .mapToObj(end -> bucket + "/" + key.substring(0, end))
          // PostgreSQL refuses a NUL in a parameter, and no stored location has one.
          .filter(location -> location.indexOf('\0') < 0)
          .forEach(atOrAbove::add);
    }
    listParameters.put("atOrAbove", atOrAbove);
    return storageLocationSpellings(identity).stream()
        .map(location -> isAtOrUnderRoot(field, location.toString(), parameters))
        .collect(Collectors.joining(" OR ", field + " IN (:atOrAbove) OR ", ""));
  }

  /** Also matches the root followed by a query or a fragment, which name the root itself. */
  private static String isAtOrUnderRoot(String field, String root, Map<String, String> parameters) {
    int i = parameters.size();
    String escaped = root.replace("!", "!!").replace("%", "!%").replace("_", "!_");
    parameters.put("root" + i, root);
    parameters.put("underRoot" + i, escaped + "/%");
    parameters.put("rootQuery" + i, escaped + "?%");
    parameters.put("rootFragment" + i, escaped + "#%");
    return ("(%1$s = :root%2$d OR %1$s LIKE :underRoot%2$d ESCAPE '!'"
            + " OR %1$s LIKE :rootQuery%2$d ESCAPE '!' OR %1$s LIKE :rootFragment%2$d ESCAPE '!')")
        .formatted(field, i);
  }

  private static String hasAliasSpelling(String field, Map<String, String> parameters) {
    return IntStream.range(0, ALIAS_SPELLING_PATTERNS.size())
        .mapToObj(
            i -> {
              parameters.put("spelling" + i, ALIAS_SPELLING_PATTERNS.get(i));
              return field + " LIKE :spelling" + i + " ESCAPE '!'";
            })
        .collect(Collectors.joining(" OR ", "(", ")"));
  }

  /** Matches a capital letter before the first slash after {@code abfs://} or {@code abfss://}. */
  private static String hasCapitalInAzureAuthority(String field) {
    String root = "SUBSTRING(%1$s, 1, LOCATE('/', CONCAT(%1$s, '/'), 9))".formatted(field);
    return root + " <> LOWER(" + root + ")";
  }

  @VisibleForTesting
  static boolean hasStorageAlias(NormalizedURL path, String stored, boolean includeSubdir) {
    NormalizedURL storedUrl = NormalizedURL.from(stored);
    UriScheme scheme = UriScheme.fromURI(path.toUri());
    UriScheme storedScheme = UriScheme.fromURI(storedUrl.toUri());
    // The SQL overlap checks already handle these spellings, including authorized containers. They
    // compare the stored text, so they miss a cloud location stored in a form that NormalizedURL
    // changes, such as one with a trailing slash.
    boolean isStoredNormalized =
        storedScheme == UriScheme.FILE || storedUrl.toString().equals(stored);
    if (isStoredNormalized && (stillCovers(path, storedUrl) || stillCovers(storedUrl, path))) {
      return false;
    }
    if (scheme == UriScheme.FILE && storedScheme == UriScheme.FILE) {
      return includeSubdir
          && LocalStorageLocationValidator.storagePathsOverlap(
              Paths.get(path.toUri()), Paths.get(storedUrl.toUri()));
    }
    if (((scheme == UriScheme.ABFS || scheme == UriScheme.ABFSS)
            && (storedScheme == UriScheme.ABFS || storedScheme == UriScheme.ABFSS))
        || ((scheme == UriScheme.S3 || scheme == UriScheme.GS) && scheme == storedScheme)) {
      NormalizedURL identity = storageIdentity(path);
      NormalizedURL storedIdentity = storageIdentity(storedUrl);
      return stillCovers(storedIdentity, identity)
          || (includeSubdir && stillCovers(identity, storedIdentity))
          || ((scheme == UriScheme.S3 || scheme == UriScheme.GS)
              && literalKeysOverlap(path, storedUrl, includeSubdir));
    }
    return false;
  }

  /**
   * S3 and GCS object keys are plain strings with no {@code ..} semantics, and their credential
   * policies use the decoded key as written, without its leading slashes. A stored location such as
   * {@code s3://bucket/a/%2E%2E/b} keeps its keys under {@code a/}, while {@link #storageIdentity}
   * reads it as {@code b}, so the decoded keys are also compared without collapsing dot segments.
   * Leading slashes are trimmed the way the AWS and GCS credential vendors trim them, so an encoded
   * {@code %2F} at the start reaches the same key.
   */
  private static boolean literalKeysOverlap(
      NormalizedURL path, NormalizedURL stored, boolean includeSubdir) {
    URI uri = path.toUri();
    URI storedUri = stored.toUri();
    if (!Objects.equals(uri.getRawAuthority(), storedUri.getRawAuthority())) {
      return false;
    }
    String key = CharMatcher.is('/').trimLeadingFrom(uri.getPath());
    String storedKey = CharMatcher.is('/').trimLeadingFrom(storedUri.getPath());
    return isSameOrUnderKey(key, storedKey) || (includeSubdir && isSameOrUnderKey(storedKey, key));
  }

  /**
   * Whether {@code key} is {@code prefix} or a key under it, as a credential scope matches it. An
   * empty prefix (the bucket root) covers the whole bucket. A prefix that already ends with a slash
   * covers every key that starts with it: the AWS session policy also allows listing with the key
   * itself as the prefix, so a credential for {@code a/} can list the names of all keys under it.
   */
  private static boolean isSameOrUnderKey(String key, String prefix) {
    String subtree = prefix.endsWith("/") ? prefix : prefix + "/";
    return prefix.isEmpty() || key.equals(prefix) || key.startsWith(subtree);
  }

  /**
   * Credential policies, Azure prefix cleanup and local file access use the decoded path. An Azure
   * host names its account in any case, so it is compared in lower case; the container and path are
   * not. Keep {@link #isPlainLocation} and {@link #aliasCandidates} in sync.
   */
  @VisibleForTesting
  static NormalizedURL storageIdentity(NormalizedURL location) {
    URI uri = location.toUri();
    boolean isAzure = uri.getScheme().startsWith("abfs");
    String authority = uri.getAuthority();
    if (isAzure && authority != null) {
      int host = authority.lastIndexOf('@') + 1;
      authority = authority.substring(0, host) + authority.substring(host).toLowerCase(Locale.ROOT);
    }
    try {
      return NormalizedURL.from(
          new URI(isAzure ? "abfs" : uri.getScheme(), authority, uri.getPath(), null, null)
              .normalize());
    } catch (URISyntaxException e) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid cloud storage path.", e);
    }
  }

  /** Rejects adoption of occupied, shared, or cleanup-reserved storage. */
  private static void validateRegistrationPathAvailable(Session session, NormalizedURL path) {
    if (!getAllEntityDAOsWithURLOverlap(
                session,
                path,
                DATA_SECURABLE_TYPES,
                1,
                /* includeParent= */ true,
                /* includeSelf= */ true,
                /* includeSubdir= */ true)
            .isEmpty()
        || !generateEntitiesDAOsWithURLOverlapQuery(
                session,
                path,
                UNCOMMITTED_STAGING_TABLE_DAO_INFO,
                1,
                /* includeParent= */ true,
                /* includeSelf= */ true,
                /* includeSubdir= */ true)
            .getResultList()
            .isEmpty()
        || hasCleanupReservationOverlap(session, path, true)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "The path overlaps an existing table, volume, model, staging table, pending storage"
              + " cleanup, or a retired registered directory.");
    }
    if (!getAllEntityDAOsWithURLOverlap(
            session,
            path,
            List.of(SecurableType.CATALOG, SecurableType.SCHEMA, SecurableType.EXTERNAL_LOCATION),
            1,
            /* includeParent= */ false,
            /* includeSelf= */ true,
            /* includeSubdir= */ true)
        .isEmpty()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "The table path must not contain or equal a shared storage location.");
    }
  }

  /**
   * Serializes storage allocation with table registration; use READ COMMITTED. Overlap checks can
   * read local filesystem identity while this lock is held.
   */
  public static void lockStorageAllocation(Session session) {
    MetastoreDAO metastore =
        RepositoryUtils.unavailableOnLockFailure(
            "managed storage",
            () ->
                session
                    .createSelectionQuery("FROM MetastoreDAO ORDER BY id", MetastoreDAO.class)
                    .setMaxResults(1)
                    .setHibernateLockMode(LockMode.PESSIMISTIC_WRITE)
                    .getSingleResultOrNull());
    if (metastore == null) {
      throw new BaseException(
          ErrorCode.FAILED_PRECONDITION,
          "The metastore must be initialized before storage can be allocated.");
    }
  }

  /**
   * Validates that a new external table or volume can claim a URL: it overlaps no managed storage,
   * no registered table's directory, and no table, volume, or registered model.
   *
   * @param session the caller's Hibernate session, holding {@link #lockStorageAllocation}
   * @param url the storage location to claim
   * @throws BaseException with INVALID_ARGUMENT if the URL overlaps any of them
   */
  public void validateExternalStorageAvailable(Session session, NormalizedURL url) {
    validateNotOverlapWithManagedStorage(session, url);
    validateNotOverlapWithRegisteredTables(session, url);
    validateNoDataSecurableOverlap(session, url, /* includeSubdir= */ true);
  }

  /**
   * Validates that a catalog or schema storage root is not at or under a table, volume, or
   * registered model, so that its managed storage cannot land inside their directories. A location
   * in a different spelling counts too: {@link #getClientCredentialForPath} would refuse
   * credentials for that table or volume once the catalog or schema exists. Such a location that
   * contains the storage root also contains the storage location, so only the latter is compared.
   * It is new, so a location can be under it only if the root has a query or a fragment, which
   * credentials leave out together with everything after it.
   *
   * @param session the caller's Hibernate session, holding {@link #lockStorageAllocation}
   * @param storageRoot the storage root of the new catalog or schema
   * @param storageLocation its managed storage location under the root
   * @throws BaseException with INVALID_ARGUMENT if a data securable contains either of them
   */
  public static void validateStorageRootNotInDataSecurable(
      Session session, NormalizedURL storageRoot, NormalizedURL storageLocation) {
    validateNoDataSecurableOverlap(session, storageRoot, /* includeSubdir= */ false);
    if (hasCloudStorageAlias(
        session,
        storageLocation,
        DATA_SECURABLE_TYPES.stream().map(SECURABLE_TYPE_TO_DAO_MAP::get).toList(),
        /* includeSubdir= */ true)) {
      throw overlapsDataSecurableAlias(storageRoot);
    }
  }

  /**
   * Validates that a new managed table or model under a default storage root does not overlap a
   * table, volume, or registered model that is stored in a different spelling, whose credentials
   * {@link #getClientCredentialForPath} would then refuse. A location under a catalog or schema
   * needs no check: {@link #validateStorageRootNotInDataSecurable} made it when that was created,
   * and {@link #validateExternalStorageAvailable} makes it for each later table or volume.
   *
   * @param session the caller's Hibernate session, holding {@link #lockStorageAllocation}
   * @param root the managed storage the location is allocated in
   * @param location the managed location allocated for the new table or model
   * @throws BaseException with INVALID_ARGUMENT if the location overlaps any of them
   */
  public static void validateDefaultLocationNotInDataSecurable(
      Session session, ManagedStorageRoot root, NormalizedURL location) {
    if (root.isServerDefault()
        && hasCloudStorageAlias(
            session, location, DATA_OUTSIDE_MANAGED_STORAGE_DAO_INFOS, /* includeSubdir= */ true)) {
      throw overlapsDataSecurableAlias(location);
    }
  }

  private static BaseException overlapsDataSecurableAlias(NormalizedURL url) {
    return new BaseException(
        ErrorCode.INVALID_ARGUMENT,
        "Input path '"
            + url
            + "' overlaps with an existing table, volume, or registered model that is stored"
            + " under a different spelling of the path.");
  }

  private static void validateNoDataSecurableOverlap(
      Session session, NormalizedURL url, boolean includeSubdir) {
    getAllEntityDAOsWithURLOverlap(
            session,
            url,
            DATA_SECURABLE_TYPES,
            /* limit= */ 1,
            /* includeParent= */ true,
            /* includeSelf= */ true,
            includeSubdir)
        .stream()
        .findAny()
        .ifPresent(
            overlap -> {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  "Input path '"
                      + url
                      + "' overlaps with an existing "
                      + overlap.getLeft().toString().replace('_', ' ')
                      + ".");
            });
  }

  /** Prevents later creates from claiming an adopted directory, including after a drop. */
  public static void validateNotOverlapWithRegisteredTables(Session session, NormalizedURL path) {
    if (hasOverlap(session, path, REGISTERED_TABLE_DAO_INFO, true)
        || hasStorageAlias(session, path, List.of(REGISTERED_TABLE_DAO_INFO), true)
        || hasRegisteredTableReservationOverlap(session, path)) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          "The path overlaps a registered managed table, its pending storage cleanup,"
              + " or its retired directory.");
    }
  }

  /**
   * Checks strict containment, including equivalent Azure schemes.
   *
   * @param path the candidate child location
   * @param root the containing directory
   * @return whether path is below root and does not name the same location
   */
  public static boolean isStrictSubpath(NormalizedURL path, NormalizedURL root) {
    return stillCovers(root, path) && !stillCovers(path, root);
  }

  /** The managed storage under a server default storage root. */
  private static NormalizedURL managedStorageUnder(NormalizedURL defaultStorageRoot) {
    return NormalizedURL.from(defaultStorageRoot + "/" + Constants.MANAGED_STORAGE_PREFIX);
  }

  /**
   * The managed storage that new child entities of a schema are allocated in.
   *
   * @param location the storage location to use as root for child entity storage
   * @param isServerDefault whether it comes from a server default storage root, because neither the
   *     schema nor the catalog has a storage location
   */
  public record ManagedStorageRoot(NormalizedURL location, boolean isServerDefault) {}

  /**
   * Gets the managed storage location for creating child entities (tables, volumes, models) within
   * a catalog/schema.
   *
   * <p>This method returns the storageLocation of the schema if set, otherwise falls back to the
   * catalog's storageLocation. If neither is set, throws an exception.
   *
   * @param catalogAndSchemaDao the catalog and schema DAOs
   * @return the storage location to use as root for child entity storage
   * @throws BaseException with ErrorCode.FAILED_PRECONDITION if neither catalog nor schema has
   *     managed location configured
   */
  public static NormalizedURL getManagedStorageLocation(
      RepositoryUtils.CatalogAndSchemaDao catalogAndSchemaDao) {
    return resolveManagedStorageRoot(catalogAndSchemaDao, Optional::empty).location();
  }

  /**
   * Gets the managed storage location for creating child entities (tables, volumes, models) within
   * a catalog/schema, with a fallback option.
   *
   * <p>The resolution order is:
   *
   * <ol>
   *   <li>Schema's storageLocation (if set)
   *   <li>Catalog's storageLocation (if set)
   *   <li>Fallback storage root with __unitystorage prefix added (if provided and present)
   *   <li>Throws exception if none of the above are available
   * </ol>
   *
   * @param catalogAndSchemaDao the catalog and schema DAOs
   * @param fallbackStorageRoot supplier that provides an optional fallback storage root from server
   *     properties
   * @return the managed storage to allocate child entities in, and whether it is the fallback
   * @throws BaseException with ErrorCode.FAILED_PRECONDITION if no storage root is available
   */
  public static ManagedStorageRoot resolveManagedStorageRoot(
      RepositoryUtils.CatalogAndSchemaDao catalogAndSchemaDao,
      Supplier<Optional<NormalizedURL>> fallbackStorageRoot) {
    CatalogInfoDAO catalogInfoDAO = catalogAndSchemaDao.catalogInfoDAO();
    SchemaInfoDAO schemaInfoDAO = catalogAndSchemaDao.schemaInfoDAO();
    if (schemaInfoDAO.getStorageLocation() != null) {
      return new ManagedStorageRoot(
          NormalizedURL.from(schemaInfoDAO.getStorageLocation()), /* isServerDefault= */ false);
    } else if (catalogInfoDAO.getStorageLocation() != null) {
      return new ManagedStorageRoot(
          NormalizedURL.from(catalogInfoDAO.getStorageLocation()), /* isServerDefault= */ false);
    } else {
      return fallbackStorageRoot
          .get()
          .map(
              fallback ->
                  new ManagedStorageRoot(
                      managedStorageUnder(fallback), /* isServerDefault= */ true))
          .orElseThrow(
              () ->
                  new BaseException(
                      ErrorCode.FAILED_PRECONDITION,
                      "None of catalog, schema or storage-root.tables server property has managed "
                          + "location configured."));
    }
  }

  private static NormalizedURL getManagedLocationForEntity(
      NormalizedURL storageRoot, String prefix, UUID entityId) {
    return NormalizedURL.from(
        String.join("/", List.of(storageRoot.toString(), prefix, entityId.toString())));
  }

  public static NormalizedURL getManagedLocationForSchema(
      NormalizedURL storageRoot, UUID schemaId) {
    return getManagedLocationForEntity(storageRoot, MANAGED_STORAGE_SCHEMA_PREFIX, schemaId);
  }

  public static NormalizedURL getManagedLocationForCatalog(
      NormalizedURL storageRoot, UUID catalogId) {
    return getManagedLocationForEntity(storageRoot, MANAGED_STORAGE_CATALOG_PREFIX, catalogId);
  }

  // The following methods do not add a __unitystorage prefix because the storageRoot
  // is expected to be the storageLocation of a catalog or schema, which already includes
  // the __unitystorage prefix.

  public static NormalizedURL getManagedLocationForTable(
      NormalizedURL parentStorageLocation, UUID tableId) {
    return getManagedLocationForEntity(
        parentStorageLocation, ManagedResourceType.TABLE.pathSegment(), tableId);
  }

  public static NormalizedURL getManagedLocationForVolume(
      NormalizedURL parentStorageLocation, UUID volumeId) {
    return getManagedLocationForEntity(
        parentStorageLocation, ManagedResourceType.VOLUME.pathSegment(), volumeId);
  }

  public static NormalizedURL getManagedLocationForModel(
      NormalizedURL parentStorageLocation, UUID modelId) {
    return getManagedLocationForEntity(
        parentStorageLocation, ManagedResourceType.REGISTERED_MODEL.pathSegment(), modelId);
  }

  public static NormalizedURL getManagedLocationForModelVersion(
      NormalizedURL parentModelStorageLocation, UUID modelVersionId) {
    return getManagedLocationForEntity(
        parentModelStorageLocation,
        ManagedResourceType.MODEL_VERSION.pathSegment(),
        modelVersionId);
  }
}
