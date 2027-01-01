package io.unitycatalog.server.service.sharing;

import static io.opensharing.catalog.DataSourceFormat.DELTA;
import static io.opensharing.catalog.DataSourceFormat.ICEBERG;
import static io.unitycatalog.server.auth.AuthorizeExpressions.VEND_TABLE_CREDENTIAL;
import static io.unitycatalog.server.auth.AuthorizeExpressions.VEND_VOLUME_CREDENTIAL;
import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.TABLE;
import static io.unitycatalog.server.model.SecurableType.VOLUME;

import io.opensharing.auth.AuthContext;
import io.opensharing.auth.Privilege;
import io.opensharing.auth.UserContext;
import io.opensharing.catalog.Asset;
import io.opensharing.catalog.AssetLocation;
import io.opensharing.catalog.AssetType;
import io.opensharing.catalog.CatalogConnector;
import io.opensharing.catalog.CloudProvider;
import io.opensharing.catalog.CredentialRequest;
import io.opensharing.catalog.ResolveOptions;
import io.opensharing.catalog.ResolvedAsset;
import io.opensharing.catalog.StorageCredentials;
import io.opensharing.catalog.StorageOperation;
import io.opensharing.catalog.TableProperties;
import io.opensharing.exception.AssetAccessDeniedException;
import io.opensharing.exception.AssetNotFoundException;
import io.opensharing.exception.CatalogAuthorizationException;
import io.opensharing.exception.CatalogException;
import io.opensharing.exception.UnsupportedAssetTypeException;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.KeyMapper;
import io.unitycatalog.server.auth.decorator.UnityAccessEvaluator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsCredentials;
import io.unitycatalog.server.model.AzureUserDelegationSAS;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.ExternalLocationSettings;
import io.unitycatalog.server.model.GcpOauthToken;
import io.unitycatalog.server.model.S3CompatibleSettings;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.model.VolumeInfo;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.TableRepository.IcebergTableState;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.VolumeRepository;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.CredentialUse;
import io.unitycatalog.server.service.credential.StorageCredentialVendor;
import io.unitycatalog.server.service.credential.aws.S3BucketRegions;
import io.unitycatalog.server.service.delta.DeltaConsts.TableFeature;
import io.unitycatalog.server.service.delta.DeltaPropertyMapper;
import io.unitycatalog.server.service.iceberg.MetadataService;
import io.unitycatalog.server.utils.Names;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.time.Instant;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * In-process OpenSharing connector owned and hosted by Unity Catalog. It reads UC's repositories,
 * authorizes with UC's own access expressions, and vends credentials with UC's credential vendor,
 * so a table or volume can be shared, and read through a share, only by a user UC lets read its
 * data.
 */
public final class UnityCatalogCatalogConnector implements CatalogConnector {

  public static final String NAME = "unity";

  private static final Logger LOGGER = LoggerFactory.getLogger(UnityCatalogCatalogConnector.class);

  /** Reading a table's data: what UC asks before vending it read-only table credentials. */
  private static final Map<String, Object> READ = Map.of("operation", "READ");

  /** Reading a volume's files: what UC asks before vending it read-only volume credentials. */
  private static final Map<String, Object> READ_VOLUME = Map.of("operation", "READ_VOLUME");

  /** The privileges UC's sharing endpoints check before they call OpenSharing. */
  static final Set<Privilege> CHECKED_BY_UC =
      EnumSet.of(
          Privilege.CREATE_SHARE,
          Privilege.CREATE_RECIPIENT,
          Privilege.USE_SHARE,
          Privilege.USE_RECIPIENT);

  private final TableRepository tables;
  private final VolumeRepository volumes;
  private final MetastoreRepository metastore;
  private final UserRepository users;
  private final StorageCredentialVendor credentialVendor;
  private final S3BucketRegions regions;
  private final KeyMapper keyMapper;
  private final MetadataService icebergMetadata;
  private final UnityAccessEvaluator evaluator;

  public UnityCatalogCatalogConnector(
      Repositories repositories,
      UnityCatalogAuthorizer authorizer,
      ServerProperties serverProperties) {
    this.tables = repositories.getTableRepository();
    this.volumes = repositories.getVolumeRepository();
    this.metastore = repositories.getMetastoreRepository();
    this.users = repositories.getUserRepository();
    this.credentialVendor = repositories.getStorageCredentialVendor();
    this.regions = repositories.getS3BucketRegions();
    this.keyMapper = repositories.getKeyMapper();
    this.icebergMetadata = new MetadataService(repositories.getFileOperations());
    try {
      this.evaluator =
          new UnityAccessEvaluator(authorizer, serverProperties.isStrictPrivilegeChecksEnabled());
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("failed to initialize Unity Catalog authorization", e);
    }
  }

  @Override
  public String name() {
    return NAME;
  }

  /**
   * A no-op beyond checking that the caller is an enabled UC user. UC's endpoints that call
   * OpenSharing check the request's privileges with UC's own access expressions first, so the
   * privileges OpenSharing then asks for here are already granted. A privilege that a later
   * OpenSharing version adds is refused until UC's endpoints check it.
   *
   * <p>The admin flag guards transferring the ownership of a share or recipient. UC checks that
   * before calling OpenSharing too, and sets the flag on the context it passes, so the context
   * returned here is never an admin.
   */
  @Override
  public UserContext authorize(AuthContext auth, Privilege privilege) {
    // A null privilege only asks who the caller is.
    if (privilege != null && !CHECKED_BY_UC.contains(privilege)) {
      throw new CatalogAuthorizationException(
          "Unity Catalog does not check the privilege " + privilege);
    }
    User user = user(auth);
    return new UserContext(user.getId(), null, user.getEmail(), false);
  }

  /**
   * Resolves a table or volume the caller may read the data of. An Iceberg table comes with its
   * current metadata, which lists only the snapshots a branch or tag refers to when {@code options}
   * allow that, and with read credentials for its storage location when {@code options} ask for
   * them.
   */
  @Override
  public ResolvedAsset resolveAsset(Asset requested, ResolveOptions options, AuthContext auth) {
    Asset asset = new Asset(requested.type(), Names.lowerFullName(requested.fullName()));
    requireShareableType(asset, "resolves");
    qualifiedName(asset);
    try {
      if (asset.type() == AssetType.VOLUME) {
        VolumeInfo volume = readableVolume(asset, null, auth);
        return ResolvedAsset.builder(AssetType.VOLUME, fullName(volume))
            .catalogAssetId(volume.getVolumeId())
            .location(new AssetLocation(volume.getStorageLocation(), List.of()))
            .build();
      }
      TableInfo table = readableTable(asset, null, auth);
      return ResolvedAsset.builder(AssetType.TABLE, fullName(table))
          .catalogAssetId(table.getTableId())
          .location(new AssetLocation(table.getStorageLocation(), List.of()))
          .additionalProperties(tableProperties(asset, table, options))
          .build();
    } catch (RuntimeException e) {
      throw mapFailure(asset, auth, e);
    }
  }

  /**
   * UC vends credentials for a table's or volume's own storage location only, and read-only: any
   * other operation is refused rather than downgraded to a read. The request's ttl is a hint that
   * UC cannot honor, since the lifetime of what it vends is set by the cloud and by its
   * configuration, so credentials always last their default and say when they expire in {@link
   * StorageCredentials#expiration()}.
   */
  @Override
  public List<StorageCredentials> getStorageCredentials(
      CredentialRequest request, AuthContext auth) {
    if (request.operation() != StorageOperation.READ) {
      throw new CatalogException(
          "the Unity Catalog connector vends read-only credentials, not " + request.operation());
    }
    Asset asset = new Asset(request.assetType(), Names.lowerFullName(request.assetFullName()));
    requireShareableType(asset, "vends credentials for");
    qualifiedName(asset);
    try {
      String storageLocation;
      if (asset.type() == AssetType.VOLUME) {
        storageLocation =
            readableVolume(asset, request.catalogAssetId(), auth).getStorageLocation();
      } else {
        storageLocation = readableTable(asset, request.catalogAssetId(), auth).getStorageLocation();
      }
      return readOnlyCredentials(asset, storageLocation, request.storageLocation());
    } catch (RuntimeException e) {
      throw mapFailure(asset, auth, e);
    }
  }

  /**
   * Read-only credentials for {@code storageLocation}, the asset's own location, which {@code
   * requested}, when set, must be. Empty for a local {@code file:} location, which needs none.
   */
  private List<StorageCredentials> readOnlyCredentials(
      Asset asset, String storageLocation, String requested) {
    NormalizedURL assetLocation = NormalizedURL.from(storageLocation);
    if (requested != null && !assetLocation.equals(NormalizedURL.from(requested))) {
      throw new CatalogException(
          "storage location is not the current location of '" + asset.fullName() + "'");
    }
    TemporaryCredentials minted =
        credentialVendor.vendCredential(
            assetLocation, CredentialContext.READ_ONLY, CredentialUse.CLIENT);
    ExternalLocationSettings settings = minted.getExternalLocationSettings();
    S3CompatibleSettings s3Compatible = settings == null ? null : settings.getS3Compatible();
    // A client must not use credentials whose location settings it does not know, such as settings
    // added after this connector. Checked before the keys, since such a vend may carry none.
    if (settings != null && s3Compatible == null) {
      throw new CatalogException(
          "OpenSharing does not support the storage of '" + asset.fullName() + "' yet");
    }
    if (hasNoCredential(minted)) {
      if ("file".equals(assetLocation.toUri().getScheme())) {
        return List.of();
      }
      throw new CatalogException(
          "Unity Catalog vended no credentials for '" + asset.fullName() + "'");
    }
    String location = requested != null ? requested : storageLocation;
    if (s3Compatible != null) {
      return List.of(s3CompatibleCredentials(asset, location, minted, s3Compatible));
    }
    AwsCredentials aws = minted.getAwsTempCredentials();
    String region = aws == null ? null : awsRegion(assetLocation);
    return List.of(credentials(location, minted, region));
  }

  /**
   * Credentials for S3-compatible storage, with its location's endpoint and path style and the
   * region UC signs for, which UC asks the storage for. Only credentials with a session token, as
   * the STS sessions of a credential with a role have, are shared: without a role, UC vends the
   * credential's key pair itself, which never expires whatever lifetime it is vended with, so it
   * must not reach recipients.
   */
  private static StorageCredentials s3CompatibleCredentials(
      Asset asset, String location, TemporaryCredentials minted, S3CompatibleSettings settings) {
    AwsCredentials aws = minted.getAwsTempCredentials();
    if (aws == null || aws.getSessionToken() == null || aws.getSessionToken().isBlank()) {
      throw new CatalogException(
          "Unity Catalog vends a key pair, not a temporary session, for the storage of '"
              + asset.fullName()
              + "'");
    }
    if (settings.getEndpoint() == null || settings.getEndpoint().isBlank()) {
      throw new CatalogException(
          "the S3-compatible storage of '" + asset.fullName() + "' has no endpoint");
    }
    // UC reports a region with each vend; the default only covers a vend without one.
    String region =
        settings.getRegion() == null || settings.getRegion().isBlank()
            ? S3BucketRegions.DEFAULT_S3_COMPATIBLE_REGION
            : settings.getRegion();
    StorageCredentials session = credentials(location, minted, region);
    Map<String, String> values = new LinkedHashMap<>(session.credentials());
    values.put(StorageCredentials.ENDPOINT, settings.getEndpoint());
    values.put(
        StorageCredentials.PATH_STYLE_ACCESS,
        String.valueOf(Boolean.TRUE.equals(settings.getPathStyleAccess())));
    return new StorageCredentials(
        session.prefix(), session.provider(), values, session.expiration());
  }

  /**
   * The table called {@code asset}, which the caller may read and the connector can serve, and
   * whose id is {@code expectedId} when that is set.
   */
  private TableInfo readableTable(Asset asset, String expectedId, AuthContext auth) {
    TableInfo table = tables.getTable(asset.fullName());
    requireId(asset, expectedId, table.getTableId());
    requireReadable(asset, TABLE, table.getTableId(), VEND_TABLE_CREDENTIAL, READ, auth);
    requireShareable(asset, table);
    return table;
  }

  /**
   * A Delta table's format, or an Iceberg table's format and current metadata, with read
   * credentials when {@code options} ask for them.
   */
  private TableProperties tableProperties(Asset asset, TableInfo table, ResolveOptions options) {
    if (table.getDataSourceFormat() != DataSourceFormat.ICEBERG) {
      return new TableProperties(DELTA, attributes(table));
    }
    IcebergTableState state =
        tables.getIcebergTableState(table.getCatalogName(), table.getSchemaName(), table.getName());
    // Read after the table, so the name may belong to another table by now.
    if (!table.getTableId().equals(state.tableId().toString())) {
      throw new AssetNotFoundException(asset);
    }
    String metadata = icebergMetadataJson(asset, state, options.referencedSnapshotsOnly());
    // Without the metadata, loading the table fails, so nothing is vended for it.
    return new TableProperties(
        ICEBERG,
        state.metadataLocation(),
        metadata,
        options.readCredentials() && metadata != null
            ? readOnlyCredentials(asset, table.getStorageLocation(), null)
            : List.of(),
        attributes(table));
  }

  /**
   * The JSON of an Iceberg table's current metadata, or null when it can't be read, which is
   * logged. Only reading the table needs it, so the other requests that resolve the table, such as
   * getting the share it is in, don't fail with it.
   */
  private String icebergMetadataJson(
      Asset asset, IcebergTableState state, boolean referencedSnapshotsOnly) {
    if (state.metadataLocation() == null) {
      LOGGER.warn("Shared Iceberg table '{}' has no metadata location", asset.fullName());
      return null;
    }
    try {
      TableMetadata metadata =
          icebergMetadata.readTableMetadata(
              NormalizedURL.from(state.metadataLocation()),
              NormalizedURL.from(state.storageLocation()));
      // As UC's own Iceberg REST catalog serves snapshots=refs, so the snapshots left out are
      // neither written into the JSON nor parsed out of it again.
      if (referencedSnapshotsOnly) {
        metadata =
            TableMetadata.buildFrom(metadata)
                .withMetadataLocation(metadata.metadataFileLocation())
                .suppressHistoricalSnapshots()
                .build();
      }
      return TableMetadataParser.toJson(metadata);
    } catch (RuntimeException e) {
      // Each request that resolves the table logs this, so the stack trace is left to DEBUG.
      LOGGER.warn(
          "Could not read the Iceberg metadata of shared table '{}': {}",
          asset.fullName(),
          e.toString());
      LOGGER.debug("Could not read the Iceberg metadata of shared table '{}'", asset.fullName(), e);
      return null;
    }
  }

  /**
   * The volume called {@code asset}, which the caller may read the files of, and whose id is {@code
   * expectedId} when that is set.
   */
  private VolumeInfo readableVolume(Asset asset, String expectedId, AuthContext auth) {
    VolumeInfo volume = volumes.getVolume(asset.fullName());
    requireId(asset, expectedId, volume.getVolumeId());
    requireReadable(asset, VOLUME, volume.getVolumeId(), VEND_VOLUME_CREDENTIAL, READ_VOLUME, auth);
    if (volume.getStorageLocation() == null || volume.getStorageLocation().isBlank()) {
      throw new UnsupportedAssetTypeException("'" + asset.fullName() + "' has no storage location");
    }
    return volume;
  }

  /**
   * Checks {@code expression}, the one UC checks before it vends credentials for {@code operation}
   * on the asset. Keyed by the id of the asset the caller loaded, not its name: a rename or swap
   * since then would otherwise authorize a different asset than the one whose location is vended.
   */
  private void requireReadable(
      Asset asset,
      SecurableType type,
      String id,
      String expression,
      Map<String, Object> operation,
      AuthContext auth) {
    UUID principal;
    try {
      principal = UUID.fromString(user(auth).getId());
    } catch (CatalogAuthorizationException e) {
      // Recipients read as the share's owner, who has lost access to the asset once deleted or
      // disabled, as when their privilege on it is revoked.
      throw new AssetAccessDeniedException(asset, auth.user());
    }
    // The expression checks the catalog, the schema and the asset, so KeyMapper resolves all three
    // ids from the asset's id, and the metastore is added as UC's access decorator does for every
    // request.
    Map<SecurableType, UUID> ids = new HashMap<>(keyMapper.mapResourceKeys(Map.of(type, id)));
    ids.put(METASTORE, metastore.getMetastoreId());
    if (!evaluator.evaluate(principal, expression, ids, operation)) {
      throw new AssetAccessDeniedException(asset, auth.user());
    }
  }

  // UC authenticates callers itself, so OpenSharing names them by the UC user id it was given.
  private User user(AuthContext auth) {
    String userId = auth.user().userId();
    if (userId == null) {
      throw new CatalogAuthorizationException("Unity Catalog requires a UC user id");
    }
    User user;
    try {
      user = users.getUser(userId);
    } catch (BaseException e) {
      if (e.getErrorCode() != ErrorCode.NOT_FOUND) {
        throw new CatalogException("failed to look up Unity Catalog user '" + userId + "'", e);
      }
      throw new CatalogAuthorizationException("'" + userId + "' is not a Unity Catalog user");
    }
    if (user.getState() != User.StateEnum.ENABLED) {
      throw new CatalogAuthorizationException("'" + user.getEmail() + "' is not enabled");
    }
    return user;
  }

  /**
   * The region to sign AWS credentials for: the one configured for the bucket, otherwise the one
   * the bucket reports, as the file IO signs for. Failing to find one is a failure, since the
   * credentials cannot be used without it.
   */
  private String awsRegion(NormalizedURL location) {
    try {
      return regions.getAwsRegion(location.getS3Bucket());
    } catch (BaseException e) {
      throw new CatalogException(
          "Unity Catalog could not determine the AWS region of '" + location + "'", e);
    }
  }

  private static Map<String, String> attributes(TableInfo table) {
    Map<String, String> attributes = new LinkedHashMap<>();
    if (table.getTableType() != null) {
      attributes.put("tableType", table.getTableType().getValue());
    }
    return attributes;
  }

  private static String fullName(TableInfo table) {
    return table.getCatalogName() + "." + table.getSchemaName() + "." + table.getName();
  }

  private static String fullName(VolumeInfo volume) {
    return volume.getCatalogName() + "." + volume.getSchemaName() + "." + volume.getName();
  }

  /**
   * The name now belongs to another asset than the one with {@code expectedId}, which is gone,
   * whether or not the new one could be read or served.
   */
  private static void requireId(Asset asset, String expectedId, String id) {
    if (expectedId != null && !expectedId.equals(id)) {
      throw new AssetNotFoundException(asset);
    }
  }

  /** Shares hold tables and volumes. */
  private static void requireShareableType(Asset asset, String does) {
    if (asset.type() != AssetType.TABLE && asset.type() != AssetType.VOLUME) {
      throw new UnsupportedAssetTypeException(
          "the Unity Catalog connector " + does + " TABLE and VOLUME, not " + asset.type());
    }
  }

  private static void requireShareable(Asset asset, TableInfo table) {
    String refused = unshareable(table);
    if (refused != null) {
      throw new UnsupportedAssetTypeException("'" + asset.fullName() + "' " + refused);
    }
  }

  /** Why the connector can't serve {@code table}, or null when it can. */
  private static String unshareable(TableInfo table) {
    if (table.getStorageLocation() == null || table.getStorageLocation().isBlank()) {
      return "has no storage location";
    }
    DataSourceFormat format = table.getDataSourceFormat();
    if (format != DataSourceFormat.DELTA && format != DataSourceFormat.ICEBERG) {
      return "has unsupported format " + format;
    }
    // OpenSharing reads a catalog-managed Delta table's commits from the catalog, which it does
    // not get from this connector yet.
    if (format == DataSourceFormat.DELTA && isCatalogManaged(table)) {
      return "is a catalog-managed Delta table, which the connector does not support yet";
    }
    return null;
  }

  private static boolean isCatalogManaged(TableInfo table) {
    Map<String, String> properties =
        table.getProperties() == null ? Map.of() : table.getProperties();
    return DeltaPropertyMapper.extractFeaturesFromProperties(properties)
        .contains(TableFeature.CATALOG_MANAGED.specName());
  }

  private static StorageCredentials credentials(
      String location, TemporaryCredentials minted, String region) {
    // The URL path signs requests with these credentials, and OpenSharing's directory path rejects
    // credentials without an expiration, so a bounded expiration is required.
    if (minted.getExpirationTime() == null || minted.getExpirationTime() == 0) {
      throw new CatalogException("Unity Catalog vended credentials without an expiration");
    }
    Instant expiration = Instant.ofEpochMilli(minted.getExpirationTime());
    String url = minted.getUrl();
    String prefix = url != null && location.startsWith(url) ? url : location;
    if (minted.getAwsTempCredentials() != null) {
      AwsCredentials aws = minted.getAwsTempCredentials();
      return storageCredentials(
          prefix,
          CloudProvider.AWS,
          expiration,
          StorageCredentials.ACCESS_KEY_ID,
          aws.getAccessKeyId(),
          StorageCredentials.SECRET_ACCESS_KEY,
          aws.getSecretAccessKey(),
          StorageCredentials.SESSION_TOKEN,
          aws.getSessionToken(),
          StorageCredentials.REGION,
          region);
    }
    if (minted.getAzureUserDelegationSas() != null) {
      AzureUserDelegationSAS azure = minted.getAzureUserDelegationSas();
      return storageCredentials(
          prefix,
          CloudProvider.AZURE,
          expiration,
          StorageCredentials.SAS_TOKEN,
          azure.getSasToken());
    }
    if (minted.getGcpOauthToken() != null) {
      GcpOauthToken gcp = minted.getGcpOauthToken();
      return storageCredentials(
          prefix,
          CloudProvider.GCP,
          expiration,
          StorageCredentials.OAUTH_TOKEN,
          gcp.getOauthToken());
    }
    throw new CatalogException("Unity Catalog returned an unsupported credential");
  }

  private static boolean hasNoCredential(TemporaryCredentials credentials) {
    return credentials.getAwsTempCredentials() == null
        && credentials.getAzureUserDelegationSas() == null
        && credentials.getGcpOauthToken() == null;
  }

  /**
   * Builds the credentials from alternating keys and values, leaving out the values UC left null or
   * blank, such as a missing session token or region, so the credentials carry only what UC vended.
   */
  private static StorageCredentials storageCredentials(
      String prefix, CloudProvider provider, Instant expiration, String... keysAndValues) {
    Map<String, String> values = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      if (keysAndValues[i + 1] != null && !keysAndValues[i + 1].isBlank()) {
        values.put(keysAndValues[i], keysAndValues[i + 1]);
      }
    }
    if (values.isEmpty()) {
      throw new CatalogException("Unity Catalog minted an empty credential");
    }
    return new StorageCredentials(prefix, provider, values, expiration);
  }

  private static RuntimeException mapFailure(
      Asset asset, AuthContext auth, RuntimeException failure) {
    if (failure instanceof CatalogException catalogFailure) {
      return catalogFailure;
    }
    if (failure instanceof BaseException ucFailure) {
      if (ucFailure.getErrorCode() == ErrorCode.NOT_FOUND
          || ucFailure.getErrorCode() == ErrorCode.TABLE_NOT_FOUND
          || ucFailure.getErrorCode() == ErrorCode.CATALOG_NOT_FOUND
          || ucFailure.getErrorCode() == ErrorCode.SCHEMA_NOT_FOUND) {
        return new AssetNotFoundException(asset);
      }
      if (ucFailure.getErrorCode() == ErrorCode.PERMISSION_DENIED
          || ucFailure.getErrorCode() == ErrorCode.UNAUTHENTICATED) {
        return new AssetAccessDeniedException(asset, auth.user());
      }
      return new CatalogException(ucFailure.getMessage(), ucFailure);
    }
    if (failure instanceof IllegalArgumentException invalid) {
      // The caller's table name is checked before this is reached, so this is about UC's own
      // data, such as a stored storage location, and not a bad request.
      return new CatalogException(invalid.getMessage(), invalid);
    }
    return failure;
  }

  private static void qualifiedName(Asset asset) {
    String[] split = asset.fullName().trim().split("\\.", -1);
    if (split.length != 3 || Arrays.stream(split).anyMatch(String::isBlank)) {
      String type = asset.type().name().toLowerCase(Locale.ROOT);
      throw new IllegalArgumentException(
          "'"
              + asset.fullName()
              + "' is not a Unity Catalog "
              + type
              + " name; expected catalog.schema."
              + type);
    }
  }
}
