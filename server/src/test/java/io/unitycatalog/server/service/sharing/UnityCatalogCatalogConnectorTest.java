package io.unitycatalog.server.service.sharing;

import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static io.unitycatalog.server.model.SecurableType.TABLE;
import static io.unitycatalog.server.model.SecurableType.VOLUME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.opensharing.auth.AuthContext;
import io.opensharing.auth.Privilege;
import io.opensharing.auth.UserContext;
import io.opensharing.catalog.Asset;
import io.opensharing.catalog.AssetType;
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
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsCredentials;
import io.unitycatalog.server.model.AzureUserDelegationSAS;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.ExternalLocationSettings;
import io.unitycatalog.server.model.GcpOauthToken;
import io.unitycatalog.server.model.S3CompatibleSettings;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.model.VolumeInfo;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.TableRepository.IcebergTableState;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.VolumeRepository;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.CredentialUse;
import io.unitycatalog.server.service.credential.StorageCredentialVendor;
import io.unitycatalog.server.service.credential.aws.S3BucketRegions;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * How the connector reports UC's failures, which a running server can't easily be made to hit, and
 * what it leaves to UC's own checks.
 */
public class UnityCatalogCatalogConnectorTest {

  private static final String USER_ID = "8c1e5c2a-3b4d-4f5e-9a6b-7c8d9e0f1a2b";
  private static final UUID PRINCIPAL = UUID.fromString(USER_ID);
  private static final Asset ORDERS = new Asset(AssetType.TABLE, "main.sales.orders");
  private static final String ORDERS_LOCATION = "s3://bucket/orders";
  private static final UUID CATALOG_ID = UUID.randomUUID();
  private static final UUID SCHEMA_ID = UUID.randomUUID();
  private static final UUID TABLE_ID = UUID.randomUUID();
  private static final Asset FILES = new Asset(AssetType.VOLUME, "main.sales.files");
  private static final String FILES_LOCATION = "s3://bucket/files";
  private static final UUID VOLUME_ID = UUID.randomUUID();
  private static final String ORDERS_METADATA = ORDERS_LOCATION + "/metadata/v1.metadata.json";
  private static final Instant EXPIRATION = Instant.ofEpochMilli(1_800_000_000_000L);

  private final UserRepository users = mock(UserRepository.class);
  private final TableRepository tables = mock(TableRepository.class);
  private final VolumeRepository volumes = mock(VolumeRepository.class);
  private final MetastoreRepository metastore = mock(MetastoreRepository.class);
  private final KeyMapper keyMapper = mock(KeyMapper.class);
  private final UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
  // Mocked because the real vendor would call cloud STS, SAS and OAuth endpoints.
  private final StorageCredentialVendor vendor = mock(StorageCredentialVendor.class);
  // Mocked because discovery calls S3 HeadBucket, which a unit test must not reach.
  private final S3BucketRegions regions = mock(S3BucketRegions.class);
  // Mocked to read Iceberg metadata from memory rather than from cloud storage.
  private final FileOperations fileOperations = mock(FileOperations.class);
  private final UnityCatalogCatalogConnector connector;

  public UnityCatalogCatalogConnectorTest() {
    Repositories repositories = mock(Repositories.class);
    when(repositories.getUserRepository()).thenReturn(users);
    when(repositories.getTableRepository()).thenReturn(tables);
    when(repositories.getVolumeRepository()).thenReturn(volumes);
    when(repositories.getMetastoreRepository()).thenReturn(metastore);
    when(repositories.getKeyMapper()).thenReturn(keyMapper);
    when(repositories.getStorageCredentialVendor()).thenReturn(vendor);
    when(repositories.getS3BucketRegions()).thenReturn(regions);
    when(repositories.getFileOperations()).thenReturn(fileOperations);
    when(fileOperations.getFileIO(any())).thenAnswer(invocation -> new InMemoryFileIO());
    ServerProperties properties = mock(ServerProperties.class);
    connector = new UnityCatalogCatalogConnector(repositories, authorizer, properties);
  }

  @Test
  public void authorizesAnEnabledUserWithoutTheAdminFlag() {
    when(users.getUser(USER_ID))
        .thenReturn(
            new User().id(USER_ID).email("alice@example.com").state(User.StateEnum.ENABLED));
    for (Privilege privilege : Privilege.values()) {
      UserContext user = connector.authorize(auth(), privilege);
      assertThat(user.userId()).isEqualTo(USER_ID);
      assertThat(user.admin()).isFalse();
    }
  }

  /**
   * Fails when OpenSharing adds a privilege, which the connector refuses until UC's endpoints check
   * it and it is added to {@code CHECKED_BY_UC}.
   */
  @Test
  public void everyPrivilegeOfOpenSharingIsCheckedByUc() {
    assertThat(UnityCatalogCatalogConnector.CHECKED_BY_UC)
        .isEqualTo(EnumSet.allOf(Privilege.class));
  }

  @Test
  public void unknownUserIsRefused() {
    when(users.getUser(USER_ID)).thenThrow(new BaseException(ErrorCode.NOT_FOUND, "not found"));
    assertThatThrownBy(() -> connector.authorize(auth(), null))
        .isInstanceOf(CatalogAuthorizationException.class);
  }

  @Test
  public void failedUserLookupIsCatalogFailure() {
    when(users.getUser(USER_ID)).thenThrow(new BaseException(ErrorCode.INTERNAL, "db is down"));
    assertThatThrownBy(() -> connector.authorize(auth(), null))
        .isExactlyInstanceOf(CatalogException.class)
        .hasCauseInstanceOf(BaseException.class);
  }

  @Test
  public void tableTheUserMayReadResolves() {
    ordersTable(/* maySelect= */ true);
    ResolvedAsset resolved = connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth());
    assertThat(resolved.fullName()).isEqualTo(ORDERS.fullName());
    assertThat(resolved.catalogAssetId()).isEqualTo(TABLE_ID.toString());
    assertThat(resolved.location().storageLocation()).isEqualTo(ORDERS_LOCATION);
  }

  @Test
  public void mixedCaseTableNameIsLowercasedBeforeLookup() {
    ordersTable(/* maySelect= */ true);
    ResolvedAsset resolved =
        connector.resolveAsset(
            new Asset(AssetType.TABLE, "Main.SALES.Orders"), ResolveOptions.DEFAULT, auth());
    assertThat(resolved.fullName()).isEqualTo(ORDERS.fullName());
  }

  @Test
  public void mixedCaseVolumeNameIsLowercasedBeforeLookupAndVending() {
    filesVolume(/* mayRead= */ true);
    ResolvedAsset resolved =
        connector.resolveAsset(
            new Asset(AssetType.VOLUME, "Main.SALES.Files"), ResolveOptions.DEFAULT, auth());
    assertThat(resolved.fullName()).isEqualTo(FILES.fullName());
    vend(awsCredentialsValidFor(EXPIRATION));
    CredentialRequest request =
        new CredentialRequest(
            AssetType.VOLUME,
            "Main.SALES.Files",
            VOLUME_ID.toString(),
            FILES_LOCATION,
            StorageOperation.READ,
            null);
    assertThat(connector.getStorageCredentials(request, auth())).hasSize(1);
  }

  /**
   * A catalog that the schema steps lowercased alone ends in a final sigma (ς). Its full name is
   * lowercased part by part, so it reaches that catalog; lowercased whole, the capital sigma before
   * the dot would become σ.
   */
  @Test
  public void fullNameIsLowercasedPartByPartBeforeLookupAndVending() {
    filesVolume(/* mayRead= */ true);
    VolumeInfo files = volumes.getVolume(FILES.fullName());
    when(volumes.getVolume("ας.sales.files")).thenReturn(files);
    ResolvedAsset resolved =
        connector.resolveAsset(
            new Asset(AssetType.VOLUME, "ΑΣ.Sales.Files"), ResolveOptions.DEFAULT, auth());
    assertThat(resolved.fullName()).isEqualTo(FILES.fullName());
    vend(awsCredentialsValidFor(EXPIRATION));
    CredentialRequest request =
        new CredentialRequest(
            AssetType.VOLUME,
            "ΑΣ.Sales.Files",
            VOLUME_ID.toString(),
            FILES_LOCATION,
            StorageOperation.READ,
            null);
    assertThat(connector.getStorageCredentials(request, auth())).hasSize(1);
  }

  @Test
  public void tableTheUserMayNotReadIsDenied() {
    ordersTable(/* maySelect= */ false);
    assertThatThrownBy(() -> connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()))
        .isInstanceOf(AssetAccessDeniedException.class);
  }

  @Test
  public void authorizationFollowsTheLoadedTableIdNotItsName() {
    ordersTable(/* maySelect= */ false);
    // Simulates a swap after the table was loaded: its name now maps to another table, which the
    // user may read. Authorizing by name would let the request through.
    UUID swapped = UUID.randomUUID();
    when(keyMapper.mapResourceKeys(Map.of(TABLE, ORDERS.fullName())))
        .thenReturn(Map.of(CATALOG, CATALOG_ID, SCHEMA, SCHEMA_ID, TABLE, swapped));
    when(authorizer.authorizeAny(PRINCIPAL, TABLE, swapped, Privileges.OWNER, Privileges.SELECT))
        .thenReturn(true);

    assertThatThrownBy(() -> connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()))
        .isInstanceOf(AssetAccessDeniedException.class);
    assertRefused(read(TABLE_ID.toString(), ORDERS_LOCATION), AssetAccessDeniedException.class);
    verify(keyMapper, never()).mapResourceKeys(Map.of(TABLE, ORDERS.fullName()));
  }

  @Test
  public void malformedTableNameIsBadRequest() {
    assertThatThrownBy(
            () ->
                connector.resolveAsset(
                    new Asset(AssetType.TABLE, "sales.orders"), ResolveOptions.DEFAULT, auth()))
        .isInstanceOf(IllegalArgumentException.class);
    CredentialRequest malformed =
        new CredentialRequest(
            AssetType.TABLE, "sales.orders", null, null, StorageOperation.READ, null);
    assertThatThrownBy(() -> connector.getStorageCredentials(malformed, auth()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @EnumSource(
      value = AssetType.class,
      mode = EnumSource.Mode.EXCLUDE,
      names = {"TABLE", "VOLUME"})
  public void onlyTablesAndVolumesAreShareable(AssetType type) {
    assertThatThrownBy(
            () ->
                connector.resolveAsset(
                    new Asset(type, "main.sales.x"), ResolveOptions.DEFAULT, auth()))
        .isInstanceOf(UnsupportedAssetTypeException.class);
    CredentialRequest request =
        new CredentialRequest(type, "main.sales.x", null, null, StorageOperation.READ, null);
    assertRefused(request, UnsupportedAssetTypeException.class);
  }

  /**
   * Neither resolved nor given credentials, which also keeps a missing location from the vendor.
   */
  @Test
  public void tablesTheConnectorCannotServeAreRefused() {
    ordersTable(/* maySelect= */ true);
    when(tables.getTable(ORDERS.fullName())).thenReturn(orders(null, Map.of()));
    assertThatThrownBy(() -> connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()))
        .isInstanceOf(UnsupportedAssetTypeException.class)
        .hasMessageContaining("no storage location");
    assertRefused(read(TABLE_ID.toString(), null), UnsupportedAssetTypeException.class);

    when(tables.getTable(ORDERS.fullName()))
        .thenReturn(orders(ORDERS_LOCATION, Map.of()).dataSourceFormat(DataSourceFormat.PARQUET));
    assertThatThrownBy(() -> connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()))
        .isInstanceOf(UnsupportedAssetTypeException.class)
        .hasMessageContaining("unsupported format");
    assertRefused(read(TABLE_ID.toString(), ORDERS_LOCATION), UnsupportedAssetTypeException.class);
  }

  @ParameterizedTest
  @EnumSource(
      value = ErrorCode.class,
      names = {"NOT_FOUND", "TABLE_NOT_FOUND", "CATALOG_NOT_FOUND", "SCHEMA_NOT_FOUND"})
  public void missingTableOrParentIsAssetNotFound(ErrorCode errorCode) {
    when(tables.getTable(ORDERS.fullName())).thenThrow(new BaseException(errorCode, "not found"));

    assertThatThrownBy(() -> connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()))
        .isExactlyInstanceOf(AssetNotFoundException.class);
    assertThatThrownBy(
            () ->
                connector.getStorageCredentials(read(TABLE_ID.toString(), ORDERS_LOCATION), auth()))
        .isExactlyInstanceOf(AssetNotFoundException.class);
    verify(vendor, never()).vendCredential(any(), any(), any());
  }

  @Test
  public void icebergTableResolvesWithItsCurrentMetadata() {
    TableMetadata written = icebergOrders(TABLE_ID);
    TableProperties properties =
        (TableProperties)
            connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()).additionalProperties();
    assertThat(properties.dataSourceFormat())
        .isEqualTo(io.opensharing.catalog.DataSourceFormat.ICEBERG);
    assertThat(properties.metadataLocation()).isEqualTo(ORDERS_METADATA);
    assertThat(TableMetadataParser.fromJson(properties.metadata()).uuid())
        .isEqualTo(written.uuid());
    // Credentials come only when asked for.
    assertThat(properties.readCredentials()).isEmpty();
    verify(vendor, never()).vendCredential(any(), any(), any());
  }

  @Test
  public void icebergTableComesWithReadCredentialsWhenAskedFor() {
    icebergOrders(TABLE_ID);
    vend(awsCredentialsValidFor(EXPIRATION));
    TableProperties properties =
        (TableProperties)
            connector
                .resolveAsset(ORDERS, ResolveOptions.WITH_READ_CREDENTIALS, auth())
                .additionalProperties();
    assertThat(properties.readCredentials())
        .singleElement()
        .satisfies(
            credentials -> {
              assertThat(credentials.provider()).isEqualTo(CloudProvider.AWS);
              assertThat(credentials.prefix()).isEqualTo(ORDERS_LOCATION);
            });
    verify(vendor)
        .vendCredential(
            NormalizedURL.from(ORDERS_LOCATION), CredentialContext.READ_ONLY, CredentialUse.CLIENT);
  }

  @Test
  public void icebergMetadataListsOnlyReferencedSnapshotsWhenAllowed() throws IOException {
    icebergOrders(TABLE_ID);
    // Two snapshots, of which only the second is the current one of a branch.
    String twoSnapshots;
    try (InputStream resource =
        getClass().getResourceAsStream("/iceberg.metadata.two-snapshots.json")) {
      twoSnapshots = new String(resource.readAllBytes(), StandardCharsets.UTF_8);
    }
    TableMetadata written =
        TableMetadata.buildFrom(TableMetadataParser.fromJson(twoSnapshots))
            .setLocation(ORDERS_LOCATION)
            .build();
    TableMetadataParser.overwrite(written, new InMemoryFileIO().newOutputFile(ORDERS_METADATA));

    assertThat(resolvedSnapshotIds(ResolveOptions.DEFAULT)).hasSize(2);
    assertThat(resolvedSnapshotIds(new ResolveOptions(false, true)))
        .containsExactly(written.currentSnapshot().snapshotId());
  }

  private List<Long> resolvedSnapshotIds(ResolveOptions options) {
    TableProperties properties =
        (TableProperties) connector.resolveAsset(ORDERS, options, auth()).additionalProperties();
    return TableMetadataParser.fromJson(properties.metadata()).snapshots().stream()
        .map(Snapshot::snapshotId)
        .toList();
  }

  /** What loadCredentials asks for: the same read-only credentials as for a Delta table. */
  @Test
  public void icebergTableCredentialsAreReadOnlyForItsLocation() {
    icebergOrders(TABLE_ID);
    vend(awsCredentialsValidFor(EXPIRATION));
    assertThat(readCredentials(ORDERS_LOCATION).prefix()).isEqualTo(ORDERS_LOCATION);
    verify(vendor)
        .vendCredential(
            NormalizedURL.from(ORDERS_LOCATION), CredentialContext.READ_ONLY, CredentialUse.CLIENT);
  }

  @Test
  public void icebergTableReplacedSinceItWasReadIsAssetNotFound() {
    icebergOrders(UUID.randomUUID());
    assertThatThrownBy(() -> connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()))
        .isExactlyInstanceOf(AssetNotFoundException.class);
  }

  /**
   * Unreadable metadata is left out, so that only reading the table fails: OpenSharing refuses
   * loadTable without it.
   */
  @Test
  public void unreadableIcebergMetadataIsLeftOut() {
    icebergOrders(TABLE_ID);
    for (String metadataLocation :
        Arrays.asList(ORDERS_LOCATION + "/metadata/missing.metadata.json", null)) {
      when(tables.getIcebergTableState("main", "sales", "orders"))
          .thenReturn(
              new IcebergTableState(
                  TABLE_ID, DataSourceFormat.ICEBERG, metadataLocation, ORDERS_LOCATION));
      TableProperties properties =
          (TableProperties)
              connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()).additionalProperties();
      assertThat(properties.dataSourceFormat())
          .isEqualTo(io.opensharing.catalog.DataSourceFormat.ICEBERG);
      assertThat(properties.metadata()).as(metadataLocation).isNull();
    }
  }

  /** Without the metadata, missing or unreadable, loading the table fails, so nothing is vended. */
  @Test
  public void icebergTableWithoutMetadataGetsNoCredentials() {
    icebergOrders(TABLE_ID);
    for (String metadataLocation :
        Arrays.asList(ORDERS_LOCATION + "/metadata/missing.metadata.json", null)) {
      when(tables.getIcebergTableState("main", "sales", "orders"))
          .thenReturn(
              new IcebergTableState(
                  TABLE_ID, DataSourceFormat.ICEBERG, metadataLocation, ORDERS_LOCATION));
      TableProperties properties =
          (TableProperties)
              connector
                  .resolveAsset(ORDERS, ResolveOptions.WITH_READ_CREDENTIALS, auth())
                  .additionalProperties();
      assertThat(properties.metadata()).as(metadataLocation).isNull();
      assertThat(properties.readCredentials()).as(metadataLocation).isEmpty();
    }
    verify(vendor, never()).vendCredential(any(), any(), any());
  }

  /** A Delta table with UniForm metadata is shared as Delta: its Iceberg metadata isn't read. */
  @Test
  public void uniformTableIsSharedAsDelta() {
    ordersTable(
        /* maySelect= */ true,
        ORDERS_LOCATION,
        Map.of("delta.universalFormat.enabledFormats", "iceberg"));
    TableProperties properties =
        (TableProperties)
            connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()).additionalProperties();
    assertThat(properties.dataSourceFormat())
        .isEqualTo(io.opensharing.catalog.DataSourceFormat.DELTA);
    assertThat(properties.metadata()).isNull();
    verify(tables, never()).getIcebergTableState(any(), any(), any());
  }

  @Test
  public void volumeTheUserMayReadResolves() {
    filesVolume(/* mayRead= */ true);
    ResolvedAsset resolved = connector.resolveAsset(FILES, ResolveOptions.DEFAULT, auth());
    assertThat(resolved.type()).isEqualTo(AssetType.VOLUME);
    assertThat(resolved.fullName()).isEqualTo(FILES.fullName());
    assertThat(resolved.catalogAssetId()).isEqualTo(VOLUME_ID.toString());
    assertThat(resolved.location().storageLocation()).isEqualTo(FILES_LOCATION);
    assertThat(resolved.additionalProperties()).isNull();
  }

  @Test
  public void volumeTheUserMayNotReadIsDenied() {
    filesVolume(/* mayRead= */ false);
    assertThatThrownBy(() -> connector.resolveAsset(FILES, ResolveOptions.DEFAULT, auth()))
        .isInstanceOf(AssetAccessDeniedException.class);
    assertRefused(
        readVolume(VOLUME_ID.toString(), FILES_LOCATION), AssetAccessDeniedException.class);
  }

  @ParameterizedTest
  @EnumSource(
      value = ErrorCode.class,
      names = {"NOT_FOUND", "CATALOG_NOT_FOUND", "SCHEMA_NOT_FOUND"})
  public void missingVolumeOrParentIsAssetNotFound(ErrorCode errorCode) {
    when(volumes.getVolume(FILES.fullName())).thenThrow(new BaseException(errorCode, "not found"));
    assertThatThrownBy(() -> connector.resolveAsset(FILES, ResolveOptions.DEFAULT, auth()))
        .isExactlyInstanceOf(AssetNotFoundException.class);
    assertRefused(readVolume(VOLUME_ID.toString(), FILES_LOCATION), AssetNotFoundException.class);
  }

  @Test
  public void volumeCredentialsAreReadOnlyForItsOwnLocation() {
    filesVolume(/* mayRead= */ true);
    vend(awsCredentialsValidFor(EXPIRATION));
    StorageCredentials vended =
        connector
            .getStorageCredentials(readVolume(VOLUME_ID.toString(), FILES_LOCATION), auth())
            .get(0);
    assertThat(vended.provider()).isEqualTo(CloudProvider.AWS);
    assertThat(vended.prefix()).isEqualTo(FILES_LOCATION);
    verify(vendor)
        .vendCredential(
            NormalizedURL.from(FILES_LOCATION), CredentialContext.READ_ONLY, CredentialUse.CLIENT);
  }

  @Test
  public void volumeCredentialsForAStaleIdOrAnotherLocationAreRefused() {
    filesVolume(/* mayRead= */ true);
    assertRefused(
        readVolume(UUID.randomUUID().toString(), FILES_LOCATION), AssetNotFoundException.class);
    assertRefused(
        readVolume(VOLUME_ID.toString(), "s3://bucket/elsewhere"), CatalogException.class);
    // A stale id is missing also when the volume that took the name can't be read.
    filesVolume(/* mayRead= */ false);
    assertRefused(
        readVolume(UUID.randomUUID().toString(), FILES_LOCATION), AssetNotFoundException.class);
  }

  @Test
  public void invalidDataInUnityCatalogIsCatalogFailure() {
    when(tables.getTable(ORDERS.fullName()))
        .thenThrow(new IllegalArgumentException("malformed storage location"));
    assertThatThrownBy(() -> connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()))
        .isExactlyInstanceOf(CatalogException.class)
        .hasCauseInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void catalogManagedDeltaTableIsNotShareable() {
    ordersTable(
        /* maySelect= */ true,
        ORDERS_LOCATION,
        Map.of("delta.feature.catalogManaged", "supported"));
    assertThatThrownBy(() -> connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()))
        .isInstanceOf(UnsupportedAssetTypeException.class)
        .hasMessageContaining("catalog-managed");
    assertRefused(read(TABLE_ID.toString(), ORDERS_LOCATION), UnsupportedAssetTypeException.class);
  }

  @Test
  public void deltaTableWithOtherFeaturesIsShareable() {
    ordersTable(
        /* maySelect= */ true,
        ORDERS_LOCATION,
        Map.of("delta.feature.deletionVectors", "supported"));
    assertThat(connector.resolveAsset(ORDERS, ResolveOptions.DEFAULT, auth()).fullName())
        .isEqualTo(ORDERS.fullName());
  }

  @Test
  public void credentialsAreVendedForReadOnly() {
    CredentialRequest notRead =
        new CredentialRequest(AssetType.TABLE, ORDERS.fullName(), null, null, null, null);
    assertThatThrownBy(() -> connector.getStorageCredentials(notRead, auth()))
        .isExactlyInstanceOf(CatalogException.class)
        .hasMessageContaining("read-only");
  }

  @Test
  public void awsCredentialsCarryTheKeysTokenAndBucketRegion() {
    ordersTable(/* maySelect= */ true, ORDERS_LOCATION);
    // The shared lookup answers a configured region first; S3BucketRegionsTest covers that.
    when(regions.getAwsRegion("bucket")).thenReturn("us-west-2");
    vend(
        new TemporaryCredentials()
            .awsTempCredentials(
                new AwsCredentials()
                    .accessKeyId("AKIA123")
                    .secretAccessKey("secret")
                    .sessionToken("token"))
            .expirationTime(EXPIRATION.toEpochMilli()));

    StorageCredentials vended = readCredentials(ORDERS_LOCATION);

    assertThat(vended.provider()).isEqualTo(CloudProvider.AWS);
    assertThat(vended.prefix()).isEqualTo(ORDERS_LOCATION);
    assertThat(vended.credentials())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                StorageCredentials.ACCESS_KEY_ID, "AKIA123",
                StorageCredentials.SECRET_ACCESS_KEY, "secret",
                StorageCredentials.SESSION_TOKEN, "token",
                StorageCredentials.REGION, "us-west-2"));
    assertThat(vended.expiration()).isEqualTo(EXPIRATION);
  }

  @Test
  public void awsCredentialsWithoutSessionTokenOmitIt() {
    ordersTable(/* maySelect= */ true, ORDERS_LOCATION);
    vend(
        new TemporaryCredentials()
            .awsTempCredentials(
                new AwsCredentials().accessKeyId("AKIA123").secretAccessKey("secret"))
            .expirationTime(EXPIRATION.toEpochMilli()));

    StorageCredentials vended = readCredentials(ORDERS_LOCATION);

    assertThat(vended.credentials())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                StorageCredentials.ACCESS_KEY_ID, "AKIA123",
                StorageCredentials.SECRET_ACCESS_KEY, "secret",
                StorageCredentials.REGION, "us-east-1"));
    assertThat(vended.expiration()).isEqualTo(EXPIRATION);
  }

  @Test
  public void failedRegionDiscoveryIsCatalogFailure() {
    ordersTable(/* maySelect= */ true, ORDERS_LOCATION);
    when(regions.getAwsRegion("bucket"))
        .thenThrow(new BaseException(ErrorCode.FAILED_PRECONDITION, "no such bucket"));
    vend(awsCredentialsValidFor(EXPIRATION));

    // Credentials without a region cannot be used, so none is returned.
    assertThatThrownBy(() -> readCredentials(ORDERS_LOCATION))
        .isExactlyInstanceOf(CatalogException.class)
        .hasMessageContaining("region")
        .hasCauseInstanceOf(BaseException.class);
  }

  private static TemporaryCredentials awsCredentialsValidFor(Instant expiration) {
    return new TemporaryCredentials()
        .awsTempCredentials(new AwsCredentials().accessKeyId("AKIA123").secretAccessKey("secret"))
        .expirationTime(expiration.toEpochMilli());
  }

  @Test
  public void credentialsWithoutAnExpirationAreRefused() {
    ordersTable(/* maySelect= */ true, ORDERS_LOCATION);
    vend(
        new TemporaryCredentials()
            .awsTempCredentials(
                new AwsCredentials().accessKeyId("AKIA123").secretAccessKey("secret")));
    assertThatThrownBy(() -> readCredentials(ORDERS_LOCATION))
        .isExactlyInstanceOf(CatalogException.class)
        .hasMessageContaining("expiration");

    vend(
        new TemporaryCredentials()
            .awsTempCredentials(
                new AwsCredentials().accessKeyId("AKIA123").secretAccessKey("secret"))
            .expirationTime(0L));
    assertThatThrownBy(() -> readCredentials(ORDERS_LOCATION))
        .isExactlyInstanceOf(CatalogException.class)
        .hasMessageContaining("expiration");
  }

  /** An STS session, with the endpoint, region and path style of the external location. */
  @Test
  public void s3CompatibleSessionsCarryTheLocationSettings() {
    ordersTable(/* maySelect= */ true, ORDERS_LOCATION);
    vend(s3CompatibleSession(s3CompatibleSettings("eu-central-1")));
    assertThat(readCredentials(ORDERS_LOCATION).credentials())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                StorageCredentials.ACCESS_KEY_ID, "AKIA123",
                StorageCredentials.SECRET_ACCESS_KEY, "secret",
                StorageCredentials.SESSION_TOKEN, "token",
                StorageCredentials.REGION, "eu-central-1",
                StorageCredentials.ENDPOINT, "https://storage.example.com",
                StorageCredentials.PATH_STYLE_ACCESS, "true"));
    // The region is the one UC reports with the vend, not one looked up from AWS.
    verify(regions, never()).getAwsRegion(any());
    // OpenSharing hands them to a recipient as an S3-compatible store's.
    io.opensharing.asset.table.TemporaryCredentials.AwsTempCredentials sent =
        io.opensharing.asset.table.TemporaryCredentials.mint(
                connector, read(TABLE_ID.toString(), ORDERS_LOCATION), auth())
            .awsTempCredentials();
    assertThat(sent.s3Endpoint()).isEqualTo("https://storage.example.com");
    assertThat(sent.s3Region()).isEqualTo("eu-central-1");
    assertThat(sent.s3PathStyleAccess()).isTrue();
  }

  /** UC reports a region with each vend; a vend without one gets UC's default. */
  @Test
  public void s3CompatibleStorageWithoutARegionGetsTheDefaultOne() {
    ordersTable(/* maySelect= */ true, ORDERS_LOCATION);
    vend(s3CompatibleSession(s3CompatibleSettings(null)));
    assertThat(readCredentials(ORDERS_LOCATION).credentials())
        .containsEntry(StorageCredentials.REGION, S3BucketRegions.DEFAULT_S3_COMPATIBLE_REGION);
  }

  /**
   * A credential without a role vends its key pair, which never expires whatever lifetime it comes
   * with, and in endpoint-only mode only the location's settings: neither reaches a recipient.
   */
  @Test
  public void s3CompatibleKeyPairsAndSettingsWithoutKeysAreRefused() {
    ordersTable(/* maySelect= */ true, ORDERS_LOCATION);
    vend(
        new TemporaryCredentials()
            .awsTempCredentials(
                new AwsCredentials().accessKeyId("AKIA123").secretAccessKey("secret"))
            .externalLocationSettings(s3CompatibleSettings("eu-central-1"))
            .expirationTime(EXPIRATION.toEpochMilli()));
    assertThatThrownBy(() -> readCredentials(ORDERS_LOCATION))
        .isExactlyInstanceOf(CatalogException.class)
        .hasMessageContaining("key pair");

    vend(
        new TemporaryCredentials()
            .externalLocationSettings(s3CompatibleSettings("eu-central-1"))
            .expirationTime(EXPIRATION.toEpochMilli()));
    assertThatThrownBy(() -> readCredentials(ORDERS_LOCATION))
        .isExactlyInstanceOf(CatalogException.class)
        .hasMessageContaining("vended no credentials");
  }

  private static TemporaryCredentials s3CompatibleSession(ExternalLocationSettings settings) {
    return new TemporaryCredentials()
        .awsTempCredentials(
            new AwsCredentials()
                .accessKeyId("AKIA123")
                .secretAccessKey("secret")
                .sessionToken("token"))
        .externalLocationSettings(settings)
        .expirationTime(EXPIRATION.toEpochMilli());
  }

  /** Settings of a kind added after this connector are refused too. */
  @Test
  public void credentialsWithEmptyLocationSettingsAreRefused() {
    ordersTable(/* maySelect= */ true, ORDERS_LOCATION);
    vend(
        new TemporaryCredentials()
            .awsTempCredentials(
                new AwsCredentials().accessKeyId("AKIA123").secretAccessKey("secret"))
            .externalLocationSettings(new ExternalLocationSettings())
            .expirationTime(EXPIRATION.toEpochMilli()));
    assertThatThrownBy(() -> readCredentials(ORDERS_LOCATION))
        .isExactlyInstanceOf(CatalogException.class)
        .hasMessageContaining("does not support the storage");
  }

  private static ExternalLocationSettings s3CompatibleSettings(String region) {
    return new ExternalLocationSettings()
        .s3Compatible(
            new S3CompatibleSettings()
                .endpoint("https://storage.example.com")
                .region(region)
                .pathStyleAccess(true));
  }

  @Test
  public void azureCredentialsCarryTheSasToken() {
    String location = "abfss://container@acct.dfs.core.windows.net/orders";
    ordersTable(/* maySelect= */ true, location);
    vend(
        new TemporaryCredentials()
            .azureUserDelegationSas(new AzureUserDelegationSAS().sasToken("sv=2024&sig=abc"))
            .expirationTime(EXPIRATION.toEpochMilli()));

    StorageCredentials vended = readCredentials(location);

    assertThat(vended.provider()).isEqualTo(CloudProvider.AZURE);
    assertThat(vended.prefix()).isEqualTo(location);
    assertThat(vended.credentials())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(StorageCredentials.SAS_TOKEN, "sv=2024&sig=abc"));
    assertThat(vended.expiration()).isEqualTo(EXPIRATION);
  }

  @Test
  public void gcpCredentialsCarryTheOauthToken() {
    String location = "gs://bucket/orders";
    ordersTable(/* maySelect= */ true, location);
    vend(
        new TemporaryCredentials()
            .gcpOauthToken(new GcpOauthToken().oauthToken("ya29.token"))
            .expirationTime(EXPIRATION.toEpochMilli()));

    StorageCredentials vended = readCredentials(location);

    assertThat(vended.provider()).isEqualTo(CloudProvider.GCP);
    assertThat(vended.prefix()).isEqualTo(location);
    assertThat(vended.credentials())
        .containsExactlyInAnyOrderEntriesOf(Map.of(StorageCredentials.OAUTH_TOKEN, "ya29.token"));
    assertThat(vended.expiration()).isEqualTo(EXPIRATION);
  }

  @Test
  public void credentialsWithOnlyBlankValuesAreCatalogFailure() {
    String location = "gs://bucket/orders";
    ordersTable(/* maySelect= */ true, location);
    vend(
        new TemporaryCredentials()
            .gcpOauthToken(new GcpOauthToken().oauthToken(" "))
            .expirationTime(EXPIRATION.toEpochMilli()));
    assertThatThrownBy(() -> readCredentials(location))
        .isExactlyInstanceOf(CatalogException.class)
        .hasMessageContaining("empty credential");

    vend(new TemporaryCredentials().expirationTime(EXPIRATION.toEpochMilli()));
    assertThatThrownBy(() -> readCredentials(location))
        .isExactlyInstanceOf(CatalogException.class)
        .hasMessageContaining("vended no credentials");
  }

  /** Local files need no credentials, so nothing vended is not a failure there. */
  @Test
  public void localTableGetsNoCredentials() {
    String location = "file:///tmp/orders";
    ordersTable(/* maySelect= */ true, location);
    vend(new TemporaryCredentials().expirationTime(EXPIRATION.toEpochMilli()));
    assertThat(connector.getStorageCredentials(read(TABLE_ID.toString(), location), auth()))
        .isEmpty();
  }

  @Test
  public void credentialsForADeniedUserAreRefused() {
    ordersTable(/* maySelect= */ true);
    when(authorizer.authorizeAny(
            PRINCIPAL, CATALOG, CATALOG_ID, Privileges.OWNER, Privileges.USE_CATALOG))
        .thenReturn(false);
    assertRefused(read(TABLE_ID.toString(), ORDERS_LOCATION), AssetAccessDeniedException.class);
  }

  @Test
  public void credentialsWithoutSchemaUsageAreRefused() {
    ordersTable(/* maySelect= */ true);
    when(authorizer.authorizeAny(
            PRINCIPAL, SCHEMA, SCHEMA_ID, Privileges.OWNER, Privileges.USE_SCHEMA))
        .thenReturn(false);
    assertRefused(read(TABLE_ID.toString(), ORDERS_LOCATION), AssetAccessDeniedException.class);
  }

  @Test
  public void credentialsForAWrongPrivilegeAreRefused() {
    // MODIFY on the table is not what reading its data needs, which is SELECT.
    ordersTable(/* maySelect= */ false);
    when(authorizer.authorizeAny(PRINCIPAL, TABLE, TABLE_ID, Privileges.OWNER, Privileges.MODIFY))
        .thenReturn(true);
    assertRefused(read(TABLE_ID.toString(), ORDERS_LOCATION), AssetAccessDeniedException.class);
  }

  @Test
  public void credentialsForADisabledUserAreRefused() {
    ordersTable(/* maySelect= */ true);
    when(users.getUser(USER_ID))
        .thenReturn(
            new User().id(USER_ID).email("alice@example.com").state(User.StateEnum.DISABLED));
    assertRefused(read(TABLE_ID.toString(), ORDERS_LOCATION), AssetAccessDeniedException.class);
  }

  @Test
  public void credentialsForADeletedUserAreRefused() {
    ordersTable(/* maySelect= */ true);
    when(users.getUser(USER_ID)).thenThrow(new BaseException(ErrorCode.NOT_FOUND, "not found"));
    assertRefused(read(TABLE_ID.toString(), ORDERS_LOCATION), AssetAccessDeniedException.class);
  }

  @Test
  public void credentialsForAStaleTableIdAreRefused() {
    ordersTable(/* maySelect= */ true);
    assertRefused(
        read(UUID.randomUUID().toString(), ORDERS_LOCATION), AssetNotFoundException.class);
    // Also when the table that took the name is one the connector can't serve.
    when(tables.getTable(ORDERS.fullName()))
        .thenReturn(orders(ORDERS_LOCATION, Map.of()).dataSourceFormat(DataSourceFormat.PARQUET));
    assertRefused(
        read(UUID.randomUUID().toString(), ORDERS_LOCATION), AssetNotFoundException.class);
  }

  @Test
  public void credentialsForAMismatchingLocationAreRefused() {
    ordersTable(/* maySelect= */ true);
    assertRefused(read(TABLE_ID.toString(), "s3://bucket/elsewhere"), CatalogException.class);
  }

  private void vend(TemporaryCredentials minted) {
    when(vendor.vendCredential(
            any(NormalizedURL.class), eq(CredentialContext.READ_ONLY), eq(CredentialUse.CLIENT)))
        .thenReturn(minted);
  }

  private StorageCredentials readCredentials(String location) {
    return connector.getStorageCredentials(read(TABLE_ID.toString(), location), auth()).get(0);
  }

  private static CredentialRequest read(String catalogAssetId, String location) {
    return new CredentialRequest(
        AssetType.TABLE, ORDERS.fullName(), catalogAssetId, location, StorageOperation.READ, null);
  }

  /** A refused request must not reach the credential vendor, so no credential is minted. */
  private void assertRefused(CredentialRequest request, Class<? extends Throwable> failure) {
    assertThatThrownBy(() -> connector.getStorageCredentials(request, auth()))
        .isInstanceOf(failure);
    verify(vendor, never()).vendCredential(any(), any(), any());
  }

  private static CredentialRequest readVolume(String catalogAssetId, String location) {
    return new CredentialRequest(
        AssetType.VOLUME, FILES.fullName(), catalogAssetId, location, StorageOperation.READ, null);
  }

  /**
   * Orders as an Iceberg table the user may read, whose current metadata UC records as {@code
   * ORDERS_METADATA} for the table with id {@code stateId}.
   */
  private TableMetadata icebergOrders(UUID stateId) {
    ordersTable(/* maySelect= */ true);
    when(tables.getTable(ORDERS.fullName()))
        .thenReturn(orders(ORDERS_LOCATION, Map.of()).dataSourceFormat(DataSourceFormat.ICEBERG));
    when(tables.getIcebergTableState("main", "sales", "orders"))
        .thenReturn(
            new IcebergTableState(
                stateId, DataSourceFormat.ICEBERG, ORDERS_METADATA, ORDERS_LOCATION));
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            ORDERS_LOCATION,
            Map.of());
    TableMetadataParser.overwrite(metadata, new InMemoryFileIO().newOutputFile(ORDERS_METADATA));
    return metadata;
  }

  /** Files is a volume in a catalog and schema the user may use. */
  private void filesVolume(boolean mayRead) {
    when(users.getUser(USER_ID))
        .thenReturn(
            new User().id(USER_ID).email("alice@example.com").state(User.StateEnum.ENABLED));
    when(volumes.getVolume(FILES.fullName()))
        .thenReturn(
            new VolumeInfo()
                .volumeId(VOLUME_ID.toString())
                .catalogName("main")
                .schemaName("sales")
                .name("files")
                .storageLocation(FILES_LOCATION));
    when(keyMapper.mapResourceKeys(Map.of(VOLUME, VOLUME_ID.toString())))
        .thenReturn(Map.of(CATALOG, CATALOG_ID, SCHEMA, SCHEMA_ID, VOLUME, VOLUME_ID));
    when(metastore.getMetastoreId()).thenReturn(UUID.randomUUID());
    when(regions.getAwsRegion("bucket")).thenReturn("us-east-1");
    // The exact privileges of VEND_VOLUME_CREDENTIAL for a READ_VOLUME, so a weakened check fails
    // here.
    when(authorizer.authorizeAny(
            PRINCIPAL, CATALOG, CATALOG_ID, Privileges.OWNER, Privileges.USE_CATALOG))
        .thenReturn(true);
    when(authorizer.authorizeAny(
            PRINCIPAL, SCHEMA, SCHEMA_ID, Privileges.OWNER, Privileges.USE_SCHEMA))
        .thenReturn(true);
    when(authorizer.authorizeAny(
            PRINCIPAL, VOLUME, VOLUME_ID, Privileges.OWNER, Privileges.READ_VOLUME))
        .thenReturn(mayRead);
  }

  /** Orders is a Delta table in a catalog and schema the user may use. */
  private void ordersTable(boolean maySelect) {
    ordersTable(maySelect, ORDERS_LOCATION, Map.of());
  }

  private void ordersTable(boolean maySelect, String storageLocation) {
    ordersTable(maySelect, storageLocation, Map.of());
  }

  private void ordersTable(
      boolean maySelect, String storageLocation, Map<String, String> properties) {
    when(users.getUser(USER_ID))
        .thenReturn(
            new User().id(USER_ID).email("alice@example.com").state(User.StateEnum.ENABLED));
    when(tables.getTable(ORDERS.fullName())).thenReturn(orders(storageLocation, properties));
    when(keyMapper.mapResourceKeys(Map.of(TABLE, TABLE_ID.toString())))
        .thenReturn(Map.of(CATALOG, CATALOG_ID, SCHEMA, SCHEMA_ID, TABLE, TABLE_ID));
    when(metastore.getMetastoreId()).thenReturn(UUID.randomUUID());
    // Buckets without a configured region are discovered; the discovery tests override this.
    when(regions.getAwsRegion("bucket")).thenReturn("us-east-1");
    // The exact privileges of VEND_TABLE_CREDENTIAL for a READ, so a weakened check fails here.
    when(authorizer.authorizeAny(
            PRINCIPAL, CATALOG, CATALOG_ID, Privileges.OWNER, Privileges.USE_CATALOG))
        .thenReturn(true);
    when(authorizer.authorizeAny(
            PRINCIPAL, SCHEMA, SCHEMA_ID, Privileges.OWNER, Privileges.USE_SCHEMA))
        .thenReturn(true);
    when(authorizer.authorizeAny(PRINCIPAL, TABLE, TABLE_ID, Privileges.OWNER, Privileges.SELECT))
        .thenReturn(maySelect);
  }

  private static TableInfo orders(String storageLocation, Map<String, String> properties) {
    return new TableInfo()
        .tableId(TABLE_ID.toString())
        .catalogName("main")
        .schemaName("sales")
        .name("orders")
        .dataSourceFormat(DataSourceFormat.DELTA)
        .storageLocation(storageLocation)
        .properties(properties);
  }

  private static AuthContext auth() {
    return AuthContext.of(UserContext.fromUserIdAndName(USER_ID, null));
  }
}
