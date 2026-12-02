package io.unitycatalog.server.service;

import static io.unitycatalog.server.service.credential.CredentialContext.READ_ONLY;
import static io.unitycatalog.server.service.credential.CredentialContext.READ_WRITE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.KeyMapper;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.persist.CatalogRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.SchemaRepository;
import io.unitycatalog.server.persist.StagingTableRepository;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.RegistrationStorage;
import io.unitycatalog.server.service.iceberg.MetadataService;
import io.unitycatalog.server.service.iceberg.TableConfigService;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.types.Types;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

public class IcebergRestCatalogServiceTest {

  private static final String TABLE_LOCATION = "s3://bucket/table";

  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  private final UnityCatalogAuthorizer authorizer = mock();
  private final Repositories repositories = mock();
  private final KeyMapper keyMapper = mock();
  private final UserRepository userRepository = mock();
  private final ServerProperties serverProperties = mock();
  private final TableRepository tableRepository = mock();
  private final SchemaRepository schemaRepository = mock();
  private final TableConfigService tableConfigService = mock();
  private final MetadataService metadataService = mock();
  private IcebergRestCatalogService service;

  @BeforeEach
  public void setUp() {
    when(repositories.getUserRepository()).thenReturn(userRepository);
    when(repositories.getKeyMapper()).thenReturn(keyMapper);
    when(repositories.getCatalogRepository()).thenReturn(mock(CatalogRepository.class));
    when(repositories.getSchemaRepository()).thenReturn(schemaRepository);
    when(repositories.getStagingTableRepository()).thenReturn(mock(StagingTableRepository.class));
    when(repositories.getTableRepository()).thenReturn(tableRepository);
    when(repositories.getSessionFactory()).thenReturn(mock(SessionFactory.class));
    service =
        new IcebergRestCatalogService(
            authorizer, tableConfigService, metadataService, repositories, serverProperties);
  }

  @Test
  public void registrationChecksStoragePrivilegesBeforeReadingMetadata() {
    when(serverProperties.isAuthorizationEnabled()).thenReturn(true);
    when(userRepository.findPrincipalId()).thenReturn(UUID.randomUUID());
    when(authorizer.authorizeAny(any(), eq(SecurableType.CATALOG), any(), any(Privileges[].class)))
        .thenReturn(true);
    when(authorizer.authorize(any(), eq(SecurableType.SCHEMA), any(), eq(Privileges.OWNER)))
        .thenReturn(true);
    when(tableRepository.getTable("cat.ns.t"))
        .thenThrow(new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found"));
    when(tableRepository.getIcebergRegistrationStorage(any(), any(), any()))
        .thenReturn(
            new RegistrationStorage(
                NormalizedURL.from(TABLE_LOCATION),
                UUID.randomUUID(),
                UUID.randomUUID(),
                Optional.of(UUID.randomUUID()),
                Optional.empty()));
    assertThatThrownBy(
            () ->
                service.registerTable(
                    "cat",
                    "ns",
                    ImmutableRegisterTableRequest.builder()
                        .name("t")
                        .metadataLocation(TABLE_LOCATION + "/metadata/v1.metadata.json")
                        .build()))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("Access denied");
    verifyNoInteractions(metadataService, tableConfigService);
    verify(tableRepository, never()).registerTableForIceberg(any(), any(), any());
  }

  @Test
  public void registrationRejectsCapturedNamespaceBeforeReadingMetadata() {
    UUID schemaId = UUID.randomUUID();
    when(serverProperties.isAuthorizationEnabled()).thenReturn(true);
    when(userRepository.findPrincipalId()).thenReturn(UUID.randomUUID());
    when(authorizer.authorizeAny(any(), eq(SecurableType.CATALOG), any(), any(Privileges[].class)))
        .thenReturn(true);
    when(tableRepository.getTable("cat.ns.t"))
        .thenThrow(new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found"));
    when(tableRepository.getIcebergRegistrationStorage(any(), any(), any()))
        .thenReturn(
            new RegistrationStorage(
                NormalizedURL.from(TABLE_LOCATION),
                UUID.randomUUID(),
                schemaId,
                Optional.empty(),
                Optional.empty()));

    assertThatThrownBy(
            () ->
                service.registerTable(
                    "cat",
                    "ns",
                    ImmutableRegisterTableRequest.builder()
                        .name("t")
                        .metadataLocation(TABLE_LOCATION + "/metadata/v1.metadata.json")
                        .build()))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED);
              assertThat(e).hasMessage("Access denied.");
            });
    verify(authorizer)
        .authorize(any(), eq(SecurableType.SCHEMA), eq(schemaId), eq(Privileges.OWNER));
    verifyNoInteractions(metadataService, tableConfigService);
    verify(tableRepository, never()).getRegistrationLocationCredential(any());
    verify(tableRepository, never()).registerTableForIceberg(any(), any(), any());
  }

  @Test
  public void registrationLoadsPersistedAuthorizationWithoutLookingUpNamespaceAfterCommit() {
    UUID tableId = UUID.randomUUID();
    UUID schemaId = UUID.randomUUID();
    when(tableRepository.getTable("cat.ns.t"))
        .thenThrow(new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found"));
    when(tableRepository.getIcebergRegistrationStorage(any(), any(), any()))
        .thenReturn(
            new RegistrationStorage(
                NormalizedURL.from(TABLE_LOCATION),
                UUID.randomUUID(),
                schemaId,
                Optional.empty(),
                Optional.empty()));
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, Map.of());
    when(metadataService.readRegistrationMetadata(any(), any(), any(), any())).thenReturn(metadata);
    when(tableRepository.getRegistrationLocationCredential(any())).thenReturn(Optional.empty());
    when(tableConfigService.getTableConfig(any(), any(), any(), any())).thenReturn(Map.of());
    when(tableRepository.registerTableForIceberg(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              when(schemaRepository.getSchemaIdOrThrow("cat", "ns"))
                  .thenThrow(new BaseException(ErrorCode.SCHEMA_NOT_FOUND, "Schema was renamed"));
              return new TableInfo().tableId(tableId.toString());
            });

    assertThat(
            service
                .registerTable(
                    "cat",
                    "ns",
                    ImmutableRegisterTableRequest.builder()
                        .name("t")
                        .metadataLocation(TABLE_LOCATION + "/metadata/v1.metadata.json")
                        .build())
                .tableMetadata()
                .uuid())
        .isEqualTo(metadata.uuid());
    verify(schemaRepository).getSchemaIdOrThrow("cat", "ns");
    verify(authorizer).loadOwner(tableId);
    verify(authorizer, never()).addHierarchyChild(any(), any());
  }

  @Test
  public void registrationRejectsDisabledManagedTablesBeforeReadingMetadata() {
    doThrow(new BaseException(ErrorCode.INVALID_ARGUMENT, "Managed tables are disabled"))
        .when(serverProperties)
        .checkManagedTableEnabled();
    assertThatThrownBy(
            () ->
                service.registerTable(
                    "cat",
                    "ns",
                    ImmutableRegisterTableRequest.builder()
                        .name("t")
                        .metadataLocation(TABLE_LOCATION + "/metadata/v1.metadata.json")
                        .build()))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("Managed tables are disabled");
    verifyNoInteractions(metadataService, tableRepository, tableConfigService);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "metadata/./v1.metadata.json",
        "metadata/old/../v1.metadata.json",
        "metadata//v1.metadata.json",
        "metadata/v1.metadata.json?version=1",
        "metadata/v1.metadata.json#fragment"
      })
  public void registrationRejectsNoncanonicalMetadataPointersBeforeReading(String suffix) {
    when(tableRepository.getTable("cat.ns.t"))
        .thenThrow(new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found"));
    assertThatThrownBy(
            () ->
                service.registerTable(
                    "cat",
                    "ns",
                    ImmutableRegisterTableRequest.builder()
                        .name("t")
                        .metadataLocation(TABLE_LOCATION + "/" + suffix)
                        .build()))
        .isInstanceOfSatisfying(
            BaseException.class,
            failure -> {
              assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
              assertThat(failure)
                  .hasMessageContaining(
                      suffix.contains("?") || suffix.contains("#")
                          ? "must not contain a query or a fragment"
                          : "canonical cloud object path");
            });
    verifyNoInteractions(metadataService, tableConfigService);
    verify(tableRepository, never()).getIcebergRegistrationStorage(any(), any(), any());
    verify(tableRepository, never()).registerTableForIceberg(any(), any(), any());
  }

  @Test
  public void unregisterClearsTablePermissionsAndHierarchyWithoutVendingCredentials() {
    UUID id = UUID.randomUUID();
    UUID schemaId = UUID.randomUUID();
    String metadataLocation = TABLE_LOCATION + "/metadata/00000.json";
    TableInfoDAO table =
        TableInfoDAO.builder()
            .id(id)
            .schemaId(schemaId)
            .url(TABLE_LOCATION)
            .icebergMetadataLocation(metadataLocation)
            .build();
    TableMetadata metadata =
        TableMetadata.buildFrom(
                TableMetadata.newTableMetadata(
                    SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, Map.of()))
            .discardChanges()
            .withMetadataLocation(metadataLocation)
            .build();
    when(tableRepository.getManagedIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                id, DataSourceFormat.ICEBERG, metadataLocation, TABLE_LOCATION));
    when(tableRepository.unregisterManagedIcebergTable("cat", "ns", "tbl", id, metadataLocation))
        .thenReturn(table);
    when(metadataService.readTableMetadata(
            NormalizedURL.from(metadataLocation), NormalizedURL.from(TABLE_LOCATION)))
        .thenReturn(metadata);

    assertThat(service.unregisterTable("cat", "ns", "tbl").metadataLocation())
        .isEqualTo(metadataLocation);

    verify(authorizer).clearAuthorizationsForResource(id);
    verify(authorizer).removeHierarchyChild(schemaId, id);
    verifyNoInteractions(tableConfigService);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void unregisterPreservesPermissionsOnFailure(boolean metadataReadFails) {
    UUID id = UUID.randomUUID();
    String metadataLocation = TABLE_LOCATION + "/metadata/00000.json";
    when(tableRepository.getManagedIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                id, DataSourceFormat.ICEBERG, metadataLocation, TABLE_LOCATION));
    RuntimeException failure =
        metadataReadFails
            ? new IllegalStateException("Could not read metadata")
            : new BaseException(ErrorCode.UNAVAILABLE, "Table changed while reading metadata");
    if (metadataReadFails) {
      when(metadataService.readTableMetadata(any(), any())).thenThrow(failure);
    } else {
      when(tableRepository.unregisterManagedIcebergTable("cat", "ns", "tbl", id, metadataLocation))
          .thenThrow(failure);
    }

    assertThatThrownBy(() -> service.unregisterTable("cat", "ns", "tbl")).isSameAs(failure);

    verify(authorizer, never()).clearAuthorizationsForResource(any());
    verify(authorizer, never()).removeHierarchyChild(any(), any());
    verifyNoInteractions(tableConfigService);
    if (metadataReadFails) {
      verify(tableRepository, never())
          .unregisterManagedIcebergTable(any(), any(), any(), any(), any());
    }
  }

  @Test
  public void nativeIcebergLoadFallsBackToReadOnlyWithoutWriteAccess() {
    UUID principalId = UUID.randomUUID();
    UUID tableId = UUID.randomUUID();
    when(userRepository.findPrincipalId()).thenReturn(principalId);
    when(authorizer.authorize(principalId, SecurableType.TABLE, tableId, Privileges.OWNER))
        .thenReturn(false);
    when(authorizer.authorizeAll(
            principalId, SecurableType.TABLE, tableId, Privileges.SELECT, Privileges.MODIFY))
        .thenReturn(false);

    assertThat(
            service.getLoadCredentialPrivileges(
                new TableRepository.IcebergTableState(
                    tableId,
                    DataSourceFormat.ICEBERG,
                    "s3://bucket/table/metadata.json",
                    "s3://bucket/table")))
        .isEqualTo(READ_ONLY);
  }

  @Test
  public void nativeIcebergLoadUsesReadWriteWithOwnerAccess() {
    UUID principalId = UUID.randomUUID();
    UUID tableId = UUID.randomUUID();
    when(userRepository.findPrincipalId()).thenReturn(principalId);
    when(authorizer.authorize(principalId, SecurableType.TABLE, tableId, Privileges.OWNER))
        .thenReturn(true);

    assertThat(
            service.getLoadCredentialPrivileges(
                new TableRepository.IcebergTableState(
                    tableId,
                    DataSourceFormat.ICEBERG,
                    "s3://bucket/table/metadata.json",
                    "s3://bucket/table")))
        .isEqualTo(READ_WRITE);
  }

  @Test
  public void uniformLoadAlwaysUsesReadOnlyCredentials() {
    assertThat(
            service.getLoadCredentialPrivileges(
                new TableRepository.IcebergTableState(
                    UUID.randomUUID(),
                    DataSourceFormat.DELTA,
                    "s3://bucket/table/metadata.json",
                    "s3://bucket/table")))
        .isEqualTo(READ_ONLY);
  }

  @Test
  public void configAdvertisesWritesOnlyWhenIcebergTableWritesAreEnabled() {
    when(serverProperties.isIcebergTableEnabled()).thenReturn(false);
    ConfigResponse readOnly = service.config(java.util.Optional.of("catalog"));
    assertThat(readOnly.endpoints()).doesNotContain(Endpoint.V1_CREATE_TABLE);
    assertThat(readOnly.endpoints()).doesNotContain(Endpoint.V1_UPDATE_TABLE);

    when(serverProperties.isIcebergTableEnabled()).thenReturn(true);
    ConfigResponse writable = service.config(java.util.Optional.of("catalog"));
    assertThat(writable.endpoints()).contains(Endpoint.V1_CREATE_TABLE, Endpoint.V1_UPDATE_TABLE);
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  public void configAdvertisesRegistrationOnlyWhenBothFlagsAreEnabled(
      boolean icebergEnabled, boolean managedEnabled) {
    when(serverProperties.isIcebergTableEnabled()).thenReturn(icebergEnabled);
    when(serverProperties.isManagedTableEnabled()).thenReturn(managedEnabled);
    assertThat(
            service.config(Optional.of("catalog")).endpoints().contains(Endpoint.V1_REGISTER_TABLE))
        .isEqualTo(icebergEnabled && managedEnabled);
  }

  @Test
  public void configAdvertisesLoadCredentials() {
    // A client only looks for a refresh endpoint if the catalog says it serves this one.
    when(serverProperties.isIcebergTableEnabled()).thenReturn(false);
    assertThat(service.config(java.util.Optional.of("catalog")).endpoints())
        .contains(Endpoint.V1_TABLE_CREDENTIALS);
  }

  @Test
  public void loadCredentialsVendsWithTheSamePrivilegesAsLoadTable() {
    UUID principalId = UUID.randomUUID();
    UUID tableId = UUID.randomUUID();
    when(userRepository.findPrincipalId()).thenReturn(principalId);
    when(authorizer.authorize(principalId, SecurableType.TABLE, tableId, Privileges.OWNER))
        .thenReturn(true);
    when(tableRepository.getIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                tableId,
                DataSourceFormat.ICEBERG,
                "s3://bucket/table/metadata.json",
                "s3://bucket/table"));
    when(tableConfigService.getTableConfig(any(), any(), any()))
        .thenReturn(Map.of(S3FileIOProperties.ACCESS_KEY_ID, "AKIA"));

    LoadCredentialsResponse response = service.loadCredentials("cat", "ns", "tbl");

    assertThat(response.credentials())
        .singleElement()
        .satisfies(
            credential -> {
              assertThat(credential.prefix()).isEqualTo("s3://bucket/table");
              assertThat(credential.config())
                  .containsEntry(S3FileIOProperties.ACCESS_KEY_ID, "AKIA");
            });
    verify(tableConfigService)
        .getTableConfig(
            NormalizedURL.from("s3://bucket/table"),
            READ_WRITE,
            "v1/catalogs/cat/namespaces/ns/tables/tbl/credentials");
  }

  @Test
  public void loadCredentialsFallsBackToReadOnlyWithoutWriteAccess() {
    UUID principalId = UUID.randomUUID();
    UUID tableId = UUID.randomUUID();
    when(userRepository.findPrincipalId()).thenReturn(principalId);
    when(authorizer.authorize(principalId, SecurableType.TABLE, tableId, Privileges.OWNER))
        .thenReturn(false);
    when(authorizer.authorizeAll(
            principalId, SecurableType.TABLE, tableId, Privileges.SELECT, Privileges.MODIFY))
        .thenReturn(false);
    when(tableRepository.getIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                tableId,
                DataSourceFormat.ICEBERG,
                "s3://bucket/table/metadata.json",
                "s3://bucket/table"));
    when(tableConfigService.getTableConfig(any(), any(), any()))
        .thenReturn(Map.of(S3FileIOProperties.ACCESS_KEY_ID, "AKIA"));

    service.loadCredentials("cat", "ns", "tbl");

    verify(tableConfigService).getTableConfig(any(), eq(READ_ONLY), any());
  }

  @Test
  public void loadCredentialsRejectsDeniedOrUnavailableReadAccess() {
    UUID tableId = UUID.randomUUID();
    UUID principalId = UUID.randomUUID();
    UUID catalogId = UUID.randomUUID();
    UUID schemaId = UUID.randomUUID();
    when(userRepository.findPrincipalId()).thenReturn(principalId);
    when(serverProperties.isAuthorizationEnabled()).thenReturn(true);
    when(serverProperties.isStrictPrivilegeChecksEnabled()).thenReturn(true);
    when(tableRepository.getIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                tableId, DataSourceFormat.ICEBERG, "s3://bucket/metadata.json", "s3://bucket"));
    when(keyMapper.mapResourceKeys(
            Map.of(SecurableType.TABLE, tableId.toString(), SecurableType.METASTORE, "")))
        .thenReturn(
            Map.of(
                SecurableType.CATALOG, catalogId,
                SecurableType.SCHEMA, schemaId,
                SecurableType.METASTORE, UUID.randomUUID(),
                SecurableType.TABLE, tableId));
    when(authorizer.authorizeAny(
            principalId,
            SecurableType.CATALOG,
            catalogId,
            Privileges.OWNER,
            Privileges.USE_CATALOG))
        .thenReturn(true);
    when(authorizer.authorizeAny(
            principalId, SecurableType.SCHEMA, schemaId, Privileges.OWNER, Privileges.USE_SCHEMA))
        .thenReturn(true);

    assertThatThrownBy(() -> service.loadCredentials("cat", "ns", "tbl"))
        .isInstanceOfSatisfying(
            BaseException.class,
            error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
    verify(authorizer)
        .authorizeAny(
            principalId, SecurableType.TABLE, tableId, Privileges.OWNER, Privileges.SELECT);

    BaseException unavailable =
        new BaseException(ErrorCode.UNAVAILABLE, "Authorization service is unavailable");
    when(authorizer.authorizeAny(any(), any(), any(), any(Privileges[].class)))
        .thenThrow(unavailable);
    assertThatThrownBy(() -> service.loadCredentials("cat", "ns", "tbl")).isSameAs(unavailable);

    verifyNoInteractions(tableConfigService);
    verify(authorizer, never()).refreshAuthorizations(anyLong());
  }

  @Test
  public void loadCredentialsVendsNothingForATableThatNeedsNoCredentials() {
    // A local (file://) table vends an empty config, which Iceberg's Credential type rejects.
    when(tableRepository.getIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                UUID.randomUUID(),
                DataSourceFormat.DELTA,
                "file:///tmp/table/metadata.json",
                "file:///tmp/table"));
    when(tableConfigService.getTableConfig(any(), any(), any())).thenReturn(Map.of());

    assertThat(service.loadCredentials("cat", "ns", "tbl").credentials()).isEmpty();
  }

  @Test
  public void loadCredentialsForAMissingTableIsNotFound() {
    when(tableRepository.getIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                UUID.randomUUID(), DataSourceFormat.ICEBERG, null, null));

    assertThatThrownBy(() -> service.loadCredentials("cat", "ns", "tbl"))
        .isInstanceOf(NoSuchTableException.class)
        .hasMessageContaining("ns.tbl");
  }

  /** Failures a table commit raises before or within a transaction that is rolled back. */
  static Stream<Arguments> rejectedCommitFailures() {
    return Stream.of(
            ErrorCode.UPDATE_REQUIREMENT_CONFLICT,
            ErrorCode.TABLE_NOT_FOUND,
            ErrorCode.SCHEMA_NOT_FOUND,
            ErrorCode.CATALOG_NOT_FOUND,
            ErrorCode.INVALID_ARGUMENT)
        .map(code -> Arguments.of(new BaseException(code, "rejected")));
  }

  /** Failures a table create raises before or within a transaction that is rolled back. */
  static Stream<Arguments> rejectedCreateFailures() {
    return Stream.of(
            ErrorCode.TABLE_ALREADY_EXISTS,
            ErrorCode.SCHEMA_NOT_FOUND,
            ErrorCode.CATALOG_NOT_FOUND,
            ErrorCode.INVALID_ARGUMENT,
            ErrorCode.FAILED_PRECONDITION)
        .map(code -> Arguments.of(new BaseException(code, "rejected")));
  }

  /**
   * Failures after which the database may hold the new metadata location: a commit that failed in
   * flight is wrapped as INTERNAL, and a session close failing after the commit is thrown as-is.
   */
  static Stream<Arguments> unknownOutcomeFailures() {
    return Stream.of(
        Arguments.of(new BaseException(ErrorCode.INTERNAL, "connection lost during commit")),
        Arguments.of(new IllegalStateException("session close failed after commit")));
  }

  @ParameterizedTest
  @MethodSource("rejectedCommitFailures")
  public void updateTableDeletesTheNewMetadataFileWhenTheCommitIsRejected(
      RuntimeException failure) {
    NormalizedURL written = failUpdateTable(failure);

    verify(metadataService).deleteTableMetadata(written, NormalizedURL.from(TABLE_LOCATION));
  }

  @ParameterizedTest
  @MethodSource("unknownOutcomeFailures")
  public void updateTableKeepsTheNewMetadataFileWhenTheCommitOutcomeIsUnknown(
      RuntimeException failure) {
    failUpdateTable(failure);

    verify(metadataService, never()).deleteTableMetadata(any(), any());
  }

  @ParameterizedTest
  @MethodSource("rejectedCreateFailures")
  public void createTableDeletesTheFirstMetadataFileWhenTheCreateIsRejected(
      RuntimeException failure) {
    NormalizedURL written = failCreateTable(failure);

    verify(metadataService).deleteTableMetadata(written, NormalizedURL.from(TABLE_LOCATION));
  }

  @ParameterizedTest
  @MethodSource("unknownOutcomeFailures")
  public void createTableKeepsTheFirstMetadataFileWhenTheCreateOutcomeIsUnknown(
      RuntimeException failure) {
    failCreateTable(failure);

    verify(metadataService, never()).deleteTableMetadata(any(), any());
  }

  @Test
  public void stagedCreateCommitDeletesTheFirstMetadataFileWhenTheTableAlreadyExists() {
    BaseException exists = new BaseException(ErrorCode.TABLE_ALREADY_EXISTS, "exists");
    when(tableRepository.createTableForIceberg(any(), any())).thenThrow(exists);

    assertThatThrownBy(() -> service.updateTable("cat", "ns", "tbl", stagedCreateCommit()))
        .isInstanceOf(CommitFailedException.class)
        .hasMessage("Requirement failed: table already exists: ns.tbl");
    NormalizedURL written = writtenMetadataLocation();
    verify(metadataService).deleteTableMetadata(written, NormalizedURL.from(TABLE_LOCATION));
  }

  @ParameterizedTest
  @MethodSource("unknownOutcomeFailures")
  public void stagedCreateCommitKeepsTheFirstMetadataFileWhenTheCreateOutcomeIsUnknown(
      RuntimeException failure) {
    when(tableRepository.createTableForIceberg(any(), any())).thenThrow(failure);

    assertThatThrownBy(() -> service.updateTable("cat", "ns", "tbl", stagedCreateCommit()))
        .isSameAs(failure);
    assertThat(writtenMetadataLocation().toString()).startsWith(TABLE_LOCATION + "/metadata/");
    verify(metadataService, never()).deleteTableMetadata(any(), any());
  }

  @Test
  public void updateTableWithAnUnsupportedColumnTypeWritesNoMetadataFile() {
    TableMetadata base =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, Map.of());
    when(tableRepository.getNativeIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                UUID.randomUUID(),
                DataSourceFormat.ICEBERG,
                TABLE_LOCATION + "/metadata/00001-" + UUID.randomUUID() + ".metadata.json",
                TABLE_LOCATION));
    when(metadataService.readTableMetadata(any(), any())).thenReturn(base);
    Schema withTimeColumn =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "at", Types.TimeType.get()));
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableUUID(base.uuid())),
            List.of(
                new MetadataUpdate.AddSchema(withTimeColumn),
                new MetadataUpdate.SetCurrentSchema(-1)));

    assertThatThrownBy(() -> service.updateTable("cat", "ns", "tbl", request))
        .isInstanceOf(BadRequestException.class)
        .hasMessage("Iceberg type TIME is not supported by Unity Catalog");
    verify(metadataService, never()).writeTableMetadata(any(), any(), any());
    verify(metadataService, never()).deleteTableMetadata(any(), any());
    verify(tableRepository, never())
        .commitIcebergTable(any(), any(), any(), any(), any(), any(), any());
  }

  /** The commit an Iceberg client sends to finish a staged create of an external table. */
  private static UpdateTableRequest stagedCreateCommit() {
    TableMetadata staged =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, Map.of());
    return new UpdateTableRequest(
        List.of(new UpdateRequirement.AssertTableDoesNotExist()), staged.changes());
  }

  /**
   * Commits a property change to a table whose metadata pointer swap fails with {@code failure},
   * checks that the failure reaches the caller unchanged, and returns the metadata file written.
   */
  private NormalizedURL failUpdateTable(RuntimeException failure) {
    String currentLocation =
        TABLE_LOCATION + "/metadata/00001-" + UUID.randomUUID() + ".metadata.json";
    TableMetadata base =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, Map.of());
    when(tableRepository.getNativeIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                UUID.randomUUID(), DataSourceFormat.ICEBERG, currentLocation, TABLE_LOCATION));
    when(metadataService.readTableMetadata(any(), any())).thenReturn(base);
    doThrow(failure)
        .when(tableRepository)
        .commitIcebergTable(
            eq("cat"), eq("ns"), eq("tbl"), eq(currentLocation), any(), any(), any());
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableUUID(base.uuid())),
            List.of(new MetadataUpdate.SetProperties(Map.of("k", "v"))));

    assertThatThrownBy(() -> service.updateTable("cat", "ns", "tbl", request)).isSameAs(failure);
    return writtenMetadataLocation();
  }

  /**
   * Creates an external table whose registration fails with {@code failure}, checks that the
   * failure reaches the caller unchanged, and returns the metadata file written.
   */
  private NormalizedURL failCreateTable(RuntimeException failure) {
    when(tableRepository.createTableForIceberg(any(), any())).thenThrow(failure);
    CreateTableRequest request =
        CreateTableRequest.builder()
            .withName("tbl")
            .withSchema(SCHEMA)
            .withLocation(TABLE_LOCATION)
            .build();

    assertThatThrownBy(() -> service.createTable("cat", "ns", request)).isSameAs(failure);
    return writtenMetadataLocation();
  }

  private NormalizedURL writtenMetadataLocation() {
    ArgumentCaptor<NormalizedURL> written = ArgumentCaptor.forClass(NormalizedURL.class);
    verify(metadataService)
        .writeTableMetadata(any(), written.capture(), eq(NormalizedURL.from(TABLE_LOCATION)));
    return written.getValue();
  }
}
