package io.unitycatalog.server.service;

import static io.unitycatalog.server.service.credential.CredentialContext.READ_ONLY;
import static io.unitycatalog.server.service.credential.CredentialContext.READ_WRITE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.JacksonResponseConverterFunction;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.KeyMapper;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.exception.IcebergRestExceptionHandler;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.StagingTableInfo;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.persist.CatalogRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.SchemaRepository;
import io.unitycatalog.server.persist.StagingTableRepository;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.RegistrationStorage;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.service.iceberg.IcebergObjectMapper;
import io.unitycatalog.server.service.iceberg.MetadataService;
import io.unitycatalog.server.service.iceberg.TableConfigService;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotRefType;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.HTTPRequest;
import org.apache.iceberg.rest.ImmutableHTTPRequest;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ErrorResponseParser;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponseParser;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.AfterEach;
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
  private static final String SPELLED_FILE = TABLE_LOCATION + "/metadata/00000-a.metadata.json";

  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
  private static final Map<String, String> FORMAT_V2 = Map.of(TableProperties.FORMAT_VERSION, "2");
  // Iceberg rejects a variant column below format version 3 with an IllegalStateException.
  private static final Schema VARIANT_SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "v", Types.VariantType.get()));

  private static final Map<String, String> DELETE_AFTER_COMMIT_KEEPING_ONE =
      Map.of(
          TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
          TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1");

  /** Views the one store that every {@link InMemoryFileIO} shares. */
  private static final InMemoryFileIO IN_MEMORY = new InMemoryFileIO();

  private final UnityCatalogAuthorizer authorizer = mock();
  private final Repositories repositories = mock();
  private final KeyMapper keyMapper = mock();
  private final UserRepository userRepository = mock();
  private final ServerProperties serverProperties = mock();
  private final TableRepository tableRepository = mock();
  private final TableConfigService tableConfigService = mock();
  private final MetadataService metadataService = mock();
  private final SchemaRepository schemaRepository = mock();
  private final StagingTableRepository stagingTableRepository = mock();
  private final ExternalLocationUtils externalLocationUtils = mock();
  private final FileOperations fileOperations = mock();
  private final AtomicReference<String> metadataPointer = new AtomicReference<>();
  private final Set<String> inMemoryFiles = ConcurrentHashMap.newKeySet();
  private final Set<String> undeletableFiles = ConcurrentHashMap.newKeySet();
  private final List<List<String>> bulkDeletes = new CopyOnWriteArrayList<>();
  private IcebergRestCatalogService service;

  @BeforeEach
  public void setUp() {
    when(repositories.getUserRepository()).thenReturn(userRepository);
    when(repositories.getKeyMapper()).thenReturn(keyMapper);
    when(repositories.getCatalogRepository()).thenReturn(mock(CatalogRepository.class));
    when(repositories.getSchemaRepository()).thenReturn(schemaRepository);
    when(repositories.getStagingTableRepository()).thenReturn(stagingTableRepository);
    when(repositories.getTableRepository()).thenReturn(tableRepository);
    when(repositories.getExternalLocationUtils()).thenReturn(externalLocationUtils);
    when(repositories.getSessionFactory()).thenReturn(mock(SessionFactory.class));
    service =
        new IcebergRestCatalogService(
            authorizer, tableConfigService, metadataService, repositories, serverProperties);
  }

  @AfterEach
  public void removeInMemoryFiles() {
    inMemoryFiles.stream().filter(IN_MEMORY::fileExists).forEach(IN_MEMORY::deleteFile);
  }

  /** Like Spark's CREATE NAMESPACE, an Iceberg location and comment are schema fields. */
  @ParameterizedTest
  @CsvSource(
      nullValues = "null",
      value = {"s3://bucket/ns, s3://bucket/ns, notes", "'', null, null"})
  public void createNamespaceKeepsTheLocationAndCommentAsSchemaFields(
      String location, String storageRoot, String comment) {
    Map<String, String> properties = new HashMap<>(Map.of("purpose", "demo", "location", location));
    Optional.ofNullable(comment).ifPresent(value -> properties.put("comment", value));
    when(repositories.getCatalogRepository().getCatalog("cat"))
        .thenReturn(new CatalogInfo().id(UUID.randomUUID().toString()));
    AtomicReference<SchemaInfo> created = new AtomicReference<>();
    when(schemaRepository.createSchema(any()))
        .thenAnswer(
            invocation -> {
              CreateSchema request = invocation.getArgument(0);
              created.set(
                  new SchemaInfo()
                      .schemaId(UUID.randomUUID().toString())
                      .name(request.getName())
                      .comment(request.getComment())
                      .storageRoot(request.getStorageRoot())
                      .properties(request.getProperties()));
              return created.get();
            });

    var response =
        service.createNamespace(
            "cat",
            CreateNamespaceRequest.builder()
                .withNamespace(Namespace.of("ns"))
                .setProperties(properties)
                .build());

    ArgumentCaptor<CreateSchema> request = ArgumentCaptor.forClass(CreateSchema.class);
    verify(schemaRepository).createSchema(request.capture());
    assertThat(request.getValue().getStorageRoot()).isEqualTo(storageRoot);
    assertThat(request.getValue().getComment()).isEqualTo(comment);
    assertThat(request.getValue().getProperties()).isEqualTo(Map.of("purpose", "demo"));
    // An empty location is no location, so it is not echoed back.
    Map<String, String> expected = new HashMap<>(properties);
    if (storageRoot == null) {
      expected.remove("location");
    }
    assertThat(response.properties()).isEqualTo(expected);
    when(schemaRepository.getSchema("cat.ns")).thenReturn(created.get());
    assertThat(service.getNamespace("cat", "ns").properties()).isEqualTo(expected);
  }

  /**
   * The comment is stored in the schema's comment column, not as a property, so a comment that
   * column cannot store is a 400 before the schema is created or changed.
   */
  @ParameterizedTest
  @MethodSource("unstorableNamespaceComments")
  public void namespaceCommentsTheSchemaCannotStoreAreRejected(String comment, String message) {
    assertThatThrownBy(
            () ->
                service.createNamespace(
                    "cat",
                    CreateNamespaceRequest.builder()
                        .withNamespace(Namespace.of("ns"))
                        .setProperties(new HashMap<>(Map.of("comment", comment, "purpose", "demo")))
                        .build()))
        .isInstanceOf(BadRequestException.class)
        .hasMessage(message);
    assertThatThrownBy(
            () ->
                service.updateNamespaceProperties(
                    "cat",
                    "ns",
                    UpdateNamespacePropertiesRequest.builder()
                        .update("comment", comment)
                        .update("purpose", "demo")
                        .remove("owner_team")
                        .build()))
        .isInstanceOf(BadRequestException.class)
        .hasMessage(message);
    // Nothing in either request reached the schema, so its other properties are unchanged.
    verifyNoInteractions(schemaRepository);
  }

  private static Stream<Arguments> unstorableNamespaceComments() {
    String tooLong = "Namespace comment cannot be longer than 65536 UTF-16 code units";
    return Stream.of(
        Arguments.of("a\0b", "Namespace comment cannot contain the NUL character (\\u0000)"),
        Arguments.of("x".repeat(65537), tooLong),
        // 32,768 emoji are 65,536 UTF-16 code units, one more character is over the limit.
        Arguments.of(Character.toString(0x1F600).repeat(32768) + "x", tooLong));
  }

  @Test
  public void createNamespaceAcceptsACommentOfTheColumnLength() {
    String comment = "x".repeat(65536);
    when(repositories.getCatalogRepository().getCatalog("cat"))
        .thenReturn(new CatalogInfo().id(UUID.randomUUID().toString()));
    when(schemaRepository.createSchema(any()))
        .thenReturn(new SchemaInfo().schemaId(UUID.randomUUID().toString()).comment(comment));

    var response =
        service.createNamespace(
            "cat",
            CreateNamespaceRequest.builder()
                .withNamespace(Namespace.of("ns"))
                .setProperties(new HashMap<>(Map.of("comment", comment)))
                .build());

    ArgumentCaptor<CreateSchema> request = ArgumentCaptor.forClass(CreateSchema.class);
    verify(schemaRepository).createSchema(request.capture());
    assertThat(request.getValue().getComment()).isEqualTo(comment);
    assertThat(response.properties()).containsEntry("comment", comment);
  }

  /**
   * Iceberg's request keeps a JSON null as a null update value or removal key: one is refused
   * before the schema is touched, rather than clearing the key or failing as a server error.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"updates\": {\"comment\": null}}",
        "{\"updates\": {\"purpose\": null}}",
        "{\"removals\": [null]}",
        "{\"removals\": [\"purpose\", null]}"
      })
  public void updateNamespacePropertiesRejectsNulls(String body) throws Exception {
    UpdateNamespacePropertiesRequest request =
        IcebergObjectMapper.mapper().readValue(body, UpdateNamespacePropertiesRequest.class);

    assertThatThrownBy(() -> service.updateNamespaceProperties("cat", "ns", request))
        .isInstanceOf(BadRequestException.class)
        .hasMessage("Namespace property update values and removal keys must not be null");
    verifyNoInteractions(schemaRepository);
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

  /**
   * Failures credential vending can raise: a 400 for a storage misconfiguration, a 403, a retryable
   * 503, and an unmapped cloud SDK exception.
   */
  static Stream<Arguments> credentialVendingFailures() {
    return Stream.of(
        Arguments.of(new BaseException(ErrorCode.FAILED_PRECONDITION, "bad storage config")),
        Arguments.of(new BaseException(ErrorCode.PERMISSION_DENIED, "access denied")),
        Arguments.of(new BaseException(ErrorCode.UNAVAILABLE, "cloud provider unavailable")),
        Arguments.of(new IllegalStateException("cloud SDK failure")));
  }

  @ParameterizedTest
  @MethodSource("credentialVendingFailures")
  public void updateTableAnswersAStoredCommitWhenCredentialVendingFails(RuntimeException failure) {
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
    when(tableConfigService.getTableConfig(any(), any(), any())).thenThrow(failure);
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableUUID(base.uuid())),
            List.of(new MetadataUpdate.SetProperties(Map.of("k", "v"))));

    LoadTableResponse response = service.updateTable("cat", "ns", "tbl", request);

    NormalizedURL written = writtenMetadataLocation();
    verify(tableRepository)
        .commitIcebergTable(
            eq("cat"), eq("ns"), eq("tbl"), eq(currentLocation), eq(written), any(), any());
    assertThat(response.metadataLocation()).isEqualTo(written.toString());
    assertThat(response.tableMetadata().properties()).containsEntry("k", "v");
    assertThat(response.config()).isEmpty();
    verify(tableConfigService)
        .getTableConfig(eq(NormalizedURL.from(TABLE_LOCATION)), eq(READ_WRITE), any());
    verify(metadataService, never()).deleteTableMetadata(any(), any());
  }

  @ParameterizedTest
  @MethodSource("credentialVendingFailures")
  public void stagedCreateCommitAnswersAStoredCreateWhenCredentialVendingFails(
      RuntimeException failure) {
    stubCreatedTable();
    when(tableConfigService.getTableConfig(any(), any(), any())).thenThrow(failure);

    LoadTableResponse response = service.updateTable("cat", "ns", "tbl", stagedCreateCommit());

    NormalizedURL written = writtenMetadataLocation();
    verify(tableRepository).createTableForIceberg(any(), eq(written));
    assertThat(response.metadataLocation()).isEqualTo(written.toString());
    assertThat(response.tableMetadata().location()).isEqualTo(TABLE_LOCATION);
    assertThat(response.config()).isEmpty();
    verify(tableConfigService)
        .getTableConfig(eq(NormalizedURL.from(TABLE_LOCATION)), eq(READ_WRITE), any());
    verify(metadataService, never()).deleteTableMetadata(any(), any());
  }

  @Test
  public void createTableStillFailsWhenCredentialVendingFails() {
    // A direct create is not a commit: it hands the client the credentials to write the table's
    // first data files, so a vending failure is still reported to the caller.
    stubCreatedTable();
    BaseException failure = new BaseException(ErrorCode.UNAVAILABLE, "cloud provider unavailable");
    when(tableConfigService.getTableConfig(any(), any(), any())).thenThrow(failure);
    CreateTableRequest request =
        CreateTableRequest.builder()
            .withName("tbl")
            .withSchema(SCHEMA)
            .withLocation(TABLE_LOCATION)
            .build();

    assertThatThrownBy(() -> service.createTable("cat", "ns", request)).isSameAs(failure);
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

  @Test
  public void updateTableAsksAWriterWithAStaleSnapshotToRetry() {
    // Another writer appended snapshot 2 to main after this writer read the table at snapshot 1,
    // so the snapshot this writer adds to a new branch reuses sequence number 2.
    TableMetadata base =
        TableMetadata.buildFrom(
                TableMetadata.newTableMetadata(
                    SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, Map.of()))
            .setBranchSnapshot(TestUtils.icebergAppendSnapshot(TABLE_LOCATION, 1, null, 1), "main")
            .setBranchSnapshot(TestUtils.icebergAppendSnapshot(TABLE_LOCATION, 2, 1L, 2), "main")
            .build();
    givenTable(base);
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(
                new UpdateRequirement.AssertTableUUID(base.uuid()),
                new UpdateRequirement.AssertRefSnapshotID("audit", null)),
            List.of(
                new MetadataUpdate.AddSnapshot(
                    TestUtils.icebergAppendSnapshot(TABLE_LOCATION, 3, 1L, 2)),
                new MetadataUpdate.SetSnapshotRef(
                    "audit", 3L, SnapshotRefType.BRANCH, null, null, null)));

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(() -> service.updateTable("cat", "ns", "tbl", request)));

    assertThat(error.code()).isEqualTo(409);
    assertThat(error.type()).isEqualTo("CommitFailedException");
    assertThat(error.message()).startsWith("Validation failed, please retry: ");
    verifyNothingWritten();
  }

  private static final String UNKNOWN_DEFAULT =
      "Invalid table metadata: the default partition spec or sort order does not exist";

  /**
   * Updates of a v2 table that Iceberg rejects for a reason a retry cannot fix, and the message
   * prefix each gets.
   */
  static Stream<Arguments> rejectedUpdates() {
    PartitionSpec bucketed = PartitionSpec.builderFor(SCHEMA).bucket("id", 4).build();
    return Stream.of(
        Arguments.of(
            List.of(
                new MetadataUpdate.SetSnapshotRef(
                    "main", 999L, SnapshotRefType.BRANCH, null, null, null)),
            "Invalid table metadata: "),
        Arguments.of(
            List.of(
                new MetadataUpdate.AddSchema(VARIANT_SCHEMA),
                new MetadataUpdate.SetCurrentSchema(-1)),
            "Invalid table metadata: "),
        Arguments.of(
            List.of(new MetadataUpdate.SetCurrentViewVersion(1)), "Invalid table update: "),
        Arguments.of(List.of(new MetadataUpdate.AddViewVersion(null)), "Invalid table update: "),
        Arguments.of(List.of(new MetadataUpdate.SetDefaultPartitionSpec(99)), UNKNOWN_DEFAULT),
        Arguments.of(List.of(new MetadataUpdate.SetDefaultSortOrder(99)), UNKNOWN_DEFAULT),
        // One default exists and the other does not.
        Arguments.of(
            List.of(
                new MetadataUpdate.SetDefaultPartitionSpec(0),
                new MetadataUpdate.SetDefaultSortOrder(99)),
            UNKNOWN_DEFAULT),
        Arguments.of(
            List.of(
                new MetadataUpdate.SetDefaultPartitionSpec(99),
                new MetadataUpdate.SetDefaultSortOrder(0)),
            UNKNOWN_DEFAULT),
        Arguments.of(
            List.of(
                new MetadataUpdate.AddPartitionSpec(bucketed),
                new MetadataUpdate.SetDefaultPartitionSpec(-1),
                new MetadataUpdate.SetDefaultSortOrder(99)),
            UNKNOWN_DEFAULT),
        // The added spec gets ID 1, and is removed again before it is set as the default.
        Arguments.of(
            List.of(
                new MetadataUpdate.AddPartitionSpec(bucketed),
                new MetadataUpdate.RemovePartitionSpecs(Set.of(1)),
                new MetadataUpdate.SetDefaultPartitionSpec(1)),
            "Invalid table metadata: unknown default partition spec 1"));
  }

  @ParameterizedTest
  @MethodSource("rejectedUpdates")
  public void updateTableAnswersAnUpdateIcebergRejectsAsABadRequest(
      List<MetadataUpdate> updates, String messagePrefix) {
    TableMetadata base =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, FORMAT_V2);
    givenTable(base);
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableUUID(base.uuid())), updates);

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(() -> service.updateTable("cat", "ns", "tbl", request)));

    assertThat(error.code()).isEqualTo(400);
    assertThat(error.type()).isEqualTo("BadRequestException");
    assertThat(error.message()).startsWith(messagePrefix);
    verifyNothingWritten();
  }

  /**
   * The updates of {@link #rejectedUpdates}, plus a snapshot whose sequence number is behind. A
   * staged create has no table state another commit could have moved, so that snapshot is a bad
   * request there rather than a reason to retry.
   */
  static Stream<Arguments> rejectedCreateUpdates() {
    return Stream.concat(
        rejectedUpdates(),
        Stream.of(
            Arguments.of(
                List.of(
                    new MetadataUpdate.AddSnapshot(
                        TestUtils.icebergAppendSnapshot(TABLE_LOCATION, 1, 7L, 0))),
                "Invalid table metadata: ")));
  }

  @ParameterizedTest
  @MethodSource("rejectedCreateUpdates")
  public void stagedCreateCommitAnswersAnUpdateIcebergRejectsAsABadRequest(
      List<MetadataUpdate> updates, String messagePrefix) {
    UpdateTableRequest staged = stagedCreateCommit(FORMAT_V2);
    UpdateTableRequest request =
        new UpdateTableRequest(
            staged.requirements(),
            Stream.concat(staged.updates().stream(), updates.stream()).toList());

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(() -> service.updateTable("cat", "ns", "tbl", request)));

    assertThat(error.code()).isEqualTo(400);
    assertThat(error.type()).isEqualTo("BadRequestException");
    assertThat(error.message()).startsWith(messagePrefix);
    verify(metadataService, never()).writeTableMetadata(any(), any(), any());
    verify(tableRepository, never()).createTableForIceberg(any(), any());
  }

  static Stream<Arguments> requiredCreateUpdates() {
    return Stream.of(
        Arguments.of(MetadataUpdate.AddSchema.class, "add-schema"),
        Arguments.of(MetadataUpdate.AddPartitionSpec.class, "add-spec"),
        Arguments.of(MetadataUpdate.AddSortOrder.class, "add-sort-order"));
  }

  @ParameterizedTest
  @MethodSource("requiredCreateUpdates")
  public void stagedCreateCommitWithoutARequiredUpdateIsABadRequest(
      Class<? extends MetadataUpdate> missing, String action) {
    UpdateTableRequest staged = stagedCreateCommit();
    UpdateTableRequest request =
        new UpdateTableRequest(
            staged.requirements(),
            staged.updates().stream().filter(update -> !missing.isInstance(update)).toList());

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(() -> service.updateTable("cat", "ns", "tbl", request)));

    assertThat(error.code()).isEqualTo(400);
    assertThat(error.type()).isEqualTo("BadRequestException");
    assertThat(error.message())
        .isEqualTo("Create commit for cat.ns.tbl must include an " + action + " update");
    verify(metadataService, never()).writeTableMetadata(any(), any(), any());
    verify(tableRepository, never()).createTableForIceberg(any(), any());
  }

  /**
   * The sorted order gets ID 1, so without a set-default-sort-order the default, 0, is unknown. The
   * default spec is valid, set by its ID or as the last one added (-1).
   */
  @ParameterizedTest
  @ValueSource(ints = {0, -1})
  public void stagedCreateCommitWithoutADefaultForItsSortOrderIsABadRequest(int defaultSpecId) {
    TableMetadata staged =
        TableMetadata.newTableMetadata(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            SortOrder.builderFor(SCHEMA).asc("id").build(),
            TABLE_LOCATION,
            Map.of());
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()),
            Stream.concat(
                    staged.changes().stream()
                        .filter(update -> !(update instanceof MetadataUpdate.SetDefaultSortOrder)),
                    Stream.of(new MetadataUpdate.SetDefaultPartitionSpec(defaultSpecId)))
                .toList());

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(() -> service.updateTable("cat", "ns", "tbl", request)));

    assertThat(error.code()).isEqualTo(400);
    assertThat(error.message()).isEqualTo(UNKNOWN_DEFAULT);
    verify(metadataService, never()).writeTableMetadata(any(), any(), any());
  }

  /**
   * Creates Iceberg rejects: a metrics mode for a column the schema does not have, and a variant
   * column in a v2 table. Each is external (with a location) or managed (without one), staged or
   * not.
   */
  static Stream<Arguments> rejectedCreates() {
    return Stream.of(
            Arguments.of(SCHEMA, Map.of("write.metadata.metrics.column.missing", "full")),
            Arguments.of(VARIANT_SCHEMA, FORMAT_V2))
        .map(Arguments::get)
        .flatMap(
            create ->
                Stream.of(
                    Arguments.of(create[0], create[1], TABLE_LOCATION, false),
                    Arguments.of(create[0], create[1], TABLE_LOCATION, true),
                    Arguments.of(create[0], create[1], null, false),
                    Arguments.of(create[0], create[1], null, true)));
  }

  @ParameterizedTest
  @MethodSource("rejectedCreates")
  public void createTableAnswersMetadataIcebergRejectsAsABadRequest(
      Schema schema, Map<String, String> properties, String location, boolean stage) {
    CreateTableRequest.Builder builder =
        CreateTableRequest.builder().withName("tbl").withSchema(schema).withLocation(location);
    properties.forEach(builder::setProperty);
    CreateTableRequest request = stage ? builder.stageCreate().build() : builder.build();

    ErrorResponse error =
        icebergErrorResponse(catchThrowable(() -> service.createTable("cat", "ns", request)));

    assertThat(error.code()).isEqualTo(400);
    assertThat(error.type()).isEqualTo("BadRequestException");
    assertThat(error.message()).startsWith("Invalid table metadata: ");
    verify(stagingTableRepository, never()).createStagingTable(any(), any());
    verify(metadataService, never()).writeTableMetadata(any(), any(), any());
    verify(tableRepository, never()).createTableForIceberg(any(), any());
  }

  @Test
  public void stagedCreateOfAManagedTableIsAtTheStagingLocation() {
    UUID stagingId = UUID.randomUUID();
    String stagingLocation = "s3://bucket/__unitystorage/tables/" + stagingId;
    when(stagingTableRepository.createStagingTable(any(), any()))
        .thenReturn(
            new StagingTableInfo().id(stagingId.toString()).stagingLocation(stagingLocation));
    when(schemaRepository.getSchemaIdOrThrow("cat", "ns")).thenReturn(UUID.randomUUID());
    CreateTableRequest request =
        CreateTableRequest.builder()
            .withName("tbl")
            .withSchema(SCHEMA)
            .setProperty("k", "v")
            .stageCreate()
            .build();

    TableMetadata staged = service.createTable("cat", "ns", request).tableMetadata();

    assertThat(staged.location()).isEqualTo(stagingLocation);
    assertThat(staged.properties()).containsEntry("k", "v");
    assertThat(staged.schema().asStruct()).isEqualTo(SCHEMA.asStruct());
    verify(metadataService).prepareTableLocation(staged, NormalizedURL.from(stagingLocation));
  }

  @Test
  public void stagedCreateOfAManagedTableHandsOutARefreshEndpointThatRenews() {
    UUID stagingId = UUID.randomUUID();
    String stagingLocation = "s3://bucket/__unitystorage/tables/" + stagingId;
    when(stagingTableRepository.createStagingTable(any(), any()))
        .thenReturn(
            new StagingTableInfo().id(stagingId.toString()).stagingLocation(stagingLocation));
    when(schemaRepository.getSchemaIdOrThrow("cat", "ns")).thenReturn(UUID.randomUUID());
    // What the real repositories answer until the staged create commits: only the staging row
    // exists.
    when(tableRepository.getIcebergTableState("cat", "ns", "tbl"))
        .thenThrow(new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found: cat.ns.tbl"));
    when(stagingTableRepository.getUncommittedStagingLocation(stagingId))
        .thenReturn(NormalizedURL.from(stagingLocation));
    when(tableConfigService.getTableConfig(any(), any(), any()))
        .thenAnswer(
            invocation ->
                Map.of(
                    S3FileIOProperties.ACCESS_KEY_ID,
                    "AKIA",
                    "client.refresh-credentials-endpoint",
                    invocation.getArgument(2)));
    String endpoint =
        service
            .createTable(
                "cat",
                "ns",
                CreateTableRequest.builder()
                    .withName("tbl")
                    .withSchema(SCHEMA)
                    .stageCreate()
                    .build())
            .config()
            .get("client.refresh-credentials-endpoint");

    Server server =
        Server.builder()
            .http(0)
            .annotatedService()
            .pathPrefix("/iceberg")
            .responseConverters(new JacksonResponseConverterFunction(IcebergObjectMapper.mapper()))
            .exceptionHandlers(service.exceptionHandler())
            .build(service)
            .build();
    server.start().join();
    try {
      AggregatedHttpResponse refresh =
          WebClient.of("http://127.0.0.1:" + server.activeLocalPort())
              .get("/iceberg/" + endpoint)
              .aggregate()
              .join();

      assertThat(refresh.status()).isEqualTo(HttpStatus.OK);
      assertThat(LoadCredentialsResponseParser.fromJson(refresh.contentUtf8()).credentials())
          .singleElement()
          .satisfies(
              credential -> {
                assertThat(credential.prefix()).isEqualTo(stagingLocation);
                assertThat(credential.config())
                    .containsEntry("client.refresh-credentials-endpoint", endpoint);
              });
      verify(tableConfigService, times(2))
          .getTableConfig(NormalizedURL.from(stagingLocation), READ_WRITE, endpoint);
    } finally {
      server.stop().join();
    }
  }

  @Test
  public void stagedCreateOfAnExternalTableHandsOutARefreshEndpointThatRenews() {
    String location = "s3://bucket/ext/my%20dir/tbl";
    String normalizedLocation = NormalizedURL.from(location).toString();
    when(tableConfigService.getTableConfig(any(), any(), any()))
        .thenAnswer(
            invocation ->
                Map.of(
                    S3FileIOProperties.ACCESS_KEY_ID,
                    "AKIA",
                    "client.refresh-credentials-endpoint",
                    invocation.getArgument(2)));
    String endpoint =
        service
            .createTable(
                "cat",
                "ns",
                CreateTableRequest.builder()
                    .withName("tbl")
                    .withSchema(SCHEMA)
                    .withLocation(location)
                    .stageCreate()
                    .build())
            .config()
            .get("client.refresh-credentials-endpoint");

    Server server =
        Server.builder()
            .http(0)
            .annotatedService()
            .pathPrefix("/iceberg")
            .responseConverters(new JacksonResponseConverterFunction(IcebergObjectMapper.mapper()))
            .exceptionHandlers(service.exceptionHandler())
            .build(service)
            .build();
    server.start().join();
    try {
      URI requestUri =
          ImmutableHTTPRequest.builder()
              .baseUri(URI.create("http://127.0.0.1:" + server.activeLocalPort() + "/iceberg"))
              .method(HTTPRequest.HTTPMethod.GET)
              .path(endpoint)
              .build()
              .requestUri();
      AggregatedHttpResponse refresh = WebClient.of().get(requestUri.toString()).aggregate().join();

      assertThat(refresh.status()).isEqualTo(HttpStatus.OK);
      assertThat(LoadCredentialsResponseParser.fromJson(refresh.contentUtf8()).credentials())
          .singleElement()
          .satisfies(
              credential -> {
                assertThat(credential.prefix()).isEqualTo(normalizedLocation);
                assertThat(credential.config())
                    .containsEntry("client.refresh-credentials-endpoint", endpoint);
              });
      verify(tableRepository, times(2))
          .validateExternalTableLocation(
              "cat", "ns", "tbl", NormalizedURL.from(location), DataSourceFormat.ICEBERG);
      verify(tableConfigService, times(2))
          .getTableConfig(NormalizedURL.from(location), READ_WRITE, endpoint);
      verify(externalLocationUtils, times(2)).validatePathAccess(NormalizedURL.from(location));
    } finally {
      server.stop().join();
    }
  }

  @Test
  public void loadExternalStagedTableCredentialsRejectsDisabledIcebergTables() {
    doThrow(
            new BaseException(
                ErrorCode.INVALID_ARGUMENT, "Iceberg table writes are currently disabled."))
        .when(serverProperties)
        .checkIcebergTableEnabled();

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(
                () ->
                    service.loadExternalStagedTableCredentials(
                        "cat", "ns", "tbl", TABLE_LOCATION)));

    assertThat(error.code()).isEqualTo(400);
    assertThat(error.type()).isEqualTo("BadRequestException");
    verifyNoInteractions(tableRepository, tableConfigService, externalLocationUtils);
  }

  @Test
  public void loadExternalStagedTableCredentialsRejectsALocationWithoutASlash() {
    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(
                () ->
                    service.loadExternalStagedTableCredentials("cat", "ns", "tbl", "my_ext_loc")));

    assertThat(error.code()).isEqualTo(400);
    assertThat(error.type()).isEqualTo(BadRequestException.class.getSimpleName());
    assertThat(error.message()).isEqualTo("Invalid storage location: my_ext_loc");
    verify(tableRepository, never())
        .validateExternalTableLocation(any(), any(), any(), any(), any());
    verifyNoInteractions(tableConfigService, externalLocationUtils);
  }

  @Test
  public void loadExternalStagedTableCredentialsRejectsAnAlreadyCommittedTable() {
    doThrow(new BaseException(ErrorCode.TABLE_ALREADY_EXISTS, "Table already exists: ns.tbl"))
        .when(tableRepository)
        .validateExternalTableLocation(
            "cat", "ns", "tbl", NormalizedURL.from(TABLE_LOCATION), DataSourceFormat.ICEBERG);

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(
                () ->
                    service.loadExternalStagedTableCredentials(
                        "cat", "ns", "tbl", TABLE_LOCATION)));

    assertThat(error.code()).isEqualTo(409);
    assertThat(error.type()).isEqualTo(AlreadyExistsException.class.getSimpleName());
    verifyNoInteractions(tableConfigService);
    verify(externalLocationUtils, never()).validatePathAccess(any());
  }

  @Test
  public void stagedCreateCommitOfAManagedTableChecksItsStagingTableBeforeWritingMetadata() {
    String stagingLocation = "s3://bucket/__unitystorage/tables/" + UUID.randomUUID();
    BaseException stagedElsewhere =
        new BaseException(ErrorCode.INVALID_ARGUMENT, "staged elsewhere");
    when(stagingTableRepository.requireOwnedStagingTable(
            "cat", "ns", "tbl", NormalizedURL.from(stagingLocation)))
        .thenThrow(stagedElsewhere);
    TableMetadata staged =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), stagingLocation, Map.of());
    UpdateTableRequest commit =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertTableDoesNotExist()), staged.changes());

    assertThatThrownBy(() -> service.updateTable("cat", "ns", "tbl", commit))
        .isSameAs(stagedElsewhere);
    verify(metadataService, never()).writeTableMetadata(any(), any(), any());
    verify(tableRepository, never()).createTableForIceberg(any(), any());
  }

  @Test
  public void loadTableOfStoredMetadataIcebergRejectsIsAServerError() {
    when(tableRepository.getIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                UUID.randomUUID(),
                DataSourceFormat.ICEBERG,
                TABLE_LOCATION + "/metadata/00001-" + UUID.randomUUID() + ".metadata.json",
                TABLE_LOCATION));
    // What Iceberg's metadata parser raises for a stored file whose snapshots are inconsistent.
    when(metadataService.readTableMetadata(any(), any()))
        .thenThrow(new ValidationException("Invalid snapshot"));

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(
                () -> service.loadTable("cat", "ns", "tbl", Optional.empty(), Optional.empty())));

    assertThat(error.code()).isEqualTo(500);
  }

  @Test
  public void updateTableOfStoredMetadataIcebergRejectsIsAServerError() {
    givenTable(
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, Map.of()));
    when(metadataService.readTableMetadata(any(), any()))
        .thenThrow(new ValidationException("Invalid snapshot"));
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("k", "v"))));

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(() -> service.updateTable("cat", "ns", "tbl", request)));

    assertThat(error.code()).isEqualTo(500);
    verifyNothingWritten();
  }

  @Test
  public void updateTableOfStoredMetadataIcebergCannotUpdateIsAServerError() {
    // Iceberg reads a file that lists an encryption key twice, but cannot start an update from it.
    String key = "{\"key-id\":\"k\",\"encrypted-key-metadata\":\"AA==\"}";
    String json =
        TableMetadataParser.toJson(
                TableMetadata.newTableMetadata(
                    SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, Map.of()))
            .replaceFirst("\\{", "{\"encryption-keys\":[" + key + "," + key + "],");
    givenTable(TableMetadataParser.fromJson(json));
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("k", "v"))));

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(() -> service.updateTable("cat", "ns", "tbl", request)));

    assertThat(error.code()).isEqualTo(500);
    assertThat(error.type()).isEqualTo("ServiceFailureException");
    assertThat(error.message()).isEqualTo("Could not update this table");
    verifyNothingWritten();
  }

  @Test
  public void stagedCreateCommitOfAnUnsupportedFormatVersionIsABadRequest() {
    UpdateTableRequest staged = stagedCreateCommit();
    UpdateTableRequest request =
        new UpdateTableRequest(
            staged.requirements(),
            Stream.concat(
                    Stream.of(new MetadataUpdate.UpgradeFormatVersion(Integer.MAX_VALUE)),
                    staged.updates().stream())
                .toList());

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(() -> service.updateTable("cat", "ns", "tbl", request)));

    assertThat(error.code()).isEqualTo(400);
    assertThat(error.type()).isEqualTo("BadRequestException");
    assertThat(error.message()).contains("unsupported format version");
    verify(metadataService, never()).writeTableMetadata(any(), any(), any());
    verify(tableRepository, never()).createTableForIceberg(any(), any());
  }

  @Test
  public void updateTableAnswersAViewRequirementAsABadRequest() {
    TableMetadata base =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, Map.of());
    givenTable(base);
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertViewUUID(base.uuid())),
            List.of(new MetadataUpdate.SetProperties(Map.of("k", "v"))));

    ErrorResponse error =
        icebergErrorResponse(
            catchThrowable(() -> service.updateTable("cat", "ns", "tbl", request)));

    assertThat(error.code()).isEqualTo(400);
    assertThat(error.type()).isEqualTo("BadRequestException");
    assertThat(error.message()).startsWith("Invalid table requirement: ");
    verifyNothingWritten();
  }

  /** Serves {@code metadata} as the current metadata of table {@code cat.ns.tbl}. */
  private void givenTable(TableMetadata metadata) {
    when(tableRepository.getNativeIcebergTableState("cat", "ns", "tbl"))
        .thenReturn(
            new TableRepository.IcebergTableState(
                UUID.randomUUID(),
                DataSourceFormat.ICEBERG,
                TABLE_LOCATION + "/metadata/00001-" + UUID.randomUUID() + ".metadata.json",
                TABLE_LOCATION));
    when(metadataService.readTableMetadata(any(), any())).thenReturn(metadata);
  }

  /** Checks that a rejected commit wrote no metadata file and left the metadata pointer alone. */
  private void verifyNothingWritten() {
    verify(metadataService, never()).writeTableMetadata(any(), any(), any());
    verify(metadataService, never()).deleteTableMetadata(any(), any());
    verify(tableRepository, never())
        .commitIcebergTable(any(), any(), any(), any(), any(), any(), any());
  }

  /** The error response the Iceberg REST catalog sends for {@code failure}. */
  private static ErrorResponse icebergErrorResponse(Throwable failure) {
    HttpRequest request = HttpRequest.of(HttpMethod.POST, "/");
    return ErrorResponseParser.fromJson(
        IcebergRestExceptionHandler.INSTANCE
            .handleException(ServiceRequestContext.of(request), request, failure)
            .aggregate()
            .join()
            .contentUtf8());
  }

  /** Table properties, and which of the table's four metadata files exist after three commits. */
  static Stream<Arguments> metadataCleanupSettings() {
    return Stream.of(
        Arguments.of(DELETE_AFTER_COMMIT_KEEPING_ONE, List.of(false, false, true, true)),
        Arguments.of(
            Map.of(
                TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
                TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "2"),
            List.of(false, true, true, true)),
        Arguments.of(
            Map.of(
                TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "false",
                TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"),
            List.of(true, true, true, true)),
        Arguments.of(
            Map.of(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"),
            List.of(true, true, true, true)));
  }

  @ParameterizedTest
  @MethodSource("metadataCleanupSettings")
  public void updateTableDeletesMetadataFilesDroppedFromTheLogOnlyWhenEnabled(
      Map<String, String> properties, List<Boolean> expectedExists) {
    String first = metadataFile(0);
    IcebergRestCatalogService inMemory =
        inMemoryMetadataService(newTable(properties), first, TrackingFileIO::new);

    String second = commitProperty(inMemory, "1");
    String third = commitProperty(inMemory, "2");
    String current = commitProperty(inMemory, "3");

    assertThat(Stream.of(first, second, third, current).map(IN_MEMORY::fileExists).toList())
        .isEqualTo(expectedExists);
  }

  @Test
  public void updateTableDeletesSeveralDroppedMetadataFilesInOneBulkCallWhenTheFileIOSupportsIt() {
    String first = metadataFile(0);
    IcebergRestCatalogService inMemory =
        inMemoryMetadataService(
            newTable(
                Map.of(
                    TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
                    TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "3")),
            first,
            BulkOnlyFileIO::new);
    String second = commitProperty(inMemory, "1");
    String third = commitProperty(inMemory, "2");
    String current = commitProperty(inMemory, "3");

    commitProperties(inMemory, Map.of(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"));

    assertThat(bulkDeletes)
        .singleElement()
        .asList()
        .containsExactlyInAnyOrder(first, second, third);
    assertThat(Stream.of(first, second, third, current).map(IN_MEMORY::fileExists).toList())
        .containsExactly(false, false, false, true);
  }

  /** The value of the delete-after-commit property before and after a commit that drops files. */
  static Stream<Arguments> deleteAfterCommitTransitions() {
    return Stream.of(Arguments.of("false", "true", false), Arguments.of("true", "false", true));
  }

  @ParameterizedTest
  @MethodSource("deleteAfterCommitTransitions")
  public void updateTableFollowsTheDeleteAfterCommitSettingThatTheCommitStores(
      String before, String after, boolean droppedFilesRemain) {
    String first = metadataFile(0);
    IcebergRestCatalogService inMemory =
        inMemoryMetadataService(
            newTable(
                Map.of(
                    TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED,
                    before,
                    TableProperties.METADATA_PREVIOUS_VERSIONS_MAX,
                    "3")),
            first,
            TrackingFileIO::new);
    String second = commitProperty(inMemory, "1");
    String third = commitProperty(inMemory, "2");
    String current = commitProperty(inMemory, "3");

    commitProperties(
        inMemory,
        Map.of(
            TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED,
            after,
            TableProperties.METADATA_PREVIOUS_VERSIONS_MAX,
            "1"));

    assertThat(Stream.of(first, second, third).map(IN_MEMORY::fileExists).toList())
        .containsOnly(droppedFilesRemain);
    assertThat(IN_MEMORY.fileExists(current)).isTrue();
  }

  @Test
  public void updateTableDeletesNothingOnACommitThatChangesNothing() {
    String first = metadataFile(0);
    IcebergRestCatalogService inMemory =
        inMemoryMetadataService(
            newTable(DELETE_AFTER_COMMIT_KEEPING_ONE), first, TrackingFileIO::new);
    String current = commitProperty(inMemory, "1");

    inMemory.updateTable("cat", "ns", "tbl", new UpdateTableRequest(List.of(), List.of()));

    assertThat(metadataPointer.get()).isEqualTo(current);
    assertThat(Stream.of(first, current).map(IN_MEMORY::fileExists).toList())
        .containsExactly(true, true);
  }

  /** A commit that the repository rejects, and one whose outcome is unknown. */
  static Stream<Arguments> failedCommits() {
    return Stream.of(
        Arguments.of(new BaseException(ErrorCode.UPDATE_REQUIREMENT_CONFLICT, "conflict")),
        Arguments.of(new RuntimeException("connection reset")));
  }

  @ParameterizedTest
  @MethodSource("failedCommits")
  public void updateTableKeepsTheMetadataLogWhenTheCommitFails(RuntimeException failure) {
    String first = metadataFile(0);
    IcebergRestCatalogService inMemory =
        inMemoryMetadataService(
            newTable(DELETE_AFTER_COMMIT_KEEPING_ONE), first, TrackingFileIO::new);
    String second = commitProperty(inMemory, "1");
    String current = commitProperty(inMemory, "2");
    doThrow(failure)
        .when(tableRepository)
        .commitIcebergTable(any(), any(), any(), any(), any(), any(), any());

    assertThatThrownBy(() -> commitProperty(inMemory, "3")).isSameAs(failure);
    assertThat(Stream.of(first, second, current).map(IN_MEMORY::fileExists).toList())
        .containsExactly(false, true, true);
  }

  /**
   * Metadata log entries that are not Iceberg metadata files under {@link #TABLE_LOCATION}, and the
   * location each one names once normalized.
   */
  static Stream<Arguments> logEntriesToKeep() {
    return Stream.of(
        Arguments.of(
            "s3://bucket/table2/metadata/00000-a.metadata.json",
            "s3://bucket/table2/metadata/00000-a.metadata.json"),
        Arguments.of(
            "s3://bucket/table/../x/metadata/00000-a.metadata.json",
            "s3://bucket/x/metadata/00000-a.metadata.json"),
        Arguments.of(
            "s3a://bucket/table/metadata/00000-a.metadata.json",
            "s3a://bucket/table/metadata/00000-a.metadata.json"),
        Arguments.of("s3://bucket/table/data/x.parquet", "s3://bucket/table/data/x.parquet"),
        Arguments.of(
            "s3://bucket/table/data/x.parquet?/00000-a.metadata.json",
            "s3://bucket/table/data/x.parquet?/00000-a.metadata.json"),
        Arguments.of(
            "s3://bucket/table/data/x.parquet#/00000-a.metadata.json",
            "s3://bucket/table/data/x.parquet#/00000-a.metadata.json"),
        Arguments.of(
            "s3://bucket/table/metadata/00000-a.metadata.json?",
            "s3://bucket/table/metadata/00000-a.metadata.json?"),
        Arguments.of(
            "s3://bucket/table/metadata/00000-a.metadata.json#",
            "s3://bucket/table/metadata/00000-a.metadata.json#"));
  }

  @ParameterizedTest
  @MethodSource("logEntriesToKeep")
  public void updateTableDeletesOnlyDroppedMetadataFilesInsideTheTableLocation(
      String logEntry, String namedLocation) {
    String inside = metadataFile(0);
    addInMemoryFile(namedLocation);
    addInMemoryFile(inside);
    TableMetadata withLogEntry =
        TableMetadata.buildFrom(
                newTable(Map.of(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true")))
            .setPreviousFileLocation(logEntry)
            .setProperties(Map.of("k", "0"))
            .build();
    TableMetadata withBothEntries =
        TableMetadata.buildFrom(withLogEntry)
            .setPreviousFileLocation(inside)
            .setProperties(Map.of("k", "1"))
            .build();
    String base = metadataFile(1);
    IcebergRestCatalogService inMemory =
        inMemoryMetadataService(withBothEntries, base, TrackingFileIO::new);

    commitProperties(inMemory, Map.of(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"));

    assertThat(Stream.of(namedLocation, inside, base).map(IN_MEMORY::fileExists).toList())
        .containsExactly(true, false, true);
  }

  /** The spelling of {@link #SPELLED_FILE} that a commit drops, and the one it keeps. */
  static Stream<Arguments> spellingsOfOneFile() {
    String dotted = SPELLED_FILE.replace("/metadata/", "/metadata/./");
    return Stream.of(
        Arguments.of(dotted, SPELLED_FILE),
        Arguments.of(SPELLED_FILE, dotted),
        Arguments.of(SPELLED_FILE, SPELLED_FILE + "?"),
        Arguments.of(SPELLED_FILE, SPELLED_FILE + "#"));
  }

  @ParameterizedTest
  @MethodSource("spellingsOfOneFile")
  public void updateTableKeepsADroppedLogEntryThatTheLogStillNamesWithAnotherSpelling(
      String dropped, String retained) {
    // Every object either spelling could name, and a file the commit also drops, which is deleted.
    List<String> named = List.of(SPELLED_FILE, SPELLED_FILE.replace("/metadata/", "/metadata/./"));
    String alsoDropped = TABLE_LOCATION + "/metadata/00000-b.metadata.json";
    Stream.concat(named.stream(), Stream.of(alsoDropped)).forEach(this::addInMemoryFile);
    TableMetadata withLog =
        newTable(Map.of(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true"));
    for (String entry : List.of(alsoDropped, dropped, retained)) {
      withLog =
          TableMetadata.buildFrom(withLog)
              .setPreviousFileLocation(entry)
              .setProperties(Map.of("k", entry))
              .build();
    }
    IcebergRestCatalogService inMemory =
        inMemoryMetadataService(withLog, metadataFile(3), TrackingFileIO::new);

    commitProperties(inMemory, Map.of(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "2"));

    assertThat(IN_MEMORY.fileExists(alsoDropped)).isFalse();
    assertThat(named).allMatch(IN_MEMORY::fileExists);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void updateTableSucceedsWhenTheCleanupFileIOFailsToOpenOrClose(boolean failToOpen) {
    String first = metadataFile(0);
    IcebergRestCatalogService inMemory =
        inMemoryMetadataService(
            newTable(DELETE_AFTER_COMMIT_KEEPING_ONE), first, TrackingFileIO::new);
    String second = commitProperty(inMemory, "1");
    FileIO failingToClose =
        new TrackingFileIO() {
          @Override
          public void close() {
            throw new IllegalStateException("close failed");
          }
        };
    // Only the cleanup, which runs after the metadata pointer moves, gets the failing FileIO.
    AtomicBoolean committed = new AtomicBoolean();
    doAnswer(
            invocation -> {
              committed.set(true);
              return metadataPointer.getAndSet(invocation.getArgument(4).toString());
            })
        .when(tableRepository)
        .commitIcebergTable(eq("cat"), eq("ns"), eq("tbl"), any(), any(), any(), any());
    when(fileOperations.getFileIO(any(), any()))
        .thenAnswer(
            invocation -> {
              if (!committed.get()) {
                return new TrackingFileIO();
              }
              if (failToOpen) {
                throw new IllegalStateException("no credentials");
              }
              return failingToClose;
            });

    String current = commitProperty(inMemory, "2");

    assertThat(current).isNotEqualTo(second);
    assertThat(IN_MEMORY.fileExists(first)).isEqualTo(failToOpen);
  }

  @Test
  public void updateTableSucceedsWhenDeletingADroppedMetadataFileFails() {
    String first = metadataFile(0);
    IcebergRestCatalogService inMemory =
        inMemoryMetadataService(
            newTable(Map.of(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true")),
            first,
            TrackingFileIO::new);
    String second = commitProperty(inMemory, "1");
    String third = commitProperty(inMemory, "2");
    undeletableFiles.add(first);

    commitProperties(inMemory, Map.of(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"));

    String current = metadataPointer.get();
    assertThat(current).isNotEqualTo(third);
    assertThat(Stream.of(first, second, third, current).map(IN_MEMORY::fileExists).toList())
        .containsExactly(true, false, true, true);
  }

  private static TableMetadata newTable(Map<String, String> properties) {
    return TableMetadata.newTableMetadata(
        SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, properties);
  }

  private static String metadataFile(int version) {
    return String.format(
        "%s/metadata/%05d-%s.metadata.json", TABLE_LOCATION, version, UUID.randomUUID());
  }

  private void addInMemoryFile(String path) {
    inMemoryFiles.add(path);
    IN_MEMORY.addFile(path, new byte[] {1});
  }

  /**
   * Returns a service that keeps metadata files in {@link #IN_MEMORY} through the FileIOs that
   * {@code fileIOs} makes, for a table whose current metadata {@code metadata} is written at {@code
   * metadataLocation}. The table's metadata pointer is {@link #metadataPointer}, which a successful
   * commit moves.
   */
  private IcebergRestCatalogService inMemoryMetadataService(
      TableMetadata metadata, String metadataLocation, Supplier<FileIO> fileIOs) {
    when(fileOperations.getFileIO(any())).thenAnswer(invocation -> fileIOs.get());
    when(fileOperations.getFileIO(any(), any())).thenAnswer(invocation -> fileIOs.get());
    MetadataService inMemoryMetadata = new MetadataService(fileOperations);
    inMemoryMetadata.writeTableMetadata(
        metadata, NormalizedURL.from(metadataLocation), NormalizedURL.from(TABLE_LOCATION));
    metadataPointer.set(metadataLocation);
    when(tableRepository.getNativeIcebergTableState("cat", "ns", "tbl"))
        .thenAnswer(
            invocation ->
                new TableRepository.IcebergTableState(
                    UUID.randomUUID(),
                    DataSourceFormat.ICEBERG,
                    metadataPointer.get(),
                    TABLE_LOCATION));
    doAnswer(invocation -> metadataPointer.getAndSet(invocation.getArgument(4).toString()))
        .when(tableRepository)
        .commitIcebergTable(eq("cat"), eq("ns"), eq("tbl"), any(), any(), any(), any());
    return new IcebergRestCatalogService(
        authorizer, tableConfigService, inMemoryMetadata, repositories, serverProperties);
  }

  /** Commits a new value of one table property and returns the table's metadata location. */
  private String commitProperty(IcebergRestCatalogService icebergService, String value) {
    return commitProperties(icebergService, Map.of("k", value));
  }

  /** Commits {@code properties} and returns the table's metadata location. */
  private String commitProperties(
      IcebergRestCatalogService icebergService, Map<String, String> properties) {
    icebergService.updateTable(
        "cat",
        "ns",
        "tbl",
        new UpdateTableRequest(List.of(), List.of(new MetadataUpdate.SetProperties(properties))));
    return metadataPointer.get();
  }

  /**
   * An {@link InMemoryFileIO} that records the files it writes, so they can be removed from the
   * shared store, and fails to delete {@link #undeletableFiles}.
   */
  private class TrackingFileIO extends InMemoryFileIO {
    @Override
    public OutputFile newOutputFile(String path) {
      inMemoryFiles.add(path);
      return super.newOutputFile(path);
    }

    @Override
    public void deleteFile(String path) {
      if (undeletableFiles.contains(path)) {
        throw new IllegalStateException("storage unavailable");
      }
      super.deleteFile(path);
    }
  }

  /**
   * A {@link TrackingFileIO} that deletes only in bulk, as an object store batch delete does, and
   * records each bulk call in {@link #bulkDeletes}.
   */
  private class BulkOnlyFileIO extends TrackingFileIO implements SupportsBulkOperations {
    @Override
    public void deleteFile(String path) {
      throw new UnsupportedOperationException("bulk deletes only");
    }

    @Override
    public void deleteFiles(Iterable<String> paths) {
      List<String> batch = new ArrayList<>();
      paths.forEach(batch::add);
      bulkDeletes.add(batch);
      batch.forEach(super::deleteFile);
    }
  }

  /** The commit an Iceberg client sends to finish a staged create of an external table. */
  private static UpdateTableRequest stagedCreateCommit() {
    return stagedCreateCommit(Map.of());
  }

  /** {@link #stagedCreateCommit()} of a table with {@code properties}. */
  private static UpdateTableRequest stagedCreateCommit(Map<String, String> properties) {
    TableMetadata staged =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), TABLE_LOCATION, properties);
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

  @ParameterizedTest
  @ValueSource(strings = {"staged create", "create", "staged create commit"})
  public void externalCreateChecksTheLocationBeforeWritingThere(String create) {
    BaseException rejection = new BaseException(ErrorCode.INVALID_ARGUMENT, "too long");
    doThrow(rejection)
        .when(tableRepository)
        .validateExternalTableLocation(
            "cat", "ns", "tbl", NormalizedURL.from(TABLE_LOCATION), DataSourceFormat.ICEBERG);
    CreateTableRequest.Builder request =
        CreateTableRequest.builder()
            .withName("tbl")
            .withSchema(SCHEMA)
            .withLocation(TABLE_LOCATION);
    ThrowingCallable call =
        switch (create) {
          case "staged create" ->
              () -> service.createTable("cat", "ns", request.stageCreate().build());
          case "create" -> () -> service.createTable("cat", "ns", request.build());
          default -> () -> service.updateTable("cat", "ns", "tbl", stagedCreateCommit());
        };

    assertThatThrownBy(call).isSameAs(rejection);
    verify(metadataService, never()).prepareTableLocation(any(), any());
    verify(metadataService, never()).writeTableMetadata(any(), any(), any());
  }

  @Test
  public void managedCreateChecksTheStagingLocationForIcebergFiles() {
    BaseException rejection = new BaseException(ErrorCode.INVALID_ARGUMENT, "too long");
    when(stagingTableRepository.createStagingTable(any(), any())).thenThrow(rejection);
    CreateTableRequest request =
        CreateTableRequest.builder().withName("tbl").withSchema(SCHEMA).build();

    assertThatThrownBy(() -> service.createTable("cat", "ns", request)).isSameAs(rejection);
    verify(stagingTableRepository)
        .createStagingTable(any(), eq(StorageLimits.Extent.ICEBERG_TABLE));
  }

  /** Makes the repository register the external table {@code cat.ns.tbl} at TABLE_LOCATION. */
  private void stubCreatedTable() {
    String schemaId = UUID.randomUUID().toString();
    when(tableRepository.createTableForIceberg(any(), any()))
        .thenReturn(
            new TableInfo()
                .tableId(UUID.randomUUID().toString())
                .catalogName("cat")
                .schemaName("ns")
                .name("tbl")
                .storageLocation(TABLE_LOCATION));
    when(schemaRepository.getSchema("cat.ns")).thenReturn(new SchemaInfo().schemaId(schemaId));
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
