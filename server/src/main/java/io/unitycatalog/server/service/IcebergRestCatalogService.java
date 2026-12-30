package io.unitycatalog.server.service;

import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.EXTERNAL_LOCATION;
import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static io.unitycatalog.server.model.SecurableType.TABLE;
import static io.unitycatalog.server.service.credential.CredentialContext.READ_ONLY;
import static io.unitycatalog.server.service.credential.CredentialContext.READ_WRITE;

import com.google.common.hash.Hashing;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.ResponseHeaders;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.ExceptionHandlerFunction;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Head;
import com.linecorp.armeria.server.annotation.Header;
import com.linecorp.armeria.server.annotation.HttpResult;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Post;
import com.linecorp.armeria.server.annotation.ProducesJson;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeKey;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.exception.IcebergRestExceptionHandler;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.CreateStagingTable;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.ListSchemasResponse;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.StagingTableInfo;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.persist.CatalogRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.SchemaRepository;
import io.unitycatalog.server.persist.StagingTableRepository;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.TableRepository.IcebergTablePage;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.RegistrationStorage;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.LocalStorageLocationValidator;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.service.iceberg.IcebergCommitLocationExtractor;
import io.unitycatalog.server.service.iceberg.IcebergCommitTableTypeExtractor;
import io.unitycatalog.server.service.iceberg.IcebergCreateTableTypeExtractor;
import io.unitycatalog.server.service.iceberg.IcebergNamespaceLocationExtractor;
import io.unitycatalog.server.service.iceberg.IcebergRenameSourceSchemaExtractor;
import io.unitycatalog.server.service.iceberg.IcebergSchemaConverter;
import io.unitycatalog.server.service.iceberg.IcebergStagedCreateExtractor;
import io.unitycatalog.server.service.iceberg.MetadataService;
import io.unitycatalog.server.service.iceberg.TableConfigService;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.CooperativeDeadline;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RetryableValidationException;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.ServiceFailureException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.RESTCatalogProperties;
import org.apache.iceberg.rest.RESTCatalogProperties.SnapshotMode;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.CreateNamespaceResponse;
import org.apache.iceberg.rest.responses.GetNamespaceResponse;
import org.apache.iceberg.rest.responses.ImmutableLoadCredentialsResponse;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadViewResponse;
import org.apache.iceberg.rest.responses.UpdateNamespacePropertiesResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IcebergRestCatalogService extends AuthorizedService implements RegisteredService {

  private static final Logger LOGGER = LoggerFactory.getLogger(IcebergRestCatalogService.class);

  private static final String PREFIX_BASE = "catalogs/";

  /** The namespace property Iceberg clients send a namespace's comment in. */
  private static final String NAMESPACE_COMMENT = "comment";

  /** Query-parameter spellings of a boolean, lowercased; the set Armeria itself converts. */
  private static final Set<String> BOOLEAN_SPELLINGS = Set.of("true", "false", "1", "0");

  /** Stands in for the table location while a create request's metadata is validated. */
  private static final String VALIDATION_LOCATION = "file:/unitycatalog-create-validation";

  private static final List<Endpoint> READ_ENDPOINTS =
      List.of(
          Endpoint.V1_LIST_NAMESPACES,
          Endpoint.V1_LOAD_NAMESPACE,
          Endpoint.V1_NAMESPACE_EXISTS,
          Endpoint.V1_TABLE_EXISTS,
          Endpoint.V1_LOAD_TABLE,
          Endpoint.V1_TABLE_CREDENTIALS,
          Endpoint.V1_LOAD_VIEW,
          Endpoint.V1_REPORT_METRICS,
          Endpoint.V1_LIST_TABLES);

  private static final List<Endpoint> WRITE_ENDPOINTS =
      List.of(
          Endpoint.V1_CREATE_NAMESPACE,
          Endpoint.V1_DELETE_NAMESPACE,
          Endpoint.V1_UPDATE_NAMESPACE,
          Endpoint.V1_CREATE_TABLE,
          Endpoint.V1_REGISTER_TABLE,
          Endpoint.V1_UPDATE_TABLE,
          Endpoint.V1_DELETE_TABLE,
          Endpoint.create("POST", "/v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister"),
          Endpoint.V1_RENAME_TABLE);

  private final TableConfigService tableConfigService;
  private final MetadataService metadataService;
  private final CatalogRepository catalogRepository;
  private final SchemaRepository schemaRepository;
  private final StagingTableRepository stagingTableRepository;
  private final TableRepository tableRepository;
  private final ExternalLocationUtils externalLocationUtils;
  private final FileOperations fileOperations;

  @Override
  public ExceptionHandlerFunction exceptionHandler() {
    return IcebergRestExceptionHandler.INSTANCE;
  }

  public IcebergRestCatalogService(
      UnityCatalogAuthorizer authorizer,
      TableConfigService tableConfigService,
      MetadataService metadataService,
      Repositories repositories,
      ServerProperties serverProperties) {
    super(authorizer, repositories, serverProperties);
    this.tableConfigService = tableConfigService;
    this.metadataService = metadataService;
    this.catalogRepository = repositories.getCatalogRepository();
    this.schemaRepository = repositories.getSchemaRepository();
    this.stagingTableRepository = repositories.getStagingTableRepository();
    this.tableRepository = repositories.getTableRepository();
    this.externalLocationUtils = repositories.getExternalLocationUtils();
    this.fileOperations = repositories.getFileOperations();
  }

  // Config APIs

  @Get("/v1/config")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.GET_CATALOG)
  @AuthorizeResourceKey(METASTORE)
  public ConfigResponse config(
      @Param("warehouse") @AuthorizeResourceKey(CATALOG) Optional<String> catalogOpt) {
    String catalog =
        catalogOpt.orElseThrow(
            () -> new BadRequestException("Must supply a proper catalog in warehouse property."));

    // The prefix below only leads anywhere if the catalog exists. Per the REST spec a warehouse
    // that does not is a 404 here, rather than a config whose every later request fails.
    catalogRepository.getCatalog(catalog);

    // set catalog prefix
    return ConfigResponse.builder()
        .withOverride("prefix", PREFIX_BASE + catalog)
        .withEndpoints(
            serverProperties.isIcebergTableEnabled()
                ? Stream.concat(READ_ENDPOINTS.stream(), WRITE_ENDPOINTS.stream())
                    .filter(
                        endpoint ->
                            endpoint != Endpoint.V1_REGISTER_TABLE
                                || serverProperties.isManagedTableEnabled())
                    .toList()
                : READ_ENDPOINTS)
        .build();
  }

  // Namespace APIs

  @Get("/v1/catalogs/{catalog}/namespaces")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.GET_SCHEMA)
  @ResponseAuthorizeFilter
  @AuthorizeResourceKey(METASTORE)
  public ListNamespacesResponse listNamespaces(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("parent") Optional<String> parent,
      @Param("pageToken") Optional<String> pageToken,
      @Param("pageSize") Optional<String> pageSize) {
    if (parent.isPresent() && !parent.get().isEmpty()) {
      // Nested namespaces are not supported, so a parent yields no child namespaces. The parent is
      // still resolved rather than assumed: per the REST spec, listing under a namespace that does
      // not exist is a 404, which an empty list would hide from the client.
      schemaRepository.getSchema(String.join(".", catalog, parent.get()));
      // Nothing to list, but @ResponseAuthorizeFilter still requires the filter to have run.
      applyResponseFilter(SCHEMA, List.of());
      return ListNamespacesResponse.builder().build();
    }

    // Without pageToken the whole listing is the answer, so the repository's token is followed to
    // the end here and the answer says nothing about pages. With it, one page is the answer and the
    // client follows the token itself. Each page is filtered to the schemas the caller can read, so
    // a page can hold fewer than pageSize, or none, while its token still leads on.
    ListNamespacesResponse.Builder listed = ListNamespacesResponse.builder();
    Optional<String> cursor = pageToken.flatMap(IcebergRestCatalogService::requestedCursor);
    Optional<Integer> pageOf = pageToken.map(requested -> requestedPageSize(pageSize));
    Optional<String> nextPage;
    do {
      ListSchemasResponse page = schemaRepository.listSchemas(catalog, pageOf, cursor);
      List<SchemaInfo> schemas = page.getSchemas();
      assert schemas != null;
      applyResponseFilter(SCHEMA, schemas);
      schemas.forEach(schema -> listed.add(Namespace.of(schema.getName())));
      nextPage = nextPageToken(page.getNextPageToken());
      cursor = nextPage;
    } while (pageToken.isEmpty() && cursor.isPresent());
    return listed.nextPageToken(nextPage.orElse(null)).build();
  }

  @Head("/v1/catalogs/{catalog}/namespaces/{namespace}")
  @AuthorizeExpression(AuthorizeExpressions.GET_SCHEMA)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse namespaceExists(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace) {
    // Without a route of its own, this HEAD was served by the GET below, which answered 200 and
    // described a body a HEAD response must not carry. The REST spec answers it with 204.
    schemaRepository.getSchema(String.join(".", catalog, namespace));
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  @Get("/v1/catalogs/{catalog}/namespaces/{namespace}")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.GET_SCHEMA)
  @AuthorizeResourceKey(METASTORE)
  public GetNamespaceResponse getNamespace(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace) {
    String schemaFullName = String.join(".", catalog, namespace);
    SchemaInfo schemaInfo = schemaRepository.getSchema(schemaFullName);
    return GetNamespaceResponse.builder()
        .withNamespace(Namespace.of(namespace))
        .setProperties(namespaceProperties(schemaInfo))
        .build();
  }

  /**
   * Creates a schema. Like Spark's {@code CREATE NAMESPACE ... COMMENT ... LOCATION}, the {@code
   * comment} and {@code location} properties are the schema's comment and storage root, not plain
   * properties; a location is authorized as UC REST {@code createSchema} authorizes a {@code
   * storage_root}.
   */
  @Post("/v1/catalogs/{catalog}/namespaces")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.CREATE_SCHEMA_WITH_STORAGE_ROOT)
  @AuthorizeResourceKey(METASTORE)
  public CreateNamespaceResponse createNamespace(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @AuthorizeResourceKey(
              value = EXTERNAL_LOCATION,
              extractor = IcebergNamespaceLocationExtractor.class)
          @AuthorizeKey(key = "storage_root", extractor = IcebergNamespaceLocationExtractor.class)
          CreateNamespaceRequest request) {
    serverProperties.checkIcebergTableEnabled();
    request.validate();
    if (request.namespace().levels().length != 1) {
      throw new BadRequestException("Nested namespaces are not supported: %s", request.namespace());
    }
    String schemaName = request.namespace().level(0);
    Map<String, String> properties = new HashMap<>(request.properties());
    properties.remove(IcebergNamespaceLocationExtractor.LOCATION);
    validateNamespaceComment(properties.get(NAMESPACE_COMMENT));
    CreateSchema createSchema =
        new CreateSchema()
            .name(schemaName)
            .catalogName(catalog)
            .comment(properties.remove(NAMESPACE_COMMENT))
            .storageRoot(IcebergNamespaceLocationExtractor.location(request))
            .properties(properties);
    SchemaInfo schemaInfo = schemaRepository.createSchema(createSchema);
    CatalogInfo catalogInfo = catalogRepository.getCatalog(catalog);
    initializeHierarchicalAuthorization(schemaInfo.getSchemaId(), catalogInfo.getId());
    return CreateNamespaceResponse.builder()
        .withNamespace(request.namespace())
        .setProperties(namespaceProperties(schemaInfo))
        .build();
  }

  /**
   * Applies the Iceberg API's limits on a namespace comment: no NUL character, and at most {@link
   * SchemaInfoDAO#MAX_COMMENT_LENGTH} UTF-16 code units. The comment is written to the schema's
   * comment column rather than as a property, so the property checks do not cover it. These are
   * limits of this API, not of what each database can store: a schema comment set through the UC
   * REST API is not checked here, so there H2 keeps a NUL character, PostgreSQL fails on one with a
   * server error, and MySQL keeps a longer comment (see docs/usage/api/iceberg.md).
   */
  private static void validateNamespaceComment(String comment) {
    if (comment == null) {
      return;
    }
    if (comment.indexOf('\0') >= 0) {
      throw new BadRequestException("Namespace comment cannot contain the NUL character (\\u0000)");
    }
    if (comment.length() > SchemaInfoDAO.MAX_COMMENT_LENGTH) {
      throw new BadRequestException(
          "Namespace comment cannot be longer than %s UTF-16 code units",
          SchemaInfoDAO.MAX_COMMENT_LENGTH);
    }
  }

  /** A schema's properties as an Iceberg namespace's: with its comment and storage root. */
  private static Map<String, String> namespaceProperties(SchemaInfo schemaInfo) {
    Map<String, String> properties =
        schemaInfo.getProperties() == null
            ? new HashMap<>()
            : new HashMap<>(schemaInfo.getProperties());
    // A location property written before locations became storage roots names no storage root.
    properties.remove(IcebergNamespaceLocationExtractor.LOCATION);
    Optional.ofNullable(schemaInfo.getComment())
        .ifPresent(comment -> properties.put(NAMESPACE_COMMENT, comment));
    Optional.ofNullable(schemaInfo.getStorageRoot())
        .ifPresent(root -> properties.put(IcebergNamespaceLocationExtractor.LOCATION, root));
    return properties;
  }

  @Delete("/v1/catalogs/{catalog}/namespaces/{namespace}")
  @AuthorizeExpression(AuthorizeExpressions.DELETE_SCHEMA)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse dropNamespace(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace) {
    serverProperties.checkIcebergTableEnabled();
    List<DeletedResource> deleted;
    try {
      deleted = schemaRepository.deleteSchema(String.join(".", catalog, namespace), false);
    } catch (BaseException failure) {
      if (failure.getErrorCode() == ErrorCode.FAILED_PRECONDITION) {
        // A schema that still holds objects is a failed precondition to the repository, which is a
        // 400; the REST spec answers a namespace that is not empty with 409.
        throw new NamespaceNotEmptyException("Namespace is not empty: %s", namespace);
      }
      throw failure;
    }
    clearDeletedResourceAuthorizations(deleted);
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  @Post("/v1/catalogs/{catalog}/namespaces/{namespace}/properties")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.UPDATE_SCHEMA)
  @AuthorizeResourceKey(METASTORE)
  public UpdateNamespacePropertiesResponse updateNamespaceProperties(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      UpdateNamespacePropertiesRequest request) {
    serverProperties.checkIcebergTableEnabled();
    // Iceberg's own request rejects a key asked to be both set and removed.
    request.validate();
    // The request is read field by field, so JSON nulls reach here: a null update value would
    // clear the key, and a null removal key would fail as a 500.
    if (request.updates().containsValue(null) || request.removals().contains(null)) {
      throw new BadRequestException(
          "Namespace property update values and removal keys must not be null");
    }
    validateNamespaceComment(request.updates().get(NAMESPACE_COMMENT));
    // The location is the schema's storage root, which Unity Catalog cannot move; the repository
    // refuses to change it once it has read the schema, so a missing namespace is a 404 first.
    SchemaRepository.PropertyChanges changes =
        schemaRepository.applyPropertyChanges(
            String.join(".", catalog, namespace),
            request.updates(),
            request.removals(),
            NAMESPACE_COMMENT,
            IcebergNamespaceLocationExtractor.LOCATION);
    return UpdateNamespacePropertiesResponse.builder()
        .addUpdated(changes.updated())
        .addRemoved(changes.removed())
        .addMissing(changes.missing())
        .build();
  }

  // Table APIs

  @Head("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}")
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse tableExists(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @Param("table") @AuthorizeResourceKey(TABLE) String table) {
    TableRepository.IcebergTableState state =
        tableRepository.getIcebergTableState(catalog, namespace, table);
    if (state.metadataLocation() == null) {
      throw new NoSuchTableException("Table does not exist: %s", namespace + "." + table);
    }
    // The REST spec answers this HEAD with 204 and no content. Answering 200 also had Armeria
    // describe a body ("200 OK", Content-Length: 6) that a HEAD response must not carry.
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  @Get("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public HttpResult<LoadTableResponse> loadTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @Param("table") @AuthorizeResourceKey(TABLE) String table,
      @Param(RESTCatalogProperties.SNAPSHOTS_QUERY_PARAMETER) Optional<String> snapshots,
      @Header("if-none-match") Optional<String> ifNoneMatch) {
    TableRepository.IcebergTableState state =
        tableRepository.getIcebergTableState(catalog, namespace, table);
    if (state.metadataLocation() == null) {
      throw new NoSuchTableException("Table does not exist: %s", namespace + "." + table);
    }
    boolean refsOnly = refsOnly(snapshots);
    Set<CredentialContext.Privilege> credentialPrivileges = getLoadCredentialPrivileges(state);

    // A caller holding this tag already has what this request would return, so answer it without
    // reading the metadata file at all.
    String etag = metadataETag(state.metadataLocation(), refsOnly, credentialPrivileges);
    if (holdsETag(ifNoneMatch, etag)) {
      return HttpResult.of(ResponseHeaders.of(HttpStatus.NOT_MODIFIED, HttpHeaderNames.ETAG, etag));
    }

    NormalizedURL tableLocation = NormalizedURL.from(state.storageLocation());
    TableMetadata tableMetadata =
        metadataService.readTableMetadata(
            NormalizedURL.from(state.metadataLocation()), tableLocation);
    if (refsOnly) {
      tableMetadata =
          TableMetadata.buildFrom(tableMetadata)
              .withMetadataLocation(tableMetadata.metadataFileLocation())
              .suppressHistoricalSnapshots()
              .build();
    }
    Map<String, String> config =
        credentialPrivileges.isEmpty()
            ? Map.of()
            : tableConfigService.getTableConfig(
                tableLocation,
                credentialPrivileges,
                credentialsEndpoint(catalog, namespace, table));

    return HttpResult.of(
        ResponseHeaders.builder(HttpStatus.OK)
            .contentType(MediaType.JSON)
            .add(HttpHeaderNames.ETAG, etag)
            .build(),
        LoadTableResponse.builder().withTableMetadata(tableMetadata).addAllConfig(config).build());
  }

  @Get("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/credentials")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.VEND_ICEBERG_TABLE_CREDENTIAL)
  @AuthorizeResourceKey(METASTORE)
  public LoadCredentialsResponse loadCredentials(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @Param("table") @AuthorizeResourceKey(TABLE) String table) {
    TableRepository.IcebergTableState state =
        tableRepository.getIcebergTableState(catalog, namespace, table);
    if (state.metadataLocation() == null) {
      throw new NoSuchTableException("Table does not exist: %s", namespace + "." + table);
    }

    Set<CredentialContext.Privilege> credentialPrivileges = getLoadCredentialPrivileges(state);
    if (credentialPrivileges.isEmpty()) {
      throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
    }
    NormalizedURL tableLocation = NormalizedURL.from(state.storageLocation());
    Map<String, String> config =
        tableConfigService.getTableConfig(
            tableLocation, credentialPrivileges, credentialsEndpoint(catalog, namespace, table));
    if (config.isEmpty()) {
      // A local (file://) table vends nothing. The response is a list, so answer an empty one:
      // Iceberg's own Credential type rejects an empty config.
      return ImmutableLoadCredentialsResponse.builder().build();
    }
    return ImmutableLoadCredentialsResponse.builder()
        .addCredentials(
            ImmutableCredential.builder().prefix(tableLocation.toString()).config(config).build())
        .build();
  }

  /**
   * Renews access to the staged location of a managed staged create, whose table is not registered
   * until the create commits. Only the staging table's owner may call it, with the same catalog and
   * schema usage checks as {@code loadCredentials}, and the access is always READ_WRITE so the
   * transaction can write.
   *
   * <p>It renews only until the create commits. After the commit, or once the table is dropped, it
   * answers 404 {@code NoSuchTableException}. A client keeps the refresh endpoint it got from the
   * stage-create response, since the Iceberg Java client does not take config from a commit
   * response, so it must load the committed table again to renew through the table's own {@code
   * loadCredentials} endpoint.
   *
   * <p>This route is a Unity Catalog extension outside the Iceberg REST spec and is not listed in
   * the advertised {@code endpoints}. The server hands it to the client only as the refresh
   * endpoint in the stage-create response config ({@code client.refresh-credentials-endpoint},
   * {@code adls.refresh-credentials-endpoint} or {@code gcs.oauth2.refresh-credentials-endpoint});
   * clients should not construct or call it on their own.
   *
   * @param tableId the staging table's ID, as carried in the handed-out endpoint
   * @return the access configuration for the staged location
   */
  @Get("/v1/staging-tables/{table_id}/credentials")
  @ProducesJson
  @AuthorizeExpression(
      """
      #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
      #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
      #authorize(#principal, #table, OWNER)
      """)
  public LoadCredentialsResponse loadStagingTableCredentials(
      @Param("table_id") @AuthorizeResourceKey(TABLE) String tableId) {
    NormalizedURL stagingLocation =
        stagingTableRepository.getUncommittedStagingLocation(UUID.fromString(tableId));
    Map<String, String> config =
        tableConfigService.getTableConfig(
            stagingLocation, READ_WRITE, stagingTableCredentialsEndpoint(tableId));
    if (config.isEmpty()) {
      return ImmutableLoadCredentialsResponse.builder().build();
    }
    return ImmutableLoadCredentialsResponse.builder()
        .addCredentials(
            ImmutableCredential.builder().prefix(stagingLocation.toString()).config(config).build())
        .build();
  }

  private static String stagingTableCredentialsEndpoint(String stagingTableId) {
    return "v1/staging-tables/%s/credentials".formatted(stagingTableId);
  }

  /**
   * Renews access to the location of an external staged create, whose table is not registered until
   * the create commits. An external staged create has no staging row, so the call is not tied to
   * the stage-create call: it is authorized as creating the table at the location ({@link
   * AuthorizeExpressions#CREATE_EXTERNAL_TABLE}) and runs the location checks of {@link
   * #createTable}, so any caller who could stage the same create can renew. The access is always
   * READ_WRITE so the transaction can write.
   *
   * <p>It renews only until the create commits. After the commit the table name is taken, so this
   * endpoint answers 409 {@code AlreadyExistsException}. With authorization on, the committed table
   * also overlaps the location, so the call is denied with 403 before the handler runs. A client
   * keeps the refresh endpoint it got from the stage-create response, since the Iceberg Java client
   * does not take config from a commit response, so it must load the committed table again to renew
   * through the table's own {@code loadCredentials} endpoint.
   *
   * <p>This route is a Unity Catalog extension outside the Iceberg REST spec and is not listed in
   * the advertised {@code endpoints}. The server hands it to the client only as the refresh
   * endpoint in the stage-create response config ({@code client.refresh-credentials-endpoint},
   * {@code adls.refresh-credentials-endpoint} or {@code gcs.oauth2.refresh-credentials-endpoint});
   * clients should not construct or call it on their own.
   *
   * @param catalog the catalog the table will be registered in
   * @param namespace the schema the table will be registered in
   * @param table the table name the staged create will commit
   * @param location the external table location, as carried in the handed-out endpoint
   * @return the access configuration for the staged location
   */
  @Get("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/staged-credentials")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.CREATE_EXTERNAL_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public LoadCredentialsResponse loadExternalStagedTableCredentials(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @Param("table") String table,
      @Param("location") @AuthorizeResourceKey(EXTERNAL_LOCATION) String location) {
    serverProperties.checkIcebergTableEnabled();
    // Without a "/" the authorization above reads the value as an external location name.
    if (!location.contains("/")) {
      throw new BadRequestException("Invalid storage location: %s", location);
    }
    NormalizedURL normalizedLocation = NormalizedURL.from(location);
    checkExternalTableLocation(catalog, namespace, table, normalizedLocation);
    String endpoint =
        externalStagedCredentialsEndpoint(catalog, namespace, table, normalizedLocation);
    Map<String, String> config =
        tableConfigService.getTableConfig(normalizedLocation, READ_WRITE, endpoint);
    if (config.isEmpty()) {
      return ImmutableLoadCredentialsResponse.builder().build();
    }
    return ImmutableLoadCredentialsResponse.builder()
        .addCredentials(
            ImmutableCredential.builder()
                .prefix(normalizedLocation.toString())
                .config(config)
                .build())
        .build();
  }

  /**
   * Checks an external table location before the server writes there or vends access to it. The
   * response carries access to the location, so it gets the checks temporary path credentials get.
   *
   * @param catalog the catalog the table will be registered in
   * @param namespace the schema the table will be registered in
   * @param table the table name
   * @param location the normalized external table location
   */
  private void checkExternalTableLocation(
      String catalog, String namespace, String table, NormalizedURL location) {
    LocalStorageLocationValidator.validateLocalLocation(
        location, serverProperties, externalLocationUtils);
    tableRepository.validateExternalTableLocation(
        catalog, namespace, table, location, DataSourceFormat.ICEBERG);
    externalLocationUtils.validatePathAccess(location);
  }

  private static String externalStagedCredentialsEndpoint(
      String catalog, String namespace, String table, NormalizedURL location) {
    return "v1/%s%s/namespaces/%s/tables/%s/staged-credentials?location=%s"
        .formatted(
            PREFIX_BASE,
            catalog,
            RESTUtil.encodeString(namespace),
            RESTUtil.encodeString(table),
            RESTUtil.encodeString(location.toString()));
  }

  /**
   * Path of a table's loadCredentials endpoint, relative to the catalog URI, which is how Iceberg's
   * clients resolve it. Handed to clients in a table's config so they can renew vended credentials
   * before the storage session behind them expires; without it a client holding a table loses
   * access when that session ends.
   */
  private static String credentialsEndpoint(String catalog, String namespace, String table) {
    return "v1/%s%s/namespaces/%s/tables/%s/credentials"
        .formatted(
            PREFIX_BASE, catalog, RESTUtil.encodeString(namespace), RESTUtil.encodeString(table));
  }

  /**
   * Credential permissions for {@link #loadTable} and {@link #loadCredentials}. Metadata grants
   * alone return an empty set. Non-native (UniForm) tables are read-only; native tables get
   * READ_WRITE for table {@code OWNER} or {@code SELECT}+{@code MODIFY}, else READ. (Auth off:
   * principal is null but {@code AllowingAuthorizer} grants all.)
   */
  Set<CredentialContext.Privilege> getLoadCredentialPrivileges(
      TableRepository.IcebergTableState state) {
    UUID principalId = userRepository.findPrincipalId();
    if (serverProperties.isAuthorizationEnabled()) {
      Map<SecurableType, UUID> resourceIds =
          keyMapper.mapResourceKeys(Map.of(TABLE, state.tableId().toString(), METASTORE, ""));
      // Missing read access gives loadTable a metadata-only response.
      // Check cached permissions directly to avoid UnityAccessEvaluator's policy refresh.
      boolean canRead =
          authorizer.authorizeAny(
                  principalId,
                  CATALOG,
                  resourceIds.get(CATALOG),
                  Privileges.OWNER,
                  Privileges.USE_CATALOG)
              && authorizer.authorizeAny(
                  principalId,
                  SCHEMA,
                  resourceIds.get(SCHEMA),
                  Privileges.OWNER,
                  Privileges.USE_SCHEMA)
              && authorizer.authorizeAny(
                  principalId, TABLE, state.tableId(), Privileges.OWNER, Privileges.SELECT);
      // With strict checks disabled, metastore/catalog owners, schema owners with USE_CATALOG,
      // and MODIFY holders with both usage grants also qualify for credentials.
      // TODO(#2024): Remove with the strict-privilege flag.
      boolean legacyAccess =
          !serverProperties.isStrictPrivilegeChecksEnabled()
              && (authorizer.authorize(
                      principalId, METASTORE, resourceIds.get(METASTORE), Privileges.OWNER)
                  || authorizer.authorize(
                      principalId, CATALOG, resourceIds.get(CATALOG), Privileges.OWNER)
                  || (authorizer.authorize(
                          principalId, CATALOG, resourceIds.get(CATALOG), Privileges.USE_CATALOG)
                      && (authorizer.authorize(
                              principalId, SCHEMA, resourceIds.get(SCHEMA), Privileges.OWNER)
                          || (authorizer.authorize(
                                  principalId,
                                  SCHEMA,
                                  resourceIds.get(SCHEMA),
                                  Privileges.USE_SCHEMA)
                              && authorizer.authorize(
                                  principalId, TABLE, state.tableId(), Privileges.MODIFY)))));
      if (!canRead && !legacyAccess) {
        return Set.of();
      }
    }
    if (state.dataSourceFormat() != DataSourceFormat.ICEBERG) {
      return READ_ONLY;
    }
    // No need to check principalId==null:
    // 1. with auth off: AllowingAuthorizer allows READ_WRITE anyway even if it's null
    // 2. with auth on and principalId==null: It should have failed earlier before hitting here.
    boolean canWrite =
        authorizer.authorize(principalId, TABLE, state.tableId(), Privileges.OWNER)
            || authorizer.authorizeAll(
                principalId, TABLE, state.tableId(), Privileges.SELECT, Privileges.MODIFY);
    return canWrite ? READ_WRITE : READ_ONLY;
  }

  @Post("/v1/catalogs/{catalog}/namespaces/{namespace}/tables")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.CREATE_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public LoadTableResponse createTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @AuthorizeResourceKey(value = EXTERNAL_LOCATION, key = "location")
          @AuthorizeKey(key = "table_type", extractor = IcebergCreateTableTypeExtractor.class)
          CreateTableRequest request) {
    serverProperties.checkIcebergTableEnabled();
    request.validate();
    Map<String, String> properties = request.properties() == null ? Map.of() : request.properties();
    PartitionSpec spec = request.spec() == null ? PartitionSpec.unpartitioned() : request.spec();
    SortOrder writeOrder =
        request.writeOrder() == null ? SortOrder.unsorted() : request.writeOrder();
    // Built before the location is known so that metadata Iceberg rejects leaves no staging row.
    // Iceberg 1.12 requires a location for format v2 metadata, so a placeholder stands in;
    // setLocation below replaces it before anything is written.
    TableMetadata withoutLocation =
        rejectInvalidMetadata(
            () ->
                TableMetadata.newTableMetadata(
                    request.schema(), spec, writeOrder, VALIDATION_LOCATION, properties),
            /* retryStale= */ false);
    NormalizedURL location;
    TableType tableType;
    String stagingTableId = null;
    if (request.location() == null || request.location().isEmpty()) {
      StagingTableInfo stagingTable =
          stagingTableRepository.createStagingTable(
              new CreateStagingTable()
                  .name(request.name())
                  .catalogName(catalog)
                  .schemaName(namespace),
              StorageLimits.Extent.ICEBERG_TABLE);
      initializeHierarchicalAuthorization(
          stagingTable.getId(), schemaRepository.getSchemaIdOrThrow(catalog, namespace).toString());
      tableType = TableType.MANAGED;
      stagingTableId = stagingTable.getId();
      location = NormalizedURL.from(stagingTable.getStagingLocation());
    } else {
      tableType = TableType.EXTERNAL;
      location = NormalizedURL.from(request.location());
      checkExternalTableLocation(catalog, namespace, request.name(), location);
    }
    // The first build validated everything but the location, which setLocation only records.
    TableMetadata tableMetadata =
        TableMetadata.buildFrom(withoutLocation).setLocation(location.toString()).build();

    if (request.stageCreate()) {
      // The permanent table is not registered and no metadata file is written. Managed creates
      // retain their staging row so duplicate validation, temporary credentials, and later
      // lifecycle management use the same path as other managed tables.
      metadataService.prepareTableLocation(tableMetadata, location);
      // The table is not registered until the commit, so a staged create's credentials renew
      // through a staging-table endpoint (managed) or a staged-credentials endpoint (external)
      // instead of by name.
      String endpoint =
          stagingTableId == null
              ? externalStagedCredentialsEndpoint(catalog, namespace, request.name(), location)
              : stagingTableCredentialsEndpoint(stagingTableId);
      return LoadTableResponse.builder()
          .withTableMetadata(tableMetadata)
          .addAllConfig(tableConfigService.getTableConfig(location, READ_WRITE, endpoint))
          .build();
    }

    return finalizeIcebergTableCreation(
        catalog, namespace, request.name(), tableType, tableMetadata, false);
  }

  /** Adopts an existing Iceberg table in place, including managed-table deletion semantics. */
  @Post("/v1/catalogs/{catalog}/namespaces/{namespace}/register")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.CREATE_STAGING_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public LoadTableResponse registerTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      RegisterTableRequest request) {
    serverProperties.checkIcebergTableEnabled();
    serverProperties.checkManagedTableEnabled();
    request.validate();
    if (request.overwrite()) {
      throw new BadRequestException("Registering with overwrite=true is not supported.");
    }
    schemaRepository.getSchemaIdOrThrow(catalog, namespace);
    if (ucTableExists(catalog, namespace, request.name())) {
      throw new AlreadyExistsException("Table already exists: %s.%s", namespace, request.name());
    }
    NormalizedURL metadataLocation =
        MetadataService.registrationMetadataLocation(request.metadataLocation());
    RegistrationStorage storage =
        tableRepository.getIcebergRegistrationStorage(catalog, namespace, metadataLocation);
    // The file determines the table directory, so authorize its configured boundary before I/O.
    Map<SecurableType, UUID> resourceIds = new HashMap<>();
    resourceIds.put(CATALOG, storage.catalogId());
    resourceIds.put(SCHEMA, storage.schemaId());
    storage.externalLocationId().ifPresent(id -> resourceIds.put(EXTERNAL_LOCATION, id));
    authorizeOrThrow(AuthorizeExpressions.CREATE_STAGING_TABLE, resourceIds);
    if (storage.externalLocationId().isPresent()) {
      authorizeOrThrow(AuthorizeExpressions.REGISTER_ICEBERG_STORAGE, resourceIds);
    }
    TableMetadata metadata =
        metadataService.readRegistrationMetadata(
            metadataLocation,
            storage.location(),
            location ->
                tableRepository.validateIcebergRegistrationStorage(
                    catalog, namespace, location, storage),
            root ->
                fileOperations.getFileIO(
                    root, READ_ONLY, tableRepository.getRegistrationLocationCredential(storage)));
    NormalizedURL tableLocation = MetadataService.registrationMetadataLocation(metadata.location());
    Map<String, String> config =
        tableConfigService.getTableConfig(
            tableLocation,
            READ_WRITE,
            credentialsEndpoint(catalog, namespace, request.name()),
            tableRepository.getRegistrationLocationCredential(storage));
    CooperativeDeadline.checkRequestCancelled();
    TableInfo tableInfo =
        tableRepository.registerTableForIceberg(
            new CreateTable()
                .name(request.name())
                .catalogName(catalog)
                .schemaName(namespace)
                .tableType(TableType.MANAGED)
                .dataSourceFormat(DataSourceFormat.ICEBERG)
                .columns(IcebergSchemaConverter.toColumnInfos(metadata.schema()))
                .storageLocation(tableLocation.toString())
                .properties(metadata.properties()),
            metadataLocation,
            storage);
    initializeBasicAuthorization(tableInfo.getTableId());
    return LoadTableResponse.builder().withTableMetadata(metadata).addAllConfig(config).build();
  }

  /**
   * Writes a new Iceberg table's first metadata file and atomically registers the UC row, columns,
   * properties, committed staging row, and metadata pointer. Shared by direct creates and commits
   * of staged creates; when {@code fromCommit} is true, already-exists maps to a 409 {@link
   * CommitFailedException} (instead of {@link AlreadyExistsException}) and post-commit credential
   * vending is best-effort via {@link #committedTableResponse}.
   */
  private LoadTableResponse finalizeIcebergTableCreation(
      String catalog,
      String namespace,
      String name,
      TableType tableType,
      TableMetadata tableMetadata,
      boolean fromCommit) {
    NormalizedURL tableLocation = NormalizedURL.from(tableMetadata.location());
    NormalizedURL metadataLocation =
        MetadataService.newMetadataLocation(tableMetadata, 0, tableLocation);
    TableMetadata committed =
        TableMetadata.buildFrom(tableMetadata)
            // Discard builder-only changes before assigning the authoritative metadata pointer.
            .discardChanges()
            .withMetadataLocation(MetadataService.toIcebergMetadataLocation(metadataLocation))
            .build();

    CreateTable createTable =
        new CreateTable()
            .name(name)
            .catalogName(catalog)
            .schemaName(namespace)
            .tableType(tableType)
            .dataSourceFormat(DataSourceFormat.ICEBERG)
            .columns(IcebergSchemaConverter.toColumnInfos(committed.schema()))
            .storageLocation(committed.location())
            .properties(committed.properties());
    metadataService.writeTableMetadata(committed, metadataLocation, tableLocation);
    TableInfo tableInfo;
    try {
      tableInfo = tableRepository.createTableForIceberg(createTable, metadataLocation);
    } catch (RuntimeException e) {
      deleteMetadataIfRejected(e, metadataLocation, tableLocation);
      if (fromCommit
          && e instanceof BaseException baseException
          && baseException.getErrorCode() == ErrorCode.TABLE_ALREADY_EXISTS) {
        throw new CommitFailedException(
            "Requirement failed: table already exists: %s.%s", namespace, name);
      }
      throw e;
    }
    SchemaInfo schemaInfo =
        schemaRepository.getSchema(tableInfo.getCatalogName() + "." + tableInfo.getSchemaName());
    if (tableType == TableType.EXTERNAL) {
      initializeHierarchicalAuthorization(tableInfo.getTableId(), schemaInfo.getSchemaId());
    }

    // Use the location returned from the persisted UC row for credential vending, not the
    // client-supplied metadata object used to create the row.
    NormalizedURL persistedTableLocation = NormalizedURL.from(tableInfo.getStorageLocation());
    if (fromCommit) {
      return committedTableResponse(committed, persistedTableLocation, catalog, namespace, name);
    }
    return LoadTableResponse.builder()
        .withTableMetadata(committed)
        .addAllConfig(
            tableConfigService.getTableConfig(
                persistedTableLocation, READ_WRITE, credentialsEndpoint(catalog, namespace, name)))
        .build();
  }

  @Post("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.UPDATE_ICEBERG_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public LoadTableResponse updateTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      // TABLE is skipped for a staged-create commit (skipWhen below): no table row exists yet, so
      // resolving it would 404. See UPDATE_ICEBERG_TABLE for how the two commit shapes authorize.
      @Param("table") @AuthorizeResourceKey(value = TABLE, skipWhen = "staged_create") String table,
      @AuthorizeResourceKey(
              value = EXTERNAL_LOCATION,
              extractor = IcebergCommitLocationExtractor.class)
          @AuthorizeKey(key = "table_type", extractor = IcebergCommitTableTypeExtractor.class)
          @AuthorizeKey(key = "staged_create", extractor = IcebergStagedCreateExtractor.class)
          UpdateTableRequest request) {
    serverProperties.checkIcebergTableEnabled();
    // Enforced during authorization by IcebergCommitLocationExtractor; re-checked here as a
    // backstop for when authorization is disabled, so a commit never sets the location more than
    // once.
    IcebergCommitLocationExtractor.requireAtMostOneSetLocation(request);
    if (IcebergStagedCreateExtractor.isStagedCreate(request)) {
      return commitStagedCreate(catalog, namespace, table, request);
    }
    TableRepository.IcebergTableState state =
        tableRepository.getNativeIcebergTableState(catalog, namespace, table);
    if (state.metadataLocation() == null) {
      throw new NoSuchTableException("Table does not exist: %s", namespace + "." + table);
    }

    NormalizedURL tableLocation = NormalizedURL.from(state.storageLocation());
    NormalizedURL metadataLocation = NormalizedURL.from(state.metadataLocation());
    TableMetadata base = metadataService.readTableMetadata(metadataLocation, tableLocation);
    try {
      request.requirements().forEach(requirement -> requirement.validate(base));
    } catch (ValidationException e) {
      // A requirement that only applies to a view. A stale requirement throws
      // CommitFailedException, which stays a 409.
      throw new BadRequestException(e, "Invalid table requirement: %s", e.getMessage());
    }

    // Outside rejectInvalidMetadata: stored metadata Iceberg cannot update is a server error, not
    // the caller's. Iceberg's message names internal classes, so the response leaves it out.
    TableMetadata.Builder builder;
    try {
      builder = TableMetadata.buildFrom(base);
    } catch (IllegalStateException e) {
      throw new ServiceFailureException(e, "Could not update this table");
    }
    TableMetadata updatedWithoutLocation =
        rejectInvalidMetadata(() -> applyUpdates(builder, request), /* retryStale= */ true);
    if (updatedWithoutLocation.changes().isEmpty()) {
      // No-op update: requirements were validated, but there is no new metadata file or DAO write.
      return LoadTableResponse.builder()
          .withTableMetadata(base)
          .addAllConfig(
              tableConfigService.getTableConfig(
                  tableLocation, READ_WRITE, credentialsEndpoint(catalog, namespace, table)))
          .build();
    }

    NormalizedURL newMetadataLocation =
        MetadataService.newMetadataLocation(
            updatedWithoutLocation,
            MetadataService.parseMetadataVersion(metadataLocation) + 1,
            tableLocation);
    TableMetadata updated =
        TableMetadata.buildFrom(updatedWithoutLocation)
            // Iceberg update builders retain pending changes; persist a clean snapshot with the
            // newly assigned metadata location.
            .discardChanges()
            .withMetadataLocation(MetadataService.toIcebergMetadataLocation(newMetadataLocation))
            .build();
    List<ColumnInfo> columns = IcebergSchemaConverter.toColumnInfos(updated.schema());
    metadataService.writeTableMetadata(updated, newMetadataLocation, tableLocation);
    try {
      tableRepository.commitIcebergTable(
          catalog,
          namespace,
          table,
          metadataLocation.toString(),
          newMetadataLocation,
          columns,
          updated.properties());
    } catch (RuntimeException e) {
      deleteMetadataIfRejected(e, newMetadataLocation, tableLocation);
      throw e;
    }
    metadataService.deleteRemovedMetadataFiles(base, updated, tableLocation);

    return committedTableResponse(updated, tableLocation, catalog, namespace, table);
  }

  /**
   * Answers a commit that is already stored, with credentials vended for the table when that works.
   * Vending runs after the commit, so it must not turn a stored commit into an error: an Iceberg
   * client reads a 4xx on a commit as a failed commit and may delete files that the table now
   * references, and a 5xx reports an unknown outcome for a commit that succeeded. A vending failure
   * therefore leaves the credentials out of the response. Iceberg's REST client ignores the config
   * of a commit response, and a client that needs credentials gets them from loadTable or the
   * table's credentials endpoint, which report the vending failure themselves.
   *
   * @param committed the table metadata the commit stored
   * @param tableLocation the stored location of the table to vend credentials for
   */
  private LoadTableResponse committedTableResponse(
      TableMetadata committed,
      NormalizedURL tableLocation,
      String catalog,
      String namespace,
      String table) {
    Map<String, String> config;
    try {
      config =
          tableConfigService.getTableConfig(
              tableLocation, READ_WRITE, credentialsEndpoint(catalog, namespace, table));
    } catch (RuntimeException e) {
      LOGGER.warn(
          "Committed Iceberg table {}.{}.{} at {}, but could not vend credentials for the commit"
              + " response; answering without them",
          catalog,
          namespace,
          table,
          committed.metadataFileLocation(),
          e);
      config = Map.of();
    }
    return LoadTableResponse.builder().withTableMetadata(committed).addAllConfig(config).build();
  }

  /**
   * Deletes the metadata file a failed commit wrote, but only when the failure means the commit did
   * not happen: a 4xx {@link BaseException}, which the repository raises before or within the
   * transaction it rolls back. Any other failure, such as a lost connection during the database
   * commit or a session close failing after it, may have stored this file as the table's metadata
   * location, so the file is kept: deleting it would leave the table unreadable. Such a failure
   * typically reaches the client as a 5xx, which an Iceberg client reads on a commit as an unknown
   * outcome.
   *
   * @param failure the exception the repository write threw
   * @param metadataLocation the metadata file written for the failed commit
   * @param tableLocation the table location the file must be under
   */
  private void deleteMetadataIfRejected(
      RuntimeException failure, NormalizedURL metadataLocation, NormalizedURL tableLocation) {
    if (failure instanceof BaseException baseException
        && baseException.getErrorCode().getHttpStatus().isClientError()) {
      metadataService.deleteTableMetadata(metadataLocation, tableLocation);
      return;
    }
    LOGGER.warn(
        "Keeping Iceberg metadata file {}: the commit that wrote it may have succeeded ({})",
        metadataLocation,
        failure.toString());
  }

  /**
   * Applies a commit's updates to {@code builder} and builds the result.
   *
   * @param builder the builder of the table metadata the commit produces
   * @param request the commit whose updates are applied
   * @return the table metadata the updates produce
   * @throws BadRequestException if an update applies only to a view, or the default partition spec
   *     or sort order does not exist
   */
  private static TableMetadata applyUpdates(
      TableMetadata.Builder builder, UpdateTableRequest request) {
    for (MetadataUpdate update : request.updates()) {
      if (update instanceof MetadataUpdate.AddViewVersion
          || update instanceof MetadataUpdate.SetCurrentViewVersion) {
        throw new BadRequestException(
            "Invalid table update: %s applies only to a view", update.getClass().getSimpleName());
      }
      update.applyTo(builder);
    }
    try {
      return builder.build();
    } catch (NullPointerException e) {
      // The builder takes any default spec or sort order ID and fails here if it does not exist.
      // Build again with defaults that do exist: if that works, they were the cause. If not, the
      // failure is not the caller's, and the new exception stays a server error.
      builder
          .setDefaultPartitionSpec(PartitionSpec.unpartitioned())
          .setDefaultSortOrder(SortOrder.unsorted())
          .build();
      throw new BadRequestException(
          e, "Invalid table metadata: %s", describeUnknownDefault(request.updates()));
    }
  }

  /** Names the default IDs a commit sets, leaving out -1, which means the last one added. */
  private static String describeUnknownDefault(List<MetadataUpdate> updates) {
    List<String> defaults = new ArrayList<>();
    for (MetadataUpdate update : updates) {
      if (update instanceof MetadataUpdate.SetDefaultPartitionSpec spec && spec.specId() != -1) {
        defaults.add("set-default-spec " + spec.specId());
      } else if (update instanceof MetadataUpdate.SetDefaultSortOrder order
          && order.sortOrderId() != -1) {
        defaults.add("set-default-sort-order " + order.sortOrderId());
      }
    }
    return defaults.isEmpty()
        ? "no default partition spec or sort order is set"
        : "unknown default partition spec or sort order: " + String.join(", ", defaults);
  }

  /** Rejects a create commit without an update that every new table needs. */
  private static void requireCreateUpdate(
      UpdateTableRequest request,
      Class<? extends MetadataUpdate> type,
      String action,
      String fullName) {
    if (request.updates().stream().noneMatch(type::isInstance)) {
      throw new BadRequestException(
          "Create commit for %s must include an %s update", fullName, action);
    }
  }

  /**
   * Builds table metadata from a request, answering metadata Iceberg rejects as a bad request.
   * Stored metadata Iceberg cannot start an update from is answered as a server error before this
   * runs. A defect in stored metadata that Iceberg finds only together with the request's updates
   * is still answered here, as a bad request.
   *
   * @param build builds the metadata from the request
   * @param retryStale whether a {@link RetryableValidationException} asks the caller to retry: the
   *     request carries table state, such as a sequence number, that another commit has moved past
   *     since the caller read the table. A {@link CommitFailedException} makes an Iceberg client
   *     refresh and retry, as Iceberg's reference catalog answers it.
   * @return the metadata {@code build} returns
   * @throws CommitFailedException if {@code retryStale} is set and Iceberg rejects the metadata as
   *     stale
   * @throws BadRequestException if Iceberg rejects the metadata otherwise, with that rejection as
   *     its cause
   */
  private static TableMetadata rejectInvalidMetadata(
      Supplier<TableMetadata> build, boolean retryStale) {
    try {
      return build.get();
    } catch (ValidationException | IllegalStateException e) {
      // Catching every IllegalStateException is deliberate: Iceberg throws no narrower type for a
      // column type or default value the format version does not support, such as a v2 variant.
      if (retryStale && e instanceof RetryableValidationException) {
        throw new CommitFailedException(e, "Validation failed, please retry: %s", e.getMessage());
      }
      throw new BadRequestException(e, "Invalid table metadata: %s", e.getMessage());
    }
  }

  /**
   * Removes a managed Iceberg table's registration and returns its final metadata, preserving
   * files.
   */
  @Post("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/unregister")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.DELETE_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public LoadTableResponse unregisterTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @Param("table") @AuthorizeResourceKey(TABLE) String table) {
    serverProperties.checkIcebergTableEnabled();
    TableRepository.IcebergTableState state =
        tableRepository.getManagedIcebergTableState(catalog, namespace, table);
    // Cloud FileIO resolves credentials through the database, before the delete holds a connection.
    TableMetadata metadata =
        metadataService.readTableMetadata(
            NormalizedURL.from(state.metadataLocation()),
            NormalizedURL.from(state.storageLocation()));
    TableInfoDAO dao =
        tableRepository.unregisterManagedIcebergTable(
            catalog, namespace, table, state.tableId(), state.metadataLocation());
    removeHierarchicalAuthorizations(dao.getId().toString(), dao.getSchemaId().toString());
    // The unregister response uses the metadata fields of a load response, without credentials.
    return LoadTableResponse.builder().withTableMetadata(metadata).build();
  }

  @Delete("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}")
  @AuthorizeExpression(AuthorizeExpressions.DELETE_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse dropTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @Param("table") @AuthorizeResourceKey(TABLE) String table,
      @Param("purgeRequested") Optional<String> purgeRequested) {
    serverProperties.checkIcebergTableEnabled();
    // Bound as a String rather than a Boolean so the spelling a client actually sends is accepted;
    // still validated, so a value that is not a boolean at all remains a clear 400.
    validatePurgeRequested(purgeRequested);
    String fullName = catalog + "." + namespace + "." + table;
    TableRepository.IcebergTableState state =
        tableRepository.getIcebergTableState(catalog, namespace, table);
    if (state.dataSourceFormat() != DataSourceFormat.ICEBERG) {
      throw new BadRequestException(
          "Table %s was not created through the Iceberg REST catalog; drop it through the Unity"
              + " Catalog API instead.",
          fullName);
    }
    // EXTERNAL tables leave data and metadata files in place (purgeRequested is accepted for
    // spec compatibility but does not delete files); MANAGED tables have their storage directory
    // removed by the repository's delete path.
    TableInfoDAO deleted = tableRepository.deleteTable(catalog, namespace, table);
    removeHierarchicalAuthorizations(deleted.getId().toString(), deleted.getSchemaId().toString());
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  /**
   * Rejects a {@code purgeRequested} value that is not a boolean, reading {@code true} and {@code
   * false} without regard to case.
   *
   * <p>Armeria converts a {@code Boolean} parameter through a fixed table of {@code true|TRUE|1}
   * and {@code false|FALSE|0}, so a request carrying {@code True} or {@code False} was answered
   * "Can't convert 'True' to type 'Boolean'". Those are the spellings pyiceberg sends -- it hands a
   * Python {@code bool} to {@code requests}, which renders it {@code True} / {@code False} -- so
   * neither its {@code drop_table} nor its {@code purge_table} worked. The spellings that table
   * already accepted, {@code 1} and {@code 0} included, keep working.
   */
  private static void validatePurgeRequested(Optional<String> purgeRequested) {
    String value = purgeRequested.orElse("");
    if (!value.isEmpty() && !BOOLEAN_SPELLINGS.contains(value.toLowerCase(Locale.ROOT))) {
      throw new BadRequestException("Invalid purgeRequested: %s. It must be true or false.", value);
    }
  }

  /**
   * Materializes a staged create: a commit whose requirements carry {@code assert-create}
   * (AssertTableDoesNotExist). Mirroring Iceberg's reference CatalogHandlers, the staged metadata
   * is rebuilt from the commit's updates against an empty base, the first metadata file is written,
   * and the table is registered in UC. The table is MANAGED when its location matches an
   * uncommitted staging row, EXTERNAL otherwise.
   */
  private LoadTableResponse commitStagedCreate(
      String catalog, String namespace, String table, UpdateTableRequest request) {
    String fullName = catalog + "." + namespace + "." + table;
    for (UpdateRequirement requirement : request.requirements()) {
      if (!(requirement instanceof UpdateRequirement.AssertTableDoesNotExist)) {
        throw new BadRequestException(
            "Invalid requirement for a create commit: %s", requirement.getClass().getSimpleName());
      }
    }
    requireCreateUpdate(request, MetadataUpdate.AddSchema.class, "add-schema", fullName);
    requireCreateUpdate(request, MetadataUpdate.AddPartitionSpec.class, "add-spec", fullName);
    requireCreateUpdate(request, MetadataUpdate.AddSortOrder.class, "add-sort-order", fullName);
    // Pick the format version out of the updates before building, like CatalogHandlers.create:
    // buildFromEmpty defaults to v2, and applying an upgrade-format-version update for a lower
    // version would otherwise fail as a downgrade.
    Optional<Integer> formatVersion =
        request.updates().stream()
            .filter(update -> update instanceof MetadataUpdate.UpgradeFormatVersion)
            .map(update -> ((MetadataUpdate.UpgradeFormatVersion) update).formatVersion())
            .findFirst();
    // buildFromEmpty(int) seeds the requested version; the no-arg overload uses the default.
    TableMetadata.Builder builder =
        formatVersion.map(TableMetadata::buildFromEmpty).orElseGet(TableMetadata::buildFromEmpty);
    TableMetadata tableMetadata =
        rejectInvalidMetadata(() -> applyUpdates(builder, request), /* retryStale= */ false);
    if (tableMetadata.location() == null || tableMetadata.location().isEmpty()) {
      throw new BadRequestException(
          "Create commit for %s must include a set-location update", fullName);
    }

    // Managed locations carry UC's reserved marker. The final repository transaction performs the
    // authoritative staging-row ownership and committed-state validation.
    TableType tableType =
        tableMetadata.location().contains(Constants.MANAGED_STORAGE_PREFIX)
            ? TableType.MANAGED
            : TableType.EXTERNAL;
    if (tableType == TableType.MANAGED) {
      // A managed create is authorized only on the catalog/schema tier, which does not check that
      // the caller owns the staging table at this location or that it was staged for this table.
      // Verify both here before writing metadata.
      stagingTableRepository.requireOwnedStagingTable(
          catalog, namespace, table, NormalizedURL.from(tableMetadata.location()));
    } else {
      NormalizedURL location = NormalizedURL.from(tableMetadata.location());
      LocalStorageLocationValidator.validateLocalLocation(
          location, serverProperties, externalLocationUtils);
      try {
        tableRepository.validateExternalTableLocation(
            catalog, namespace, table, location, DataSourceFormat.ICEBERG);
      } catch (BaseException e) {
        if (e.getErrorCode() == ErrorCode.TABLE_ALREADY_EXISTS) {
          throw new CommitFailedException(
              "Requirement failed: table already exists: %s.%s", namespace, table);
        }
        throw e;
      }
    }
    return finalizeIcebergTableCreation(catalog, namespace, table, tableType, tableMetadata, true);
  }

  private boolean ucTableExists(String catalog, String namespace, String table) {
    try {
      tableRepository.getTable(catalog + "." + namespace + "." + table);
      return true;
    } catch (BaseException e) {
      if (e.getErrorCode() == ErrorCode.TABLE_NOT_FOUND) {
        return false;
      }
      throw e;
    }
  }

  @Post("/v1/catalogs/{catalog}/tables/rename")
  @AuthorizeExpression(AuthorizeExpressions.RENAME_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse renameTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      // The source table and schema come from the request body; the URL has only the catalog.
      // KeyMapper combines the catalog param with the body schema and table names. The table name
      // is a plain nested field (source.name); the schema needs an extractor because
      // source.namespace deserializes to a list, not a name. A cross-namespace rename is rejected
      // below, so the source schema is also the destination the create tier authorizes.
      @AuthorizeResourceKey(value = SCHEMA, extractor = IcebergRenameSourceSchemaExtractor.class)
          @AuthorizeResourceKey(value = TABLE, key = "source.name")
          RenameTableRequest request) {
    serverProperties.checkIcebergTableEnabled();
    // A request missing either identifier is a bad request, not the NPE reading it would raise.
    request.validate();
    Namespace source = request.source().namespace();
    Namespace destination = request.destination().namespace();
    if (!source.equals(destination)) {
      // Unity Catalog has no way to move a table between schemas, so a rename that asks for one is
      // reported as an operation this server does not implement rather than half-applied.
      throw new BaseException(
          ErrorCode.UNIMPLEMENTED,
          "Renaming a table into another namespace is not supported: "
              + source
              + " to "
              + destination);
    }
    String namespace = source.toString();
    String fullName = catalog + "." + namespace + "." + request.source().name();
    // As with dropTable, only a table created through this API may be changed through it: a UniForm
    // table is a Delta table that these endpoints read, and renaming it here would rename the Delta
    // table under its own API.
    TableRepository.IcebergTableState state =
        tableRepository.getIcebergTableState(catalog, namespace, request.source().name());
    if (state.dataSourceFormat() != DataSourceFormat.ICEBERG) {
      throw new BadRequestException(
          "Table %s was not created through the Iceberg REST catalog; rename it through the Unity"
              + " Catalog API instead.",
          fullName);
    }
    tableRepository.renameTable(
        catalog, namespace, request.source().name(), request.destination().name());
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  @Get("/v1/catalogs/{catalog}/namespaces/{namespace}/views/{view}")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public LoadViewResponse loadView(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @Param("view") @AuthorizeResourceKey(TABLE) String view) {
    // this is not supported yet, but Iceberg REST client tries to load
    // a table with given path name and then tries to load a view with that
    // name if it didn't find a table, so for now, let's just return a 404
    // as that should be expected since it didn't find a table with the name
    throw new NoSuchViewException("View does not exist: %s", namespace + "." + view);
  }

  /**
   * Accept a scan or commit report from an Iceberg client. Clients report after every scan and
   * commit as long as the server advertises {@code V1_REPORT_METRICS}, which this service does. The
   * report is acknowledged and discarded -- UC does not persist client telemetry today -- but the
   * table is still resolved so that a report naming a table UC doesn't serve is answered with a
   * 404, as the REST spec requires.
   */
  // Reports follow scans (reads), not just commits, so gate as a table read (GET_TABLE).
  @Post("/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}/metrics")
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse reportMetrics(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @Param("table") @AuthorizeResourceKey(TABLE) String table,
      ReportMetricsRequest request) {
    TableRepository.IcebergTableState state =
        tableRepository.getIcebergTableState(catalog, namespace, table);
    if (state.metadataLocation() == null) {
      throw new NoSuchTableException("Table does not exist: %s", namespace + "." + table);
    }

    LOGGER.debug("Received {} for table {}.{}.{}", request.reportType(), catalog, namespace, table);
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  @Get("/v1/catalogs/{catalog}/namespaces/{namespace}/tables")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @ResponseAuthorizeFilter
  @AuthorizeResourceKey(METASTORE)
  public ListTablesResponse listTables(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) String catalog,
      @Param("namespace") @AuthorizeResourceKey(SCHEMA) String namespace,
      @Param("pageToken") Optional<String> pageToken,
      @Param("pageSize") Optional<String> pageSize) {
    // Each page already carries only the tables with Iceberg metadata, so no listed table is
    // resolved a second time: doing that made a table dropped mid-listing fail the entire request.
    ListTablesResponse.Builder listed = ListTablesResponse.builder();
    // Without pageToken the whole listing is the answer, so the repository's token is followed to
    // the end here and the answer says nothing about pages. With it, one page is the answer and the
    // client follows the token itself.
    Optional<String> cursor = pageToken.flatMap(IcebergRestCatalogService::requestedCursor);
    Optional<Integer> pageOf = pageToken.map(requested -> requestedPageSize(pageSize));
    IcebergTablePage page;
    do {
      page = tableRepository.listIcebergTables(catalog, namespace, cursor, pageOf);
      // Filter each table with GET_TABLE, as UC REST listTables does.
      List<TableInfoDAO> tables = new ArrayList<>(page.tableDaos());
      applyResponseFilter(TABLE, tables);
      tables.forEach(
          table -> listed.add(TableIdentifier.of(Namespace.of(namespace), table.getName())));
      cursor = page.nextPageToken();
    } while (pageToken.isEmpty() && cursor.isPresent());
    return listed.nextPageToken(page.nextPageToken().orElse(null)).build();
  }

  /**
   * Whether the request asked for only the snapshots the table's refs point at. The REST spec's
   * {@code snapshots} parameter takes "all", which is also the default, or "refs"; anything else is
   * a bad request rather than a silently full response.
   */
  private static boolean refsOnly(Optional<String> snapshots) {
    return snapshots.map(IcebergRestCatalogService::snapshotMode).orElse(SnapshotMode.ALL)
        == SnapshotMode.REFS;
  }

  /** Reads the parameter as the mode Iceberg's client names it with, rejecting anything else. */
  private static SnapshotMode snapshotMode(String snapshots) {
    try {
      return SnapshotMode.valueOf(snapshots.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new BadRequestException(
          "Invalid snapshots parameter: %s. Valid values are %s and %s.",
          snapshots, modeName(SnapshotMode.ALL), modeName(SnapshotMode.REFS));
    }
  }

  /** The name the mode travels under on the wire, which the client lowercases. */
  private static String modeName(SnapshotMode mode) {
    return mode.name().toLowerCase(Locale.ROOT);
  }

  /**
   * Names the version of the metadata this endpoint would return for the given snapshots mode. The
   * pointer is hashed rather than returned as-is so the tag does not hand callers a storage
   * location, and the mode is part of it because {@code refs} and {@code all} return different
   * bodies for the same version. Credential permissions are included because grants can change the
   * response without a metadata update. The tag is weak: it does not identify a byte-for-byte body.
   */
  private static String metadataETag(
      String metadataLocation,
      boolean refsOnly,
      Set<CredentialContext.Privilege> credentialPrivileges) {
    String version =
        metadataLocation
            + "\n"
            + modeName(refsOnly ? SnapshotMode.REFS : SnapshotMode.ALL)
            + "\n"
            + credentialPrivileges.stream().sorted().toList();
    return "W/\"" + Hashing.sha256().hashString(version, StandardCharsets.UTF_8) + "\"";
  }

  /**
   * Whether the caller's {@code If-None-Match} names the tag we would return. Only an exact match
   * short-circuits; anything else -- including {@code *} -- gets the full response, which a
   * conditional request always tolerates.
   */
  private static boolean holdsETag(Optional<String> ifNoneMatch, String etag) {
    return ifNoneMatch.stream()
        .flatMap(header -> Arrays.stream(header.split(",")))
        .map(String::trim)
        .anyMatch(etag::equals);
  }

  /**
   * Wraps the page token a listing returned, treating a missing or empty token as "no more pages".
   */
  private static Optional<String> nextPageToken(String token) {
    return Optional.ofNullable(token).filter(t -> !t.isEmpty());
  }

  /**
   * Where a paginated listing resumes. The REST spec has clients open a paginated listing by
   * sending {@code pageToken} empty, so an empty value means the first entry rather than a token to
   * resume after.
   */
  private static Optional<String> requestedCursor(String pageToken) {
    return pageToken.isEmpty() ? Optional.empty() : Optional.of(pageToken);
  }

  /**
   * How many entries one page of a paginated listing holds. The spec makes {@code pageSize} an
   * upper bound a server may undercut, so a request for more than a repository page holds is
   * answered with that much and a token; a request for fewer is honoured exactly. A client that
   * opened the listing without naming a size gets the same page the repository reads.
   */
  private static int requestedPageSize(Optional<String> pageSize) {
    // Read as text and converted here so that every value the spec does not allow -- a size below
    // its minimum of one, and one that is not a number at all -- is refused in the same words.
    int requested =
        pageSize
            .filter(size -> !size.isEmpty())
            .map(IcebergRestCatalogService::pageSizeOf)
            .orElse(PagedListingHelper.DEFAULT_PAGE_SIZE);
    if (requested < 1) {
      throw new BadRequestException(
          "Invalid pageSize: %d. It must be a whole number of at least 1.", requested);
    }
    return Math.min(requested, PagedListingHelper.DEFAULT_PAGE_SIZE);
  }

  /** The size the parameter names, refusing a value that is not a whole number. */
  private static int pageSizeOf(String pageSize) {
    try {
      return Integer.parseInt(pageSize);
    } catch (NumberFormatException notANumber) {
      throw new BadRequestException(
          "Invalid pageSize: %s. It must be a whole number of at least 1.", pageSize);
    }
  }
}
