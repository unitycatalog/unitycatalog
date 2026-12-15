package io.unitycatalog.server.service.delta;

import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.EXTERNAL_LOCATION;
import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static io.unitycatalog.server.model.SecurableType.TABLE;

import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.ExceptionHandlerFunction;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Head;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Post;
import com.linecorp.armeria.server.annotation.ProducesJson;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeKey;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.delta.model.DeltaCatalogConfig;
import io.unitycatalog.server.delta.model.DeltaCreateStagingTableRequest;
import io.unitycatalog.server.delta.model.DeltaCreateTableRequest;
import io.unitycatalog.server.delta.model.DeltaCredentialOperation;
import io.unitycatalog.server.delta.model.DeltaCredentialsResponse;
import io.unitycatalog.server.delta.model.DeltaLoadTableResponse;
import io.unitycatalog.server.delta.model.DeltaRenameTableRequest;
import io.unitycatalog.server.delta.model.DeltaReportMetricsRequest;
import io.unitycatalog.server.delta.model.DeltaStagingTableResponse;
import io.unitycatalog.server.delta.model.DeltaTableType;
import io.unitycatalog.server.delta.model.DeltaUpdateTableRequest;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.DeltaApiExceptionHandler;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateStagingTable;
import io.unitycatalog.server.model.StagingTableInfo;
import io.unitycatalog.server.model.TemporaryCredentials;
import io.unitycatalog.server.persist.CatalogRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.SchemaRepository;
import io.unitycatalog.server.persist.StagingTableRepository;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.service.AuthorizedService;
import io.unitycatalog.server.service.RegisteredService;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.CredentialUse;
import io.unitycatalog.server.service.credential.StorageCredentialVendor;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ObjectName;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * UC Delta API service -- REST API for Delta tables.
 *
 * <p>Enables Delta clients (e.g., Delta Spark, Delta Kernel) to create, read, write, and manage
 * managed and external Delta tables.
 *
 * <p>Its own protocol, with its own body mapper and the error format Delta clients expect, so it
 * implements {@link RegisteredService} directly rather than the unrelated UC REST interface.
 */
public class DeltaApiService extends AuthorizedService implements RegisteredService {

  private static final List<String> ENDPOINTS =
      List.of(
          "POST /v1/catalogs/{catalog}/schemas/{schema}/staging-tables",
          "POST /v1/catalogs/{catalog}/schemas/{schema}/tables",
          "GET /v1/catalogs/{catalog}/schemas/{schema}/tables",
          "GET /v1/catalogs/{catalog}/schemas/{schema}/tables/{table}",
          "POST /v1/catalogs/{catalog}/schemas/{schema}/tables/{table}",
          "DELETE /v1/catalogs/{catalog}/schemas/{schema}/tables/{table}",
          "HEAD /v1/catalogs/{catalog}/schemas/{schema}/tables/{table}",
          "POST /v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/rename",
          "GET /v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/credentials",
          "POST /v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/metrics",
          "GET /v1/staging-tables/{table_id}/credentials",
          "GET /v1/temporary-path-credentials");

  private final CatalogRepository catalogRepository;
  private final SchemaRepository schemaRepository;
  private final TableRepository tableRepository;
  private final StagingTableRepository stagingTableRepository;
  private final StorageCredentialVendor storageCredentialVendor;

  @Override
  public ExceptionHandlerFunction exceptionHandler() {
    return DeltaApiExceptionHandler.INSTANCE;
  }

  public DeltaApiService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties,
      StorageCredentialVendor storageCredentialVendor) {
    super(authorizer, repositories, serverProperties);
    this.catalogRepository = repositories.getCatalogRepository();
    this.schemaRepository = repositories.getSchemaRepository();
    this.tableRepository = repositories.getTableRepository();
    this.stagingTableRepository = repositories.getStagingTableRepository();
    this.storageCredentialVendor = storageCredentialVendor;
  }

  // ==================== Configuration API ====================

  @Get("/delta/v1/config")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.GET_CATALOG)
  @AuthorizeResourceKey(METASTORE)
  public DeltaCatalogConfig getConfig(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("protocol-versions") String protocolVersions) {
    // Armeria binds an empty or absent query value to null, not to an ObjectName of "".
    String catalog = catalogParam == null ? null : catalogParam.value();
    if (catalog == null || catalog.isEmpty()) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT, "Must supply a proper catalog in catalog parameter.");
    }

    // Verify catalog exists
    catalogRepository.getCatalog(catalog);

    // For now, we only have 1.0 as the first protocol version. Input protocolVersions is ignored.
    // Replace {catalog} placeholder in endpoint templates with the actual catalog name.
    // The static ENDPOINTS list uses {catalog} as a template placeholder;
    // clients expect the resolved catalog name in the config response.
    List<String> resolvedEndpoints =
        ENDPOINTS.stream().map(e -> e.replace("{catalog}", catalog)).toList();
    return new DeltaCatalogConfig().endpoints(resolvedEndpoints).protocolVersion("1.0");
  }

  // ==================== Load Table API ====================

  @Get("/delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public DeltaLoadTableResponse loadTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("schema") @AuthorizeResourceKey(SCHEMA) ObjectName schemaParam,
      @Param("table") @AuthorizeResourceKey(TABLE) ObjectName tableParam) {
    String catalog = catalogParam.value();
    String schema = schemaParam.value();
    String table = tableParam.value();
    return tableRepository.loadTableForDelta(catalog, schema, table);
  }

  @Head("/delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}")
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse tableExists(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("schema") @AuthorizeResourceKey(SCHEMA) ObjectName schemaParam,
      @Param("table") @AuthorizeResourceKey(TABLE) ObjectName tableParam) {
    String catalog = catalogParam.value();
    String schema = schemaParam.value();
    String table = tableParam.value();
    tableRepository.findTableOrThrow(catalog, schema, table);
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  // ==================== Delete Table API ====================

  /**
   * Delete a table by three-part name. Mirrors {@link
   * io.unitycatalog.server.service.TableService#deleteTable}, but returns 204 No Content per {@code
   * delta.yaml} (the UC counterpart returns 200) and rejects a non-Delta table with {@code
   * UnsupportedTableFormatException} (400). {@code deleteTableForDelta} returns the deleted table's
   * DAO, so the table and schema UUIDs for the authorization cleanup come from the same lookup that
   * removed the table.
   */
  @Delete("/delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}")
  @AuthorizeExpression(AuthorizeExpressions.DELETE_TABLE)
  public HttpResponse deleteTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("schema") @AuthorizeResourceKey(SCHEMA) ObjectName schemaParam,
      @Param("table") @AuthorizeResourceKey(TABLE) ObjectName tableParam) {
    String catalog = catalogParam.value();
    String schema = schemaParam.value();
    String table = tableParam.value();
    TableInfoDAO deleted = tableRepository.deleteTableForDelta(catalog, schema, table);
    removeHierarchicalAuthorizations(deleted.getId().toString(), deleted.getSchemaId().toString());
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  // ==================== Staging Table API ====================

  /**
   * Create a staging table for a soon-to-be-created UC catalog-managed Delta table. UC allocates a
   * UUID and a managed storage location; the client then writes the initial Delta commit to that
   * location and calls {@code POST /tables} to finalize the table.
   *
   * <p>The response carries the protocol / properties the client must write in the initial commit
   * for the resulting table to be a valid UC catalog-managed Delta table, plus temporary {@code
   * READ_WRITE} credentials scoped to the staging location.
   */
  @Post("/delta/v1/catalogs/{catalog}/schemas/{schema}/staging-tables")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.CREATE_STAGING_TABLE)
  public DeltaStagingTableResponse createStagingTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("schema") @AuthorizeResourceKey(SCHEMA) ObjectName schemaParam,
      DeltaCreateStagingTableRequest request) {
    String catalog = catalogParam.value();
    String schema = schemaParam.value();
    if (request == null || request.getName() == null || request.getName().isBlank()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Staging table name is required.");
    }
    StagingTableInfo staging =
        stagingTableRepository.createStagingTable(
            new CreateStagingTable()
                .catalogName(catalog)
                .schemaName(schema)
                .name(request.getName()));
    initializeHierarchicalAuthorization(
        staging.getId(), schemaRepository.getSchemaIdOrThrow(catalog, schema).toString());

    NormalizedURL stagingLocation = NormalizedURL.from(staging.getStagingLocation());
    TemporaryCredentials credentials =
        storageCredentialVendor.vendCredential(
            stagingLocation,
            Set.of(CredentialContext.Privilege.SELECT, CredentialContext.Privilege.UPDATE),
            CredentialUse.CLIENT);
    return DeltaStagingTableMapper.toStagingTableResponse(staging, credentials);
  }

  // ==================== Create Table API ====================

  /**
   * Create a Delta table. Both MANAGED and EXTERNAL are supported (at feature parity with the UC
   * {@code TableService.createTable}). For MANAGED, the caller must have previously called {@code
   * POST /staging-tables}, written the initial Delta commit at the returned staging location, and
   * passes that same location back here. For EXTERNAL, the caller supplies an authorized location
   * that meets the storage URL and overlap restrictions.
   *
   * <p>OWNER is the createTable-caller in both branches, matching UC REST {@code
   * TableService.createTable}. EXTERNAL wires it via the {@code
   * initializeHierarchicalAuthorization} call below. MANAGED reuses the staging-table UUID's auth
   * row (already wired by {@code createStagingTable} under the staging-creator); {@code
   * commitStagingTable} additionally enforces {@code callerId == staging.createdBy}, so a different
   * principal cannot finalize someone else's staging — the staging-creator and the
   * createTable-caller are always the same identity. The cross-principal rejection is pinned by
   * {@code SdkStagingTableAccessControlTest#testManagedTableCreationByDifferentUserShouldFail}.
   */
  @Post("/delta/v1/catalogs/{catalog}/schemas/{schema}/tables")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.CREATE_TABLE)
  public DeltaLoadTableResponse createTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("schema") @AuthorizeResourceKey(SCHEMA) ObjectName schemaParam,
      @AuthorizeResourceKey(value = EXTERNAL_LOCATION, key = "location")
          @AuthorizeKey(key = "table-type")
          DeltaCreateTableRequest request) {
    String catalog = catalogParam.value();
    String schema = schemaParam.value();
    DeltaCreateTableMapper.Result mapped =
        DeltaCreateTableMapper.toCreateTable(catalog, schema, request, serverProperties);
    DeltaLoadTableResponse response =
        tableRepository.createTableForDelta(mapped.createTable(), mapped.uniformIcebergFields());
    // Wire the new table into the auth hierarchy under its schema (mirrors
    // TableService.createTable). MANAGED tables reuse the staging-table UUID, whose auth row
    // was already created in createStagingTable, so re-init is unnecessary there.
    if (request.getTableType() == DeltaTableType.EXTERNAL) {
      initializeHierarchicalAuthorization(
          response.getMetadata().getTableUuid().toString(),
          schemaRepository.getSchemaIdOrThrow(catalog, schema).toString());
    }
    return response;
  }

  // ==================== Update Table API ====================

  /**
   * Apply a list of updates (and optional pre-conditions) to an existing Delta table. Covers both
   * pure metadata edits -- set-properties / remove-properties, set-protocol, set-columns, set-
   * partition-columns, set-table-comment, set-domain-metadata / remove-domain-metadata -- and the
   * CCv2 commit flow via add-commit (+ optional uniform for UniForm tables) and
   * set-latest-backfilled-version. External-table-only post-commit-hook updates go through
   * update-metadata-snapshot-version. Authorization mirrors the UC REST commit endpoint ({@link
   * io.unitycatalog.server.service.DeltaCommitsService#postCommit}) so a caller's privileges don't
   * vary by URL.
   */
  @Post("/delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.UPDATE_TABLE)
  public DeltaLoadTableResponse updateTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("schema") @AuthorizeResourceKey(SCHEMA) ObjectName schemaParam,
      @Param("table") @AuthorizeResourceKey(TABLE) ObjectName tableParam,
      DeltaUpdateTableRequest request) {
    String catalog = catalogParam.value();
    String schema = schemaParam.value();
    String table = tableParam.value();
    return tableRepository.updateTableForDelta(catalog, schema, table, request);
  }

  // ==================== Rename Table API ====================

  /**
   * Rename a table by three-part name, within the same catalog and schema. Cross-catalog and
   * cross-schema moves are not supported per {@code delta.yaml}. A non-Delta table is rejected with
   * {@code UnsupportedTableFormatException} (400).
   */
  @Post("/delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/rename")
  @AuthorizeExpression(AuthorizeExpressions.RENAME_TABLE)
  public HttpResponse renameTable(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("schema") @AuthorizeResourceKey(SCHEMA) ObjectName schemaParam,
      @Param("table") @AuthorizeResourceKey(TABLE) ObjectName tableParam,
      DeltaRenameTableRequest request) {
    String catalog = catalogParam.value();
    String schema = schemaParam.value();
    String table = tableParam.value();
    if (request == null || request.getNewName() == null || request.getNewName().isBlank()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "New table name is required.");
    }
    tableRepository.renameTableForDelta(catalog, schema, table, request.getNewName());
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  // ==================== Report Metrics API ====================

  /**
   * Accept commit metrics reported by Delta clients after a commit (e.g. Delta Spark's {@code
   * UpdateMetricsHook}). Per {@code delta.yaml} the body's {@code table-id} must identify the same
   * table as the path; mismatches are rejected. The metrics are acknowledged and discarded -- UC
   * does not persist client telemetry today. Authorization mirrors {@link #updateTable}, so a
   * caller who can commit to the table can report metrics for it.
   */
  @Post("/delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/metrics")
  @AuthorizeExpression(AuthorizeExpressions.UPDATE_TABLE)
  public HttpResponse reportMetrics(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("schema") @AuthorizeResourceKey(SCHEMA) ObjectName schemaParam,
      @Param("table") @AuthorizeResourceKey(TABLE) ObjectName tableParam,
      DeltaReportMetricsRequest request) {
    String catalog = catalogParam.value();
    String schema = schemaParam.value();
    String table = tableParam.value();
    if (request == null || request.getTableId() == null) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "table-id is required.");
    }
    TableInfoDAO tableInfo = tableRepository.findTableOrThrow(catalog, schema, table);
    if (!tableInfo.getId().equals(request.getTableId())) {
      throw new BaseException(
          ErrorCode.INVALID_ARGUMENT,
          String.format(
              "table-id %s does not match table %s.%s.%s.",
              request.getTableId(), catalog, schema, table));
    }
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  // ==================== Table Credentials API ====================

  /**
   * Vend temporary cloud storage credentials for a table identified by three-part name. The {@code
   * operation} query param scopes the returned credentials: {@code READ} requires {@code SELECT}
   * (or OWNER); {@code READ_WRITE} requires {@code OWNER} or both {@code SELECT} and {@code
   * MODIFY}.
   */
  @Get("/delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/credentials")
  @ProducesJson
  @AuthorizeExpression(AuthorizeExpressions.VEND_TABLE_CREDENTIAL)
  public DeltaCredentialsResponse getTableCredentials(
      @Param("catalog") @AuthorizeResourceKey(CATALOG) ObjectName catalogParam,
      @Param("schema") @AuthorizeResourceKey(SCHEMA) ObjectName schemaParam,
      @Param("table") @AuthorizeResourceKey(TABLE) ObjectName tableParam,
      @Param("operation") @AuthorizeKey DeltaCredentialOperation operation) {
    String catalog = catalogParam.value();
    String schema = schemaParam.value();
    String table = tableParam.value();
    NormalizedURL storageLocation = tableRepository.getTableStorageLocation(catalog, schema, table);
    TemporaryCredentials credentials =
        storageCredentialVendor.vendCredential(
            storageLocation, toPrivileges(operation), CredentialUse.CLIENT);
    return DeltaCredentialsMapper.toCredentialsResponse(credentials, operation);
  }

  /**
   * Vend temporary cloud storage credentials for a staging table identified by UUID. Only the
   * staging table owner may vend credentials; the returned credentials are always READ_WRITE so the
   * client can write the initial commit.
   */
  @Get("/delta/v1/staging-tables/{table_id}/credentials")
  @ProducesJson
  @AuthorizeExpression("#authorize(#principal, #table, OWNER)")
  public DeltaCredentialsResponse getStagingTableCredentials(
      @Param("table_id") @AuthorizeResourceKey(TABLE) String tableId) {
    NormalizedURL storageLocation =
        tableRepository.getStagingTableStorageLocation(UUID.fromString(tableId));
    TemporaryCredentials credentials =
        storageCredentialVendor.vendCredential(
            storageLocation,
            Set.of(CredentialContext.Privilege.SELECT, CredentialContext.Privilege.UPDATE),
            CredentialUse.CLIENT);
    return DeltaCredentialsMapper.toCredentialsResponse(
        credentials, DeltaCredentialOperation.READ_WRITE);
  }

  private static Set<CredentialContext.Privilege> toPrivileges(DeltaCredentialOperation operation) {
    return switch (operation) {
      case READ -> Set.of(CredentialContext.Privilege.SELECT);
      case READ_WRITE ->
          Set.of(CredentialContext.Privilege.SELECT, CredentialContext.Privilege.UPDATE);
    };
  }
}
