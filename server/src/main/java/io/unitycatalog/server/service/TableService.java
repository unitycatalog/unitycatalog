package io.unitycatalog.server.service;

import static io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode.DEFERRED_SINGLE;
import static io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode.SINGLE;
import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.EXTERNAL_LOCATION;
import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static io.unitycatalog.server.model.SecurableType.TABLE;

import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Patch;
import com.linecorp.armeria.server.annotation.Post;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.TableHierarchy;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeKey;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKeys;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter;
import io.unitycatalog.server.auth.decorator.BrowseOnlyConverter;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.ListTablesResponse;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableExistsResponse;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.UpdateTable;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.SchemaRepository;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ValidationUtils;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import lombok.SneakyThrows;

public class TableService extends AuthorizedService implements UnityCatalogRestService {

  private static final int MAX_TABLE_AUTHORIZATION_ATTEMPTS = 3;

  private final TableRepository tableRepository;
  private final SchemaRepository schemaRepository;

  @SneakyThrows
  public TableService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties) {
    super(authorizer, repositories, serverProperties);
    this.tableRepository = repositories.getTableRepository();
    this.schemaRepository = repositories.getSchemaRepository();
  }

  /**
   * Creates a new table in the specified schema.
   *
   * <p>Authorization requirements:
   *
   * <ul>
   *   <li>Must have OWNER or USE_CATALOG permission on the catalog
   *   <li>Must have either OWNER permission on the schema, or both USE_SCHEMA and CREATE_TABLE
   *       permissions
   *   <li>For EXTERNAL tables:
   *       <ul>
   *         <li>The storage location must not overlap with any existing table, volume, or
   *             registered model
   *         <li>If the storage location falls within a registered external location, the user must
   *             have OWNER or CREATE_EXTERNAL_TABLE permission on that external location
   *         <li>If the storage location does not fall within any registered external location, the
   *             table can be created without additional external location permissions
   *       </ul>
   *   <li>MANAGED table creation delegates to catalog and schema for permission. Once the catalog
   *       or schema is allowed to create under an external location with permission
   *       CREATE_MANAGED_STORAGE, all managed entity creations under it no longer need to check for
   *       external location again.
   * </ul>
   *
   * @param createTable the table creation request containing table metadata and storage info
   * @return HTTP response containing the created TableInfo
   */
  @Post("")
  @AuthorizeExpression(AuthorizeExpressions.CREATE_TABLE)
  public HttpResponse createTable(
      @AuthorizeResourceKeys({
            @AuthorizeResourceKey(value = SCHEMA, key = "schema_name"),
            @AuthorizeResourceKey(value = CATALOG, key = "catalog_name"),
            @AuthorizeResourceKey(value = EXTERNAL_LOCATION, key = "storage_location")
          })
          @AuthorizeKey(key = "table_type")
          CreateTable createTable) {
    assert createTable != null;
    serverProperties.checkDeltaApiOnlyForManagedTable(
        createTable.getTableType(), "POST /delta/v1/catalogs/{catalog}/schemas/{schema}/tables");
    TableInfo tableInfo = tableRepository.createTable(createTable);

    SchemaInfo schemaInfo =
        schemaRepository.getSchema(tableInfo.getCatalogName() + "." + tableInfo.getSchemaName());
    initializeHierarchicalAuthorization(tableInfo.getTableId(), schemaInfo.getSchemaId());

    return HttpResponse.ofJson(tableInfo);
  }

  @Get("/{full_name}")
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @ResponseAuthorizeFilter(mode = SINGLE, browse = AuthorizeExpressions.BROWSE_CATALOG)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse getTable(
      @Param("full_name") @AuthorizeResourceKey(TABLE) String fullName,
      @Param("include_browse") Optional<Boolean> includeBrowse) {
    assert fullName != null;
    TableInfo tableInfo = tableRepository.getTable(fullName);
    return HttpResponse.ofJson(
        applyGetResponseFilter(SecurableType.TABLE, tableInfo, BrowseOnlyConverter::toBrowseOnly));
  }

  /**
   * Checks whether a table exists. See the <a
   * href="https://docs.unitycatalog.io/usage/api/tables/#how-to-check-whether-a-table-exists">table
   * REST API usage guide</a>.
   */
  @Get("/{full_name}/exists")
  @AuthorizeExpression(AuthorizeExpressions.CHECK_TABLE_EXISTS)
  @ResponseAuthorizeFilter(mode = DEFERRED_SINGLE)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse tableExists(@Param("full_name") String fullName) {
    String[] parts = ValidationUtils.splitFullName(fullName, 3, "Invalid table name: " + fullName);
    Optional<TableHierarchy> table =
        tableRepository.findTableHierarchy(parts[0], parts[1], parts[2]);
    if (table.isEmpty()) {
      // A stored table name can differ from the current naming rules.
      for (String part : parts) {
        ValidationUtils.validateSqlObjectName(part);
      }
    }
    if (table.isPresent() && !serverProperties.isAuthorizationEnabled()) {
      return HttpResponse.ofJson(new TableExistsResponse().tableExists(true));
    }
    for (int attempt = 0;
        attempt < MAX_TABLE_AUTHORIZATION_ATTEMPTS && table.isPresent();
        attempt++) {
      TableHierarchy current = table.get();
      BaseException denial = null;
      try {
        authorizeResolved(current);
      } catch (BaseException e) {
        if (e.getErrorCode() != ErrorCode.PERMISSION_DENIED) {
          throw e;
        }
        denial = e;
      }
      // Confirm that the authorized hierarchy still has the requested name. A replacement
      // must be authorized using its own IDs and names.
      Optional<TableHierarchy> latest =
          tableRepository.findTableHierarchy(parts[0], parts[1], parts[2]);
      if (latest.equals(table)) {
        if (denial != null) {
          throw denial;
        }
        return HttpResponse.ofJson(new TableExistsResponse().tableExists(true));
      }
      table = latest;
    }
    if (table.isPresent()) {
      throw new BaseException(
          ErrorCode.UNAVAILABLE, "Table changed while checking existence; retry the request.");
    }
    completeAbsentResult();
    return HttpResponse.ofJson(new TableExistsResponse().tableExists(false));
  }

  @Get("")
  @AuthorizeExpression(AuthorizeExpressions.GET_TABLE)
  @ResponseAuthorizeFilter(browse = AuthorizeExpressions.BROWSE_CATALOG)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse listTables(
      @Param("catalog_name") @AuthorizeResourceKey(CATALOG) String catalogName,
      @Param("schema_name") @AuthorizeResourceKey(SCHEMA) String schemaName,
      @Param("max_results") Optional<Integer> maxResults,
      @Param("page_token") Optional<String> pageToken,
      @Param("omit_properties") Optional<Boolean> omitProperties,
      @Param("omit_columns") Optional<Boolean> omitColumns,
      @Param("include_browse") Optional<Boolean> includeBrowse) {

    ListTablesResponse listTablesResponse =
        tableRepository.listTables(
            catalogName,
            schemaName,
            maxResults,
            pageToken,
            omitProperties.orElse(false),
            omitColumns.orElse(false));

    applyResponseFilter(
        SecurableType.TABLE, listTablesResponse.getTables(), BrowseOnlyConverter::toBrowseOnly);
    return HttpResponse.ofJson(listTablesResponse);
  }

  /**
   * Transfers ownership and renames a table within its schema. A metastore admin can make any
   * update. Otherwise a rename needs {@link AuthorizeExpressions#RENAME_TABLE} and other updates
   * need {@link AuthorizeExpressions#DELETE_TABLE}.
   */
  @Patch("/{full_name}")
  @AuthorizeExpression(
      "#authorize(#principal, #metastore, OWNER) || (#new_name == null && ("
          + AuthorizeExpressions.DELETE_TABLE
          + ")) || (#new_name != null && ("
          + AuthorizeExpressions.RENAME_TABLE
          + "))")
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse updateTable(
      @Param("full_name") @AuthorizeResourceKey(TABLE) String fullName,
      @AuthorizeKey(key = "new_name") UpdateTable updateTable) {
    rejectUnsupportedUpdate("comment", updateTable.getComment());
    rejectUnsupportedUpdate("properties", updateTable.getProperties());
    rejectUnsupportedUpdate("columns", updateTable.getColumns());
    rejectUnsupportedUpdate("view_definition", updateTable.getViewDefinition());
    rejectUnsupportedUpdate("view_dependencies", updateTable.getViewDependencies());
    if (updateTable.getOwner() == null && updateTable.getNewName() == null) {
      return HttpResponse.ofJson(tableRepository.getTable(fullName));
    }
    boolean canTransferViewToRecipient = canTransferOwnerTo(updateTable.getOwner());
    TableInfo result =
        updateWithOwnerReload(
            updateTable.getOwner(),
            beforeCommit ->
                tableRepository.updateTable(
                    fullName, updateTable, canTransferViewToRecipient, beforeCommit));
    return HttpResponse.ofJson(result);
  }

  /** Rejects a set field; an empty map or list counts as not set, as in the other update RPCs. */
  private static void rejectUnsupportedUpdate(String field, Object value) {
    boolean isEmpty =
        (value instanceof Map<?, ?> map && map.isEmpty())
            || (value instanceof Collection<?> collection && collection.isEmpty());
    if (value != null && !isEmpty) {
      throw new BaseException(
          ErrorCode.UNIMPLEMENTED, "Updating '" + field + "' is not supported yet");
    }
  }

  @Delete("/{full_name}")
  @AuthorizeExpression(AuthorizeExpressions.DELETE_TABLE)
  public HttpResponse deleteTable(
      @Param("full_name") @AuthorizeResourceKey(TABLE) String fullName) {
    TableInfoDAO deleted = tableRepository.deleteTable(fullName);
    removeHierarchicalAuthorizations(deleted.getId().toString(), deleted.getSchemaId().toString());
    return HttpResponse.of(HttpStatus.OK);
  }
}
