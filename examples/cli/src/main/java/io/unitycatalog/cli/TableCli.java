package io.unitycatalog.cli;

import static io.unitycatalog.cli.utils.CliUtils.EMPTY;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import io.delta.kernel.exceptions.TableAlreadyExistsException;
import io.unitycatalog.cli.delta.DeltaKernelUtils;
import io.unitycatalog.cli.delta.DeltaKernelWriteUtils;
import io.unitycatalog.cli.utils.CliException;
import io.unitycatalog.cli.utils.CliParams;
import io.unitycatalog.cli.utils.CliUtils;
import io.unitycatalog.cli.utils.Constants;
import io.unitycatalog.cli.utils.FileOperations;
import io.unitycatalog.cli.utils.Pagination;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.CreateStagingTable;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.GenerateTemporaryPathCredential;
import io.unitycatalog.client.model.GenerateTemporaryTableCredential;
import io.unitycatalog.client.model.ListTablesResponse;
import io.unitycatalog.client.model.PathOperation;
import io.unitycatalog.client.model.StagingTableInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableOperation;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.TemporaryCredentials;
import java.net.URI;
import java.util.List;
import java.util.Map;
import org.apache.commons.cli.CommandLine;
import org.json.JSONException;
import org.json.JSONObject;

public class TableCli {
  private static final ObjectMapper objectMapper = CliUtils.getObjectMapper();
  private static ObjectWriter objectWriter;

  public static void handle(
      CommandLine cmd, ApiClient apiClient, String serverUrl, String authToken)
      throws JsonProcessingException, ApiException {
    TablesApi tablesApi = new TablesApi(apiClient);
    TemporaryCredentialsApi temporaryCredentialsApi = new TemporaryCredentialsApi(apiClient);
    String[] subArgs = cmd.getArgs();
    String subCommand = subArgs[1];
    objectWriter = CliUtils.getObjectWriter(cmd);
    JSONObject json = CliUtils.createJsonFromOptions(cmd);
    String output = EMPTY;
    switch (subCommand) {
      case CliUtils.CREATE:
        output = createTable(tablesApi, temporaryCredentialsApi, json, serverUrl, authToken);
        break;
      case CliUtils.LIST:
        output = listTables(tablesApi, json);
        break;
      case CliUtils.GET:
        output = getTable(tablesApi, json);
        break;
      case CliUtils.READ:
        output = readTable(temporaryCredentialsApi, tablesApi, json, serverUrl, authToken);
        break;
      case CliUtils.WRITE:
        output = writeTable(temporaryCredentialsApi, tablesApi, json, serverUrl, authToken);
        break;
      case CliUtils.DELETE:
        output = deleteTable(tablesApi, json);
        break;
      default:
        CliUtils.printEntityHelp(CliUtils.TABLE);
    }
    CliUtils.postProcessAndPrintOutput(cmd, output, subCommand);
  }

  private static String createTable(
      TablesApi tablesApi,
      TemporaryCredentialsApi temporaryCredentialsApi,
      JSONObject json,
      String serverUrl,
      String authToken)
      throws JsonProcessingException, ApiException {
    CliUtils.resolveFullNameToThreeLevelNamespace(json);
    try {
      json.putOnce(CliParams.TABLE_TYPE.getServerParam(), TableType.EXTERNAL.name());
    } catch (JSONException e) {
      // ignore (table type already set)
    }
    try {
      json.putOnce(CliParams.DATA_SOURCE_FORMAT.getServerParam(), DataSourceFormat.DELTA.name());
    } catch (JSONException e) {
      // ignore (data source format already set)
    }
    String format = json.getString(CliParams.DATA_SOURCE_FORMAT.getServerParam());
    // Set fields in json object for seamless deserialization
    List<ColumnInfo> columnInfoList =
        CliUtils.parseColumns(json.getString(CliParams.COLUMNS.getServerParam()));
    DataSourceFormat dataSourceFormat = DataSourceFormat.valueOf(format.toUpperCase());
    CreateTable createTable =
        new CreateTable()
            .name(json.getString(CliParams.NAME.getServerParam()))
            .catalogName(json.getString(CliParams.CATALOG_NAME.getServerParam()))
            .schemaName(json.getString(CliParams.SCHEMA_NAME.getServerParam()))
            .columns(columnInfoList)
            .properties(CliUtils.extractProperties(objectMapper, json))
            .tableType(
                TableType.valueOf(
                    json.getString(CliParams.TABLE_TYPE.getServerParam()).toUpperCase()))
            .dataSourceFormat(dataSourceFormat);
    TemporaryCredentials temporaryCredentials;
    String stagingTableId = null;
    if (createTable.getTableType() == TableType.EXTERNAL) {
      if (!json.has(CliParams.STORAGE_LOCATION.getServerParam())) {
        throw new CliException("Storage location is required for external tables");
      }
      String storageLocation =
          FileOperations.toStandardizedURIString(
              json.getString(CliParams.STORAGE_LOCATION.getServerParam()));
      createTable.setStorageLocation(storageLocation);
      // Only a Delta table gets a transaction log written here; other formats register files
      // already at the location. The CLI writes a Delta log only to S3 or a local path, and a
      // local path needs no credentials (usually no external location covers it).
      temporaryCredentials =
          dataSourceFormat == DataSourceFormat.DELTA
                  && Constants.URI_SCHEME_S3.equals(URI.create(storageLocation).getScheme())
              ? temporaryCredentialsApi.generateTemporaryPathCredentials(
                  new GenerateTemporaryPathCredential()
                      .url(storageLocation)
                      .operation(PathOperation.PATH_CREATE_TABLE))
              : null;
    } else if (createTable.getTableType() == TableType.MANAGED) {
      // handle Delta managed tables
      if (json.has(CliParams.STORAGE_LOCATION.getServerParam())) {
        throw new CliException("Storage location is not allowed for managed tables");
      }
      // Create staging table if format is Delta
      if (dataSourceFormat != DataSourceFormat.DELTA) {
        throw new CliException("Only Delta tables are supported for managed tables: " + format);
      }
      CreateStagingTable createStagingTable =
          new CreateStagingTable()
              .catalogName(json.getString(CliParams.CATALOG_NAME.getServerParam()))
              .schemaName(json.getString(CliParams.SCHEMA_NAME.getServerParam()))
              .name(json.getString(CliParams.NAME.getServerParam()));
      StagingTableInfo stagingTableInfo = tablesApi.createStagingTable(createStagingTable);
      stagingTableId = stagingTableInfo.getId();
      String stagingLocation = stagingTableInfo.getStagingLocation();
      if (stagingTableId == null || stagingLocation == null) {
        throw new CliException("Failed to create staging table");
      }
      createTable.setStorageLocation(stagingLocation);
      temporaryCredentials =
          temporaryCredentialsApi.generateTemporaryTableCredentials(
              new GenerateTemporaryTableCredential()
                  .tableId(stagingTableId)
                  .operation(TableOperation.READ_WRITE));
    } else {
      throw new CliException("Unknown table type: " + createTable.getTableType());
    }

    // Other formats register files already at the location, so only Delta gets a transaction log.
    if (dataSourceFormat == DataSourceFormat.DELTA) {
      if (createTable.getTableType() == TableType.EXTERNAL) {
        // The log is committed before the server validates the location.
        DeltaKernelUtils.checkCreateBesideLogAtEncodedLocation(createTable.getStorageLocation());
      }
      try {
        Map<String, String> deltaTableProperties =
            DeltaKernelUtils.createDeltaTable(
                createTable.getStorageLocation(),
                columnInfoList,
                temporaryCredentials,
                stagingTableId,
                serverUrl,
                authToken,
                createTable.getProperties());
        if (createTable.getTableType() == TableType.MANAGED) {
          // Use properties read back from the post-commit snapshot as the source of truth.
          // They reflect what the kernel actually wrote (including user-specified properties).
          createTable.setProperties(deltaTableProperties);
        }
      } catch (Exception e) {
        if ((e instanceof TableAlreadyExistsException
                || e.getCause() instanceof TableAlreadyExistsException)
            && createTable.getTableType() == TableType.EXTERNAL) {
          // A common pattern is that many tests would test the failure cases of table creation.
          // But they often leave the Delta table on disk after failing to register a table in UC.
          // Then they retry the table creation on the same location. This would allow those tests
          // to continue. This will only happen to external tables as managed tables would have a
          // unique new location allocated by UC.
          // TODO confirm the schema of the existing table matches the schema of the new table
        } else {
          throw new CliException(
              "Failed to create Delta table at " + createTable.getStorageLocation(), e);
        }
      }
    }

    TableInfo tableInfo = tablesApi.createTable(createTable);
    return objectWriter.writeValueAsString(tableInfo);
  }

  private static String listTables(TablesApi tablesApi, JSONObject json)
      throws JsonProcessingException, ApiException {
    String catalogName = json.getString(CliParams.CATALOG_NAME.getServerParam());
    String schemaName = json.getString(CliParams.SCHEMA_NAME.getServerParam());
    return objectWriter.writeValueAsString(
        Pagination.listAllPages(
            json,
            (maxResults, pageToken) ->
                tablesApi.listTables(
                    catalogName, schemaName, maxResults, pageToken, /* includeBrowse= */ false),
            ListTablesResponse::getTables,
            ListTablesResponse::getNextPageToken));
  }

  private static String getTable(TablesApi tablesApi, JSONObject json)
      throws JsonProcessingException, ApiException {
    String fullName = json.getString(CliParams.FULL_NAME.val());
    return objectWriter.writeValueAsString(
        tablesApi.getTable(
            fullName,
            /* readStreamingTableAsManaged= */ true,
            /* readMaterializedViewAsManaged= */ true,
            /* includeBrowse= */ false));
  }

  private static String readTable(
      TemporaryCredentialsApi temporaryCredentialsApi,
      TablesApi tablesApi,
      JSONObject json,
      String serverUrl,
      String authToken)
      throws ApiException {
    String fullTableName = json.getString(CliParams.FULL_NAME.getServerParam());
    TableInfo info =
        tablesApi.getTable(
            fullTableName,
            /* readStreamingTableAsManaged= */ true,
            /* readMaterializedViewAsManaged= */ true,
            /* includeBrowse= */ false);
    if (!DataSourceFormat.DELTA.equals(info.getDataSourceFormat())) {
      throw new CliException("Only Delta tables are supported for read operations");
    }
    DeltaKernelUtils.checkNoLogAtEncodedLocation(info);
    String tableId = info.getTableId();
    int maxResults = 100;
    if (json.has(CliParams.MAX_RESULTS.getServerParam())) {
      maxResults = json.getInt(CliParams.MAX_RESULTS.getServerParam());
    }
    TemporaryCredentials temporaryCredentials =
        temporaryCredentialsApi.generateTemporaryTableCredentials(
            new GenerateTemporaryTableCredential().tableId(tableId).operation(TableOperation.READ));
    try {
      return DeltaKernelUtils.readDeltaTable(
          info, temporaryCredentials, maxResults, serverUrl, authToken);
    } catch (Exception e) {
      for (Throwable cause = e; cause != null; cause = cause.getCause()) {
        if (cause instanceof ApiException apiException) {
          throw apiException;
        }
      }
      throw new CliException("Failed to read Delta table " + info.getStorageLocation(), e);
    }
  }

  private static String writeTable(
      TemporaryCredentialsApi temporaryCredentialsApi,
      TablesApi tablesApi,
      JSONObject json,
      String serverUrl,
      String authToken)
      throws ApiException {
    String fullTableName = json.getString(CliParams.FULL_NAME.getServerParam());
    TableInfo info =
        tablesApi.getTable(
            fullTableName,
            /* readStreamingTableAsManaged= */ true,
            /* readMaterializedViewAsManaged= */ true,
            /* includeBrowse= */ false);
    if (!DataSourceFormat.DELTA.equals(info.getDataSourceFormat())) {
      throw new CliException("Only Delta tables are supported for write operations");
    }
    DeltaKernelUtils.checkNoLogAtEncodedLocation(info);
    String tableId = info.getTableId();
    TemporaryCredentials temporaryCredentials =
        temporaryCredentialsApi.generateTemporaryTableCredentials(
            new GenerateTemporaryTableCredential()
                .tableId(tableId)
                .operation(TableOperation.READ_WRITE));
    try {
      DeltaKernelWriteUtils.writeSampleDataToDeltaTable(
          info, temporaryCredentials, serverUrl, authToken);
    } catch (Exception e) {
      for (Throwable cause = e; cause != null; cause = cause.getCause()) {
        if (cause instanceof ApiException apiException) {
          throw apiException;
        }
      }
      throw new CliException(
          "Failed to write sample data to Delta table " + info.getStorageLocation(), e);
    }
    return EMPTY;
  }

  private static String deleteTable(TablesApi tablesApi, JSONObject json) throws ApiException {
    tablesApi.deleteTable(json.getString(CliParams.FULL_NAME.getServerParam()));
    return EMPTY;
  }
}
