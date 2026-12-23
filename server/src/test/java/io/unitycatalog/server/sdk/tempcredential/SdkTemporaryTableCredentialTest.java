package io.unitycatalog.server.sdk.tempcredential;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.delta.api.DeltaTemporaryCredentialsApi;
import io.unitycatalog.client.delta.model.DeltaErrorType;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateStagingTable;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.GenerateTemporaryTableCredential;
import io.unitycatalog.client.model.StagingTableInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableOperation;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.client.model.TemporaryCredentials;
import io.unitycatalog.server.base.BaseCRUDTestWithMockCredentials;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.base.table.BaseTableCRUDTest;
import io.unitycatalog.server.base.table.TableOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

public class SdkTemporaryTableCredentialTest extends BaseCRUDTestWithMockCredentials {
  private TemporaryCredentialsApi temporaryCredentialsApi;
  private TableOperations tableOperations;

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig serverConfig) {
    return new SdkCatalogOperations(TestUtils.createApiClient(serverConfig));
  }

  protected TableOperations createTableOperations(ServerConfig serverConfig) {
    return new SdkTableOperations(TestUtils.createApiClient(serverConfig));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig serverConfig) {
    return new SdkSchemaOperations(TestUtils.createApiClient(serverConfig));
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    temporaryCredentialsApi = new TemporaryCredentialsApi(TestUtils.createApiClient(serverConfig));
    tableOperations = createTableOperations(serverConfig);
  }

  @ParameterizedTest
  @MethodSource("getArgumentsForParameterizedTests")
  public void testGenerateTemporaryCredentialsWhereConfIsProvided(
      String scheme, boolean isConfiguredPath) throws ApiException {
    String url = getTestCloudPath(scheme, isConfiguredPath);
    URI uri = URI.create(url);
    String tableName = "testtable-" + uri.getScheme();
    String tableLocation = url + "/" + tableName;
    TableInfo tableInfo =
        BaseTableCRUDTest.createTestingTable(
            tableName, TableType.EXTERNAL, Optional.of(tableLocation), tableOperations);

    GenerateTemporaryTableCredential generateTemporaryTableCredential =
        new GenerateTemporaryTableCredential()
            .tableId(tableInfo.getTableId())
            .operation(TableOperation.READ);
    if (isConfiguredPath) {
      TemporaryCredentials temporaryCredentials =
          temporaryCredentialsApi.generateTemporaryTableCredentials(
              generateTemporaryTableCredential);
      assertTemporaryCredentials(temporaryCredentials, scheme, tableLocation);
    } else {
      assertThatThrownBy(
              () ->
                  temporaryCredentialsApi.generateTemporaryTableCredentials(
                      generateTemporaryTableCredential))
          .isInstanceOf(ApiException.class);
    }
  }

  @Test
  public void testGenerateAwsTemporaryCredentialsFromMasterRole() throws ApiException {
    String tableLocation = AWS_EXTERNAL_LOCATION_PATH + "/table";
    String tableName = "testtable-" + tableLocation.hashCode();
    TableInfo tableInfo =
        BaseTableCRUDTest.createTestingTable(
            tableName, TableType.EXTERNAL, Optional.of(tableLocation), tableOperations);
    GenerateTemporaryTableCredential generateTemporaryTableCredential =
        new GenerateTemporaryTableCredential()
            .tableId(tableInfo.getTableId())
            .operation(TableOperation.READ_WRITE);
    TemporaryCredentials temporaryCredentials =
        temporaryCredentialsApi.generateTemporaryTableCredentials(generateTemporaryTableCredential);
    EchoAwsStsClient.assertAwsCredential(temporaryCredentials);
  }

  @Test
  public void testDroppedManagedTableVendsNoCredentials() throws ApiException {
    ApiClient apiClient = TestUtils.createApiClient(serverConfig);
    TablesApi tablesApi = new TablesApi(apiClient);
    DeltaTemporaryCredentialsApi deltaCredentialsApi = new DeltaTemporaryCredentialsApi(apiClient);
    StagingTableInfo staging =
        tablesApi.createStagingTable(
            new CreateStagingTable()
                .catalogName(TestUtils.CATALOG_NAME)
                .schemaName(TestUtils.SCHEMA_NAME)
                .name("dropped"));
    UUID id = UUID.fromString(staging.getId());
    GenerateTemporaryTableCredential request =
        new GenerateTemporaryTableCredential()
            .tableId(staging.getId())
            .operation(TableOperation.READ_WRITE);

    // Both the staging table being written and the table it becomes get credentials.
    temporaryCredentialsApi.generateTemporaryTableCredentials(request);
    deltaCredentialsApi.getStagingTableCredentials(id);
    tablesApi.createTable(
        new CreateTable()
            .name(staging.getName())
            .catalogName(TestUtils.CATALOG_NAME)
            .schemaName(TestUtils.SCHEMA_NAME)
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("id")
                        .typeText("INTEGER")
                        .typeJson(
                            "{\"name\":\"id\",\"type\":\"integer\","
                                + "\"nullable\":true,\"metadata\":{}}")
                        .typeName(ColumnTypeName.INT)
                        .position(0)
                        .nullable(true)))
            .tableType(TableType.MANAGED)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(staging.getStagingLocation())
            .properties(Map.of(TableProperties.UC_TABLE_ID, staging.getId())));
    temporaryCredentialsApi.generateTemporaryTableCredentials(request);
    deltaCredentialsApi.getStagingTableCredentials(id);

    // The committed staging row outlives the dropped table but must not stand in for it.
    tablesApi.deleteTable(TestUtils.SCHEMA_FULL_NAME + "." + staging.getName());
    TestUtils.assertApiException(
        () -> temporaryCredentialsApi.generateTemporaryTableCredentials(request),
        ErrorCode.TABLE_NOT_FOUND,
        "Neither table nor staging table found with id: " + id);
    TestUtils.assertDeltaApiException(
        () -> deltaCredentialsApi.getStagingTableCredentials(id),
        DeltaErrorType.NO_SUCH_TABLE_EXCEPTION,
        "Staging table not found with id: " + id);
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "{\"table_id\":\"not-a-uuid\",\"operation\":\"READ\"} | Invalid UUID string: not-a-uuid",
        "{\"table_id\":\"\",\"operation\":\"READ\"} | Table ID is required.",
        "{\"table_id\":null,\"operation\":\"READ\"} | Table ID is required.",
        "{\"operation\":\"READ\"} | Table ID is required.",
        "{} | Table ID is required.",
        "{\"table_id\":\"%s\",\"operation\":null} | operation is required.",
        "{\"table_id\":\"%s\"} | operation is required."
      })
  public void testInvalidRequestIsRejectedRaw(String bodyTemplate, String message)
      throws Exception {
    TableInfo tableInfo =
        BaseTableCRUDTest.createTestingTable(
            "rawtable",
            TableType.EXTERNAL,
            Optional.of(AWS_EXTERNAL_LOCATION_PATH + "/table"),
            tableOperations);
    var response =
        TestUtils.sendRawJsonPost(
            serverConfig,
            "/api/2.1/unity-catalog/temporary-table-credentials",
            bodyTemplate.formatted(tableInfo.getTableId()),
            "application/json");
    TestUtils.assertHttpApiException(response, ErrorCode.INVALID_ARGUMENT, message);
  }
}
