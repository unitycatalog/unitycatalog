package io.unitycatalog.server.sdk.access;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.api.TemporaryCredentialsApi;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateStagingTable;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.GenerateTemporaryTableCredential;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.StagingTableInfo;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableOperation;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * Runs the staging-table access-control suite against the UC REST createStagingTable / createTable.
 */
public class SdkUCStagingTableAccessControlTest extends SdkStagingTableAccessControlTest {

  private static final List<ColumnInfo> COLUMNS =
      List.of(
          new ColumnInfo()
              .name("test_column")
              .typeText("INTEGER")
              .typeJson(
                  "{\"name\":\"test_column\",\"type\":\"integer\","
                      + "\"nullable\":true,\"metadata\":{}}")
              .typeName(ColumnTypeName.INT)
              .position(0)
              .nullable(true));

  @Override
  protected StagingHandle createStaging(
      ServerConfig config, String catalog, String schema, String name) throws Exception {
    StagingTableInfo info =
        new TablesApi(TestUtils.createApiClient(config))
            .createStagingTable(
                new CreateStagingTable().catalogName(catalog).schemaName(schema).name(name));
    return new StagingHandle(info.getId(), info.getStagingLocation());
  }

  @Override
  protected FinalizedTable finalizeManagedTable(
      ServerConfig config, StagingHandle staging, String name, String comment) throws Exception {
    TableInfo info =
        new TablesApi(TestUtils.createApiClient(config))
            .createTable(
                new CreateTable()
                    .name(name)
                    .catalogName(TestUtils.CATALOG_NAME)
                    .schemaName(TestUtils.SCHEMA_NAME)
                    .columns(COLUMNS)
                    .comment(comment)
                    .tableType(TableType.MANAGED)
                    .dataSourceFormat(DataSourceFormat.DELTA)
                    .storageLocation(staging.location())
                    .properties(Map.of(TableProperties.UC_TABLE_ID, staging.id())));
    return new FinalizedTable(info.getTableId(), info.getStorageLocation());
  }

  @Override
  protected void assertDeniedInSurfaceFormat(Executable executable) {
    TestUtils.assertPermissionDenied(executable);
  }

  @Override
  protected void assertDeniedInSurfaceFormat(Executable executable, String containsMessage) {
    TestUtils.assertPermissionDenied(executable, containsMessage);
  }

  @Override
  protected void assertInvalidArgumentInSurfaceFormat(
      Executable executable, String containsMessage) {
    TestUtils.assertApiException(executable, ErrorCode.INVALID_ARGUMENT, containsMessage);
  }

  @Override
  protected void assertErrorInSurfaceFormat(
      Executable executable, ErrorCode errorCode, String containsMessage) {
    TestUtils.assertApiException(executable, errorCode, containsMessage);
  }

  @Override
  protected void fetchTempCreds(ServerConfig config, String tableId) throws Exception {
    new TemporaryCredentialsApi(TestUtils.createApiClient(config))
        .generateTemporaryTableCredentials(
            new GenerateTemporaryTableCredential()
                .tableId(tableId)
                .operation(TableOperation.READ_WRITE));
  }

  @Test
  public void creatorWithMixedCaseStoredEmailCanCommitStagingTable() throws Exception {
    // A staging table created before emails were lower-cased keeps its stored mixed-case creator.
    String email = "user_a@example.com";
    createTestUser(email, "User A");
    grantPermissions(email, SecurableType.CATALOG, TestUtils.CATALOG_NAME, Privileges.USE_CATALOG);
    grantPermissions(
        email,
        SecurableType.SCHEMA,
        TestUtils.SCHEMA_FULL_NAME,
        Privileges.USE_SCHEMA,
        Privileges.CREATE_TABLE);
    ServerConfig config = createTestUserServerConfig(email);
    StagingHandle staging =
        createStaging(config, TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    TransactionManager.executeWithTransaction(
        hibernateConfigurator.getSessionFactory(),
        session -> {
          session
              .get(StagingTableDAO.class, UUID.fromString(staging.id()))
              .setCreatedBy("User_A@Example.com");
          return null;
        },
        "Failed to set test staging table creator",
        /* readOnly= */ false);
    FinalizedTable finalized = finalizeManagedTable(config, staging, TestUtils.TABLE_NAME);
    assertThat(finalized.tableId()).isEqualTo(staging.id());
  }
}
