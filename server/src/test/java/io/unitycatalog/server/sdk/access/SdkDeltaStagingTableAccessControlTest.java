package io.unitycatalog.server.sdk.access;

import io.unitycatalog.client.delta.api.DeltaTablesApi;
import io.unitycatalog.client.delta.api.DeltaTemporaryCredentialsApi;
import io.unitycatalog.client.delta.model.DeltaCreateStagingTableRequest;
import io.unitycatalog.client.delta.model.DeltaCreateTableRequest;
import io.unitycatalog.client.delta.model.DeltaErrorType;
import io.unitycatalog.client.delta.model.DeltaLoadTableResponse;
import io.unitycatalog.client.delta.model.DeltaPrimitiveType;
import io.unitycatalog.client.delta.model.DeltaProtocol;
import io.unitycatalog.client.delta.model.DeltaStagingTableResponse;
import io.unitycatalog.client.delta.model.DeltaStructField;
import io.unitycatalog.client.delta.model.DeltaStructFieldMetadata;
import io.unitycatalog.client.delta.model.DeltaStructType;
import io.unitycatalog.client.delta.model.DeltaTableType;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.service.delta.UcManagedDeltaContract;
import io.unitycatalog.server.utils.TestUtils;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.function.Executable;

/**
 * Runs the staging-table access-control suite against the Delta REST createStagingTable /
 * createTable. The persist-layer cross-principal check at {@code
 * StagingTableRepository.commitStagingTable} is shared with UC REST, so finalize must produce the
 * same allow/deny outcomes as {@link SdkUCStagingTableAccessControlTest}.
 */
public class SdkDeltaStagingTableAccessControlTest extends SdkStagingTableAccessControlTest {

  /**
   * Engine-generated property placeholder timestamps; the contract validates presence + non-null.
   */
  private static final String ENGINE_GENERATED_PLACEHOLDER = "1700000000000";

  /** Single-column schema mirroring {@link SdkUCStagingTableAccessControlTest#COLUMNS}. */
  private static final DeltaStructType SCHEMA =
      new DeltaStructType().type("struct").fields(List.of(field("test_column")));

  private static DeltaStructField field(String name) {
    return new DeltaStructField()
        .name(name)
        .type(new DeltaPrimitiveType().type("integer"))
        .nullable(true)
        .metadata(new DeltaStructFieldMetadata());
  }

  @Override
  protected StagingHandle createStaging(
      ServerConfig config, String catalog, String schema, String name) throws Exception {
    DeltaStagingTableResponse resp =
        deltaTablesApi(config)
            .createStagingTable(catalog, schema, new DeltaCreateStagingTableRequest().name(name));
    return new StagingHandle(resp.getTableId().toString(), resp.getLocation());
  }

  @Override
  protected FinalizedTable finalizeManagedTable(
      ServerConfig config, StagingHandle staging, String name, CreateRequest request)
      throws Exception {
    DeltaCreateTableRequest createTable = buildCreateRequest(staging, name);
    switch (request) {
      case AS_STAGED -> {}
      case OTHER_COMMENT -> createTable.comment("a comment");
      case OTHER_COLUMNS ->
          createTable.columns(
              new DeltaStructType()
                  .type("struct")
                  .fields(List.of(SCHEMA.getFields().get(0), field("other_column"))));
      case OTHER_PROPERTIES -> createTable.getProperties().put("other_key", "other_value");
      case OTHER_LOCATION -> createTable.location(staging.location() + "/other");
    }
    DeltaLoadTableResponse resp =
        deltaTablesApi(config)
            .createTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, createTable);
    return new FinalizedTable(
        resp.getMetadata().getTableUuid().toString(), resp.getMetadata().getLocation(), resp);
  }

  @Override
  protected void assertDeniedInSurfaceFormat(Executable executable) {
    TestUtils.assertDeltaPermissionDenied(executable);
  }

  @Override
  protected void assertDeniedInSurfaceFormat(Executable executable, String containsMessage) {
    TestUtils.assertDeltaPermissionDenied(executable, containsMessage);
  }

  @Override
  protected void assertInvalidArgumentInSurfaceFormat(
      Executable executable, String containsMessage) {
    TestUtils.assertDeltaApiException(
        executable, DeltaErrorType.INVALID_PARAMETER_VALUE_EXCEPTION, containsMessage);
  }

  @Override
  protected void assertErrorInSurfaceFormat(
      Executable executable, ErrorCode errorCode, String containsMessage) {
    TestUtils.assertDeltaApiException(
        executable,
        DeltaErrorType.fromValue(errorCode.getDeltaErrorType().getValue()),
        containsMessage);
  }

  @Override
  protected void fetchTempCreds(ServerConfig config, String tableId) throws Exception {
    new DeltaTemporaryCredentialsApi(TestUtils.createApiClient(config))
        .getStagingTableCredentials(UUID.fromString(tableId));
  }

  private static DeltaTablesApi deltaTablesApi(ServerConfig config) {
    return new DeltaTablesApi(TestUtils.createApiClient(config));
  }

  /**
   * Build a MANAGED Delta REST createTable request that satisfies the full UC catalog-managed
   * contract enforced by {@code DeltaCreateTableMapper} -- protocol versions + required features +
   * fixed properties + engine-generated property placeholders + UC_TABLE_ID. Constants come from
   * {@link UcManagedDeltaContract} so this fixture stays in sync if the contract evolves.
   */
  private static DeltaCreateTableRequest buildCreateRequest(StagingHandle staging, String name) {
    Map<String, String> properties =
        new HashMap<>(UcManagedDeltaContract.REQUIRED_FIXED_PROPERTIES);
    properties.put(TableProperties.UC_TABLE_ID, staging.id());
    UcManagedDeltaContract.ENGINE_GENERATED_PROPERTY_KEYS.forEach(
        key -> properties.put(key, ENGINE_GENERATED_PLACEHOLDER));
    return new DeltaCreateTableRequest()
        .name(name)
        .location(staging.location())
        .tableType(DeltaTableType.MANAGED)
        .protocol(
            new DeltaProtocol()
                .minReaderVersion(UcManagedDeltaContract.REQUIRED_MIN_READER_VERSION)
                .minWriterVersion(UcManagedDeltaContract.REQUIRED_MIN_WRITER_VERSION)
                .readerFeatures(UcManagedDeltaContract.REQUIRED_READER_FEATURES)
                .writerFeatures(UcManagedDeltaContract.REQUIRED_WRITER_FEATURES))
        .columns(SCHEMA)
        .properties(properties)
        .lastCommitTimestampMs(1700000000000L);
  }
}
